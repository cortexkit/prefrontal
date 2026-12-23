use std::collections::BTreeSet;

use prefrontal_core_store::runner_head_typed::{conversion::ConversionState, HeadState, Outcome};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{error, pass::conversion_refusal, tools, AlfonsoCoreStore};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    agent_id: Option<String>,
    history_before: Option<i64>,
    history_limit: Option<u32>,
}

#[derive(Serialize)]
struct Entry<'a> {
    agent_id: &'a str,
    conversion: ConversionState,
    applied_generation: Option<i64>,
    accepted_generation: Option<i64>,
    pending_generation: Option<i64>,
    in_flight_generation: Option<i64>,
    pending_policy: Option<String>,
    wait_age_ms: Option<i64>,
    wait_cause: Option<String>,
    failure: Option<Failure>,
    applied_plan_unknown: bool,
}

#[derive(Serialize)]
struct Failure {
    kind: String,
    message: String,
}

fn entry<'a>(
    store: &AlfonsoCoreStore,
    agent: &'a str,
    conversion: ConversionState,
    now: i64,
) -> Result<(Entry<'a>, Option<HeadState>), ErrorBody> {
    let mut entry = Entry {
        agent_id: agent,
        conversion,
        applied_generation: None,
        accepted_generation: None,
        pending_generation: None,
        in_flight_generation: None,
        pending_policy: None,
        wait_age_ms: None,
        wait_cause: None,
        failure: None,
        applied_plan_unknown: false,
    };
    if conversion != ConversionState::Converted {
        return Ok((entry, None));
    }
    let Some(head) = store.typed_runner_head(agent).map_err(error)? else {
        return Ok((entry, None));
    };
    let state = head.state;
    let baseline = state.details.baseline.as_ref();
    let applied = state.observed_applied_generation();
    let accepted = store
        .typed_runner_head_latest_accepted(agent)
        .map_err(error)?;
    entry.applied_generation = Some(applied);
    entry.accepted_generation = baseline.and_then(|b| b.accepted_generation).max(accepted);
    entry.in_flight_generation = state
        .reservation
        .as_ref()
        .filter(|r| r.outcome == Outcome::Unknown)
        .map(|r| r.generation);
    let current = state
        .reservation
        .as_ref()
        .map(|r| store.typed_runner_head_journal(agent, r.generation))
        .transpose()
        .map_err(error)?
        .flatten();
    let pending = baseline
        .and_then(|b| b.pending.as_ref())
        .filter(|p| p.generation > applied && Some(p.generation) == entry.accepted_generation);
    if let Some(pending) = pending {
        entry.pending_generation = Some(pending.generation);
        entry.pending_policy = Some(
            current
                .as_ref()
                .filter(|r| {
                    r.generation == pending.generation
                        && r.previous_policy.is_some()
                        && pending.policy.known().is_some()
                })
                .and_then(|r| r.policy)
                .map_or_else(|| pending.policy.as_str(), |policy| policy.as_str())
                .to_owned(),
        );
    } else if let Some(generation) = accepted.filter(|g| {
        *g > applied
            && baseline
                .and_then(|b| b.accepted_generation)
                .is_none_or(|seen| *g > seen)
    }) {
        entry.pending_generation = Some(generation);
        entry.pending_policy = store
            .typed_runner_head_journal(agent, generation)
            .map_err(error)?
            .and_then(|r| r.policy)
            .map(|p| p.as_str().to_owned());
    }
    entry.wait_age_ms = state
        .details
        .unapplied_since_ms
        .map(|since| now.saturating_sub(since).max(0));
    if entry.wait_age_ms.is_some() {
        entry.wait_cause = current
            .as_ref()
            .and_then(|r| r.request.as_ref())
            .and_then(|r| r.urgency_cause.clone())
            .or_else(|| {
                state
                    .details
                    .system_text_deferred_since_ms
                    .map(|_| "system_text_deferred".into())
            });
    }
    entry.failure = state
        .details
        .pending_failure
        .as_ref()
        .map(|f| {
            let (kind, message) = f
                .reason
                .split_once(": ")
                .unwrap_or(("pending_failure", &f.reason));
            Failure {
                kind: kind.to_owned(),
                message: message.to_owned(),
            }
        })
        .or_else(|| {
            current
                .as_ref()
                .filter(|r| r.outcome == Some(Outcome::Refused))
                .and_then(|r| r.effects.reply.as_ref())
                .and_then(|reply| {
                    Some(Failure {
                        kind: reply["code"].as_str()?.to_owned(),
                        message: reply["message"].as_str()?.to_owned(),
                    })
                })
        });
    entry.applied_plan_unknown = state.details.applied_plan_unknown;
    Ok((entry, Some(state)))
}

const INVALID_PARAMS: &str = "runner_head.status takes an optional agent_id, history_limit from 1 to 100, and history_before of 0 or more.";
pub(super) const NOT_ADOPTED: &str =
    "Prefrontal hasn't adopted a runner-hosted agent with this id.";

/// Serve the typed summary without exposing the storage or wire-plan payloads.
pub fn status(store: &AlfonsoCoreStore, params: Value, now: i64) -> Result<Value, ErrorBody> {
    let request: Request = serde_json::from_value(params)
        .map_err(|_| ErrorBody::new("invalid_params", INVALID_PARAMS))?;
    let limit = request.history_limit.unwrap_or(20);
    if !(1..=100).contains(&limit) || request.history_before.is_some_and(|n| n < 0) {
        return Err(ErrorBody::new("invalid_params", INVALID_PARAMS));
    }
    let Some(agent) = request.agent_id else {
        let mut agents = Vec::new();
        let ids = store.typed_runner_head_agent_ids().map_err(error)?;
        for agent in &ids {
            if let Some(conversion) = store.runner_head_conversion_state(agent).map_err(error)? {
                agents.push(entry(store, agent, conversion, now)?.0);
            }
        }
        return Ok(json!({"agents": agents}));
    };
    let conversion = store
        .runner_head_conversion_state(&agent)
        .map_err(error)?
        .ok_or_else(|| ErrorBody::new("runner_head_not_adopted", NOT_ADOPTED))?;
    if let Some(refusal) = conversion_refusal(conversion) {
        return Err(refusal);
    }
    let (entry, state) = entry(store, &agent, conversion, now)?;
    let state = state.ok_or_else(|| ErrorBody::new("runner_head_not_adopted", NOT_ADOPTED))?;
    let comparison = if state.details.applied_plan_unknown {
        None
    } else {
        let newest = entry.in_flight_generation.max(entry.accepted_generation);
        let applied = plan_body(store, &agent, state.applied_ref)?;
        let pending = if newest == state.applied_ref {
            applied.clone()
        } else {
            plan_body(store, &agent, newest)?
        };
        applied.zip(pending)
    };
    let (tool_diff, text_diff) =
        comparison.map_or((Value::Null, Value::Null), |(applied, newest)| {
            let names = |plan| tools(plan).into_iter().map(|(_, tool)| tool).collect();
            (
                diff(names(&applied), names(&newest)),
                diff(text_providers(&applied), text_providers(&newest)),
            )
        });
    let mut provider_issues = Vec::new();
    let mut provider_removals = Vec::new();
    for (provider, row) in store
        .typed_runner_head_provider_absence(&agent)
        .map_err(error)?
    {
        if let Some(removal) = row.removal() {
            provider_removals
                .push(json!({"provider":provider,"stage":removal.stage,"reason":removal.reason}));
        } else if let Some(since) = row.absent_since_ms {
            provider_issues.push(json!({"provider":provider,"absent_since_ms":since}));
        }
    }
    let rows = store
        .typed_runner_head_history(&agent, request.history_before, limit + 1)
        .map_err(error)?;
    let next_before = rows
        .get(limit as usize)
        .map(|_| rows[limit as usize - 1].generation);
    let history: Vec<_> = rows
        .iter()
        .take(limit as usize)
        .map(|row| {
            let archived = &row.projection;
            json!({"generation":row.generation,"outcome":archived.outcome,"policy":archived.policy,
            "requested_at_ms":archived.requested_at_ms,"deferred_at_ms":archived.deferred_at_ms,
            "plan_identity":archived.plan_identity,"body_pruned":row.body_pruned})
        })
        .collect();
    Ok(
        json!({"agent":entry,"tool_diff":tool_diff,"text_diff":text_diff,"provider_issues":provider_issues,
            "provider_removals":provider_removals,"history":history,"next_before":next_before}),
    )
}

fn plan_body(
    store: &AlfonsoCoreStore,
    agent: &str,
    generation: Option<i64>,
) -> Result<Option<Value>, ErrorBody> {
    let Some(generation) = generation else {
        return Ok(None);
    };
    let Some(key) = store
        .typed_runner_head_journal(agent, generation)
        .map_err(error)?
        .and_then(|r| r.plan_key)
    else {
        return Ok(None);
    };
    store.runner_head_plan_comparison_body(&key).map_err(error)
}

fn text_providers(plan: &Value) -> BTreeSet<String> {
    plan["system_text_items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["provider"].as_str().map(str::to_owned))
        .collect()
}

fn diff(applied: BTreeSet<String>, newest: BTreeSet<String>) -> Value {
    json!({"added": newest.difference(&applied).collect::<Vec<_>>(),"removed": applied.difference(&newest).collect::<Vec<_>>()})
}
