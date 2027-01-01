//! A live tool change spends one immediate refresh attempt for this head and
//! definition while the same plan stays applied. A later plan can bring the old
//! definition back, and the same change is then a new one.

use super::*;
use crate::fetch_plan::{head_selection::applied_head_plan_generation, plan::FetchPlan};
use cortexkit_role_llm_runner::live::ToolChanged;
use cortexkit_role_tool_provider::{
    call::VersionedSchemaPin,
    catalog::{is_schema_digest, schema_digest, ToolVersion},
};
use prefrontal_core_store::runner_head_typed::SchemaPreflightRetry;

const FIRST_RETRY_MS: i64 = 5_000;
const MAX_RETRY_MS: i64 = 5 * 60_000;

fn serves_tool(plan: &Value, change: &ToolChanged) -> bool {
    let has_item = plan["tool_items"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|item| item["provider"] == change.provider);
    has_item
        && plan["composition"]["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|provider| provider["provider"] == change.provider)
            .flat_map(|provider| provider["tools"].as_array().into_iter().flatten())
            .any(|tool| tool["name"] == change.tool)
}

fn matches_current(definition: &Value, change: &ToolChanged) -> bool {
    if definition["module"] != change.provider {
        return false;
    }
    let Some(digest) = crate::fetch_plan::tool_definitions::input_schema(definition)
        .and_then(|schema| schema_digest(schema).ok())
    else {
        return false;
    };
    match VersionedSchemaPin::parse(&change.current) {
        Ok(VersionedSchemaPin::Tp2(pin)) => {
            pin.tool == change.tool
                && pin.schema_digest == digest
                && definition["version"]
                    .as_str()
                    .and_then(|version| version.parse::<ToolVersion>().ok())
                    .is_some_and(|version| version.major == pin.major)
        }
        // A legacy tp1 pin's semantics number is not kept in the tool definition,
        // so it matches on the tool name and schema digest, as a bare digest does.
        Ok(VersionedSchemaPin::Tp1(pin)) => pin.tool == change.tool && pin.schema_digest == digest,
        Ok(_) => false,
        Err(_) => digest == change.current,
    }
}

pub enum Prepared {
    Skip,
    /// Resolve an uncertain earlier send before checking the applied plan.
    SettleFirst(RunnerHeadBinding),
    Compose(Marked),
}

fn attempted(state: &HeadState, key: &str) -> bool {
    let applied = reserved_under(state);
    state
        .details
        .schema_change_attempts
        .as_ref()
        .and_then(|attempts| attempts.get(key)?.as_ref())
        == Some(&applied)
}

fn reserved_under(state: &HeadState) -> String {
    format!("reserved:{}", state.observed_applied_generation())
}

/// Write alongside the reservation, under the generation observed during the pass.
pub(super) fn record_attempt(state: &mut HeadState, key: &str) {
    let applied = Some(reserved_under(state));
    let attempts = state
        .details
        .schema_change_attempts
        .get_or_insert_with(Default::default);
    attempts.retain(|_, generation| *generation == applied);
    attempts.insert(key.to_owned(), applied);
}

fn preflight_key(change: &ToolChanged) -> String {
    let spelling = match VersionedSchemaPin::parse(&change.current) {
        Ok(VersionedSchemaPin::Tp1(_)) => "tp1",
        Ok(VersionedSchemaPin::Tp2(_)) => "tp2",
        _ => "digest",
    };
    format!("{}/{}:{spelling}", change.provider, change.tool)
}

fn retry_delay(attempts: u8) -> i64 {
    (FIRST_RETRY_MS << attempts.saturating_sub(1).min(6)).min(MAX_RETRY_MS)
}

/// Compare these rows again before publishing the plan composed outside the lock.
pub struct Marked {
    pub binding: RunnerHeadBinding,
    state: TypedHead,
    app_server: Option<crate::fetch_plan::app_server::State>,
    attempt_key: String,
    preflight_key: String,
}

/// The caller holds the head's refresh lock. The short retry delay is saved
/// before I/O, so a process stopped during preflight also backs off.
pub fn prepare(
    store: &AlfonsoCoreStore,
    observed: &RunnerHeadBinding,
    change: &ToolChanged,
) -> Result<Prepared, ErrorBody> {
    prepare_at(store, observed, change, crate::clock::now_ms())
}

pub(super) fn prepare_at(
    store: &AlfonsoCoreStore,
    observed: &RunnerHeadBinding,
    change: &ToolChanged,
    now: i64,
) -> Result<Prepared, ErrorBody> {
    if !is_schema_digest(&change.current)
        && !VersionedSchemaPin::parse(&change.current).is_ok_and(|pin| pin.tool() == change.tool)
    {
        return Ok(Prepared::Skip);
    }
    let Some(binding) = store
        .runner_head_binding(&observed.agent_id)
        .map_err(error)?
        .filter(|binding| binding.adopted_at_ms.is_some() && same_incarnation(binding, observed))
    else {
        return Ok(Prepared::Skip);
    };
    if scope_parking::parked(store, &binding.agent_id)? {
        return Ok(Prepared::Skip);
    }
    let state = head_for(store, &binding)?;
    let attempt_key = format!("{}/{}@{}", change.provider, change.tool, change.current);
    if attempted(&state.state, &attempt_key) {
        return Ok(Prepared::Skip);
    }
    if state
        .state
        .reservation
        .as_ref()
        .is_some_and(|reservation| reservation.outcome == Outcome::Unknown)
    {
        return Ok(Prepared::SettleFirst(binding));
    }
    let (applied, generation) = applied_head_plan_generation(store, &binding).map_err(error)?;
    if !serves_tool(&applied, change)
        || store
            .runner_head_tool_snapshot(&binding.agent_id, generation)
            .map_err(error)?
            .and_then(|mut tools| tools.remove(&change.tool))
            .is_some_and(|definition| matches_current(&definition, change))
    {
        return Ok(Prepared::Skip);
    }

    let mut next = state.state.clone();
    let applied_generation = next.observed_applied_generation();
    let preflight_key = preflight_key(change);
    let retries = next
        .details
        .schema_preflight_retries
        .get_or_insert_with(Default::default);
    let previous = retries.get(&preflight_key).filter(|retry| {
        retry.applied_generation == applied_generation && retry.current == change.current
    });
    if previous.is_some_and(|retry| retry.retry_at_ms > now) {
        return Ok(Prepared::Skip);
    }
    let attempts = previous.map_or(0, |retry| retry.attempts).saturating_add(1);
    retries.retain(|_, retry| retry.applied_generation == applied_generation);
    retries.insert(
        preflight_key.clone(),
        SchemaPreflightRetry {
            current: change.current.clone(),
            applied_generation,
            attempts,
            retry_at_ms: now.saturating_add(retry_delay(attempts)),
        },
    );
    let app_server = store
        .typed_runner_head_app_server(&binding)
        .map_err(error)?;
    if !store
        .record_typed_runner_head_state(&binding, &state.state, &next, None, now)
        .map_err(error)?
    {
        return Err(stale_binding());
    }
    Ok(Prepared::Compose(Marked {
        state: head_for(store, &binding)?,
        binding,
        app_server,
        attempt_key,
        preflight_key,
    }))
}

/// A lookup that returned without a usable definition starts its pause when it
/// ends. Do not extend a newer retry or one cleared by a usable preflight.
pub fn delay_failed_preflight(
    store: &AlfonsoCoreStore,
    marked: &Marked,
    now: i64,
) -> Result<(), ErrorBody> {
    let Some(binding) = store
        .runner_head_binding(&marked.binding.agent_id)
        .map_err(error)?
        .filter(|binding| same_incarnation(binding, &marked.binding))
    else {
        return Ok(());
    };
    let state = head_for(store, &binding)?.state;
    let Some(expected) = marked
        .state
        .state
        .details
        .schema_preflight_retries
        .as_ref()
        .and_then(|retries| retries.get(&marked.preflight_key))
    else {
        return Ok(());
    };
    let mut next = state.clone();
    if let Some(retry) = next
        .details
        .schema_preflight_retries
        .as_mut()
        .and_then(|retries| retries.get_mut(&marked.preflight_key))
        .filter(|retry| &**retry == expected)
    {
        retry.retry_at_ms = now.saturating_add(retry_delay(retry.attempts));
        store
            .record_typed_runner_head_state(&binding, &state, &next, None, now)
            .map_err(error)?;
    }
    Ok(())
}

/// Send only if the binding and plan state still match the marked inputs.
/// The caller holds the head's refresh lock.
pub async fn apply_composed(
    store: &AlfonsoCoreStore,
    marked: &Marked,
    change: &ToolChanged,
    port: &dyn RunnerHeadPort,
    plan: &FetchPlan,
) -> Result<bool, ErrorBody> {
    let agent_id = &marked.binding.agent_id;
    let binding = store.runner_head_binding(agent_id).map_err(error)?;
    let state = store.typed_runner_head(agent_id).map_err(error)?;
    let app_server = store
        .typed_runner_head_app_server(&marked.binding)
        .map_err(error)?;
    if binding.as_ref() != Some(&marked.binding)
        || state.as_ref() != Some(&marked.state)
        || app_server != marked.app_server
    {
        return Ok(false);
    }
    if !declares_tool_versions(port)
        || !serves_tool(&plan.value, change)
        || !plan
            .tool_definitions
            .get(&change.tool)
            .is_some_and(|definition| matches_current(definition, change))
    {
        return Ok(false);
    }
    let now = crate::clock::now_ms();
    let mut next = marked.state.state.clone();
    if let Some(retries) = &mut next.details.schema_preflight_retries {
        retries.remove(&marked.preflight_key);
        if retries.is_empty() {
            next.details.schema_preflight_retries = None;
        }
    }
    if !store
        .record_typed_runner_head_state(&marked.binding, &marked.state.state, &next, None, now)
        .map_err(error)?
    {
        return Err(stale_binding());
    }
    let outcome = refresh_inner(
        store,
        &marked.binding,
        port,
        Some(&plan.value),
        Some(plan),
        Some(Policy::Immediately),
        false,
        now,
        false,
        false,
        false,
        None,
        Some(Refetch::SchemaChange {
            provider: &change.provider,
            attempt_key: &marked.attempt_key,
        }),
        false,
        PlanWait::FreePoints,
        ReplyMode::Full,
        None,
    )
    .await?
    .into_reply();
    Ok(outcome.action == RefreshAction::Sent
        && outcome.status["outcome"] == "accepted"
        && outcome.status["policy"] == "immediately")
}
