use std::collections::HashSet;

use futures_util::{stream, StreamExt};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{
    declares_group, plan_refresh, refresh::RefreshMode, refuse, AdoptRequest, ManagerRuntime,
    PlanControl, RunnerHeadStartBackend,
};
use crate::runner_head_refresh::{RefreshAction, RefreshOutcome};

const MAX_FLUSH_AGENTS: usize = 50;
const MAX_CONCURRENT_FLUSHES: usize = 4;
const FIXED_MEMBER_PENDING: &str = "runner_head_fixed_member_pending";

#[derive(Clone, Copy, Default, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum When {
    #[default]
    Now,
    NextView,
}

fn pending_changed(current: Option<i64>) -> ErrorBody {
    let mut error = refuse(
        "pending_changed",
        "The waiting plan changed after it was shown, so nothing was applied. Read the waiting plan again, show it, and apply that one.",
    );
    error.detail = Some(json!({"pending_generation": current}));
    error
}

fn build_reply(agent: &str, outcome: &RefreshOutcome, before: i64) -> Value {
    let status = &outcome.status;
    let generation = status["generation"].as_i64().unwrap_or(before);
    let reply = &status["reply"];
    let applied = reply["applied_generation"]
        .as_i64()
        .or_else(|| reply["baseline"]["applied_generation"].as_i64())
        .or_else(|| reply["effective"]["generation"].as_i64())
        .or_else(|| status["baseline"]["applied_generation"].as_i64())
        .or_else(|| status["applied_generation"].as_i64())
        .unwrap_or(before);
    let unchanged = outcome.action == RefreshAction::Unchanged;
    let from_next_run = !unchanged
        && reply["applies_from_next_run"].as_bool().unwrap_or_else(|| {
            // A wait scheduled for the next view does not apply with the next
            // message, even though its generation is still above the applied one.
            // Only an explicitly immediate pending policy proves the change applies
            // with the next message; an unknown policy reports false.
            let pending = &status["baseline"]["pending"];
            pending["policy"].as_str() == Some("immediately")
                && pending["generation"].as_i64() == Some(generation)
                && generation > applied
        });
    json!({
        "agent_id":agent,
        "generation": generation,
        "applied_generation": applied,
        "outcome": match outcome.action {
            RefreshAction::Unchanged => json!("unchanged"),
            RefreshAction::AlreadyPending => json!("already_pending"),
            _ => status["outcome"].clone(),
        },
        "run_in_progress": !unchanged && reply["run_in_progress"].as_bool().unwrap_or(false),
        "applies_from_next_run": from_next_run,
    })
}

impl ManagerRuntime {
    pub async fn runner_head_flush(
        &self,
        params: Value,
        operator: bool,
    ) -> Result<Value, ErrorBody> {
        self.runner_head_flush_using(params, operator, self).await
    }

    pub async fn runner_head_flush_using(
        &self,
        params: Value,
        operator: bool,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        if !operator {
            return Err(refuse(
                "operator_required",
                "Only the operator can flush a head's pending plan changes.",
            ));
        }
        if params.get("agent_ids").is_some() {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct BatchRequest {
                agent_ids: Vec<String>,
                #[serde(default)]
                when: When,
                #[serde(default)]
                pending_generation: std::collections::BTreeMap<String, i64>,
            }
            let invalid = || {
                refuse(
                    "invalid_params",
                    "Send agent_ids with 1 to 50 distinct, non-empty agent ids. Don't also send agent_id. The other fields allowed are when: \"now\" or \"next_view\", and pending_generation as an object mapping agent ids in this batch to integer generations.",
                )
            };
            let BatchRequest {
                agent_ids,
                when,
                pending_generation,
            } = serde_json::from_value(params).map_err(|_| invalid())?;
            let mut seen = HashSet::new();
            if !(1..=MAX_FLUSH_AGENTS).contains(&agent_ids.len())
                || !agent_ids
                    .iter()
                    .all(|id| !id.trim().is_empty() && seen.insert(id))
                || pending_generation.keys().any(|id| !seen.contains(id))
            {
                return Err(invalid());
            }
            let results = stream::iter(agent_ids.into_iter().map(|agent_id| {
                let expected = pending_generation.get(&agent_id).copied();
                async move {
                    match self
                        .flush_runner_head_using(&agent_id, when, expected, backend)
                        .await
                    {
                        Ok(reply) => reply,
                        Err(error) => {
                            let mut row = json!({
                                "agent_id": agent_id,
                                "outcome": "refused",
                                "code": error.code,
                                "message": error.message,
                            });
                            if row["code"] == "pending_changed" {
                                row["pending_generation"] =
                                    error.detail.as_ref().map_or(Value::Null, |detail| {
                                        detail["pending_generation"].clone()
                                    });
                            }
                            if matches!(
                                row["code"].as_str(),
                                Some("next_view_unsupported" | FIXED_MEMBER_PENDING)
                            ) {
                                if let Some(detail) = error.detail {
                                    row["detail"] = detail;
                                }
                            }
                            row
                        }
                    }
                }
            }))
            .buffered(MAX_CONCURRENT_FLUSHES)
            .collect::<Vec<_>>()
            .await;
            return Ok(json!({"results": results}));
        }
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {
            agent_id: String,
            #[serde(default)]
            when: When,
            #[serde(default)]
            pending_generation: Option<i64>,
        }
        let request: Request = serde_json::from_value(params).map_err(|_| {
            refuse(
                "invalid_params",
                "Send a non-empty agent_id. The other fields allowed are when: \"now\" or \"next_view\", and pending_generation: the integer generation returned by runner_head.pending_changes.",
            )
        })?;
        if request.agent_id.trim().is_empty() {
            return Err(refuse(
                "invalid_params",
                "Send a non-empty agent_id. The other fields allowed are when: \"now\" or \"next_view\", and pending_generation: the integer generation returned by runner_head.pending_changes.",
            ));
        }
        self.flush_runner_head_using(
            &request.agent_id,
            request.when,
            request.pending_generation,
            backend,
        )
        .await
    }

    async fn flush_runner_head_using(
        &self,
        agent_id: &str,
        when: When,
        pending_generation: Option<i64>,
        backend: &dyn RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        let _guard = crate::runner_head_refresh::head_lock(agent_id).await;
        let binding = self.plan_control_binding(agent_id, PlanControl::InspectOrFlush)?;
        let (parked, pending, generation, applied) =
            crate::runner_head_refresh::flush_state(&self.store, &binding).await?;
        if let Some(expected) = pending_generation {
            // Use the accepted plan visible to the operator, not a newer refused
            // plan attempt that never replaced the plan in the pending-changes view.
            let current =
                crate::runner_head_refresh::waiting_generation(&self.store, &binding).await?;
            if current != Some(expected) {
                return Err(pending_changed(current));
            }
        }
        let needs_composition = parked
            || self
                .store
                .catalog_plan_is_pending(agent_id)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?;
        let outcome = if needs_composition {
            // A refused plan or a changed configuration may not have reached
            // the runner. Recompose instead of flushing an older plan.
            let (policy, flush, mode) = match when {
                When::Now => (
                    Some(crate::runner_head_refresh::Policy::Immediately),
                    true,
                    RefreshMode::ApplyNow,
                ),
                When::NextView => (None, false, RefreshMode::NextView),
            };
            self.refresh_runner_head_using(agent_id, policy, flush, false, mode, backend)
                .await?
        } else {
            if !pending {
                return Ok(
                    json!({"agent_id":agent_id, "generation":generation, "applied_generation":applied, "outcome":"unchanged", "run_in_progress":false, "applies_from_next_run":false}),
                );
            }
            let target = backend
                .target(&AdoptRequest {
                    agent_id: agent_id.to_owned(),
                    runner_module: binding.runner_module.clone(),
                    project_root: binding.project_root.clone(),
                    model: crate::runner_head::binding_model(&binding)?,
                })
                .await?;
            if target.native_session != binding.native_session {
                return Err(refuse(
                    "runner_head_scope_mismatch",
                    "The head moved to another session; the flush was not sent.",
                ));
            }
            if !declares_group(
                &target.describe,
                cortexkit_role_llm_runner::capabilities::SESSION_CHANGE,
            ) {
                return Err(refuse(
                    "runner_head_session_change_unadvertised",
                    "This runner does not support changing a running session's plan.",
                ));
            }
            let now = crate::clock::now_ms();
            let port = target.port.as_ref();
            match when {
                When::Now => {
                    crate::runner_head_refresh::flush_current(&self.store, &binding, port, now)
                        .await
                }
                When::NextView => {
                    crate::runner_head_refresh::flush_next_view(&self.store, &binding, port, now)
                        .await
                }
            }
            .inspect(|_| plan_refresh::schedule::refreshed_explicitly(agent_id))?
        };
        match outcome.action {
            RefreshAction::FixedMemberPending => {
                return Err(refuse(
                    FIXED_MEMBER_PENDING,
                    "Nothing was sent: the new plan changes something that is fixed when a chat begins. That can be a short fault, so it is checked again at `retry_at_ms`.",
                ).with_detail(json!({
                    "retryable": true,
                    "retry_at_ms": outcome.fixed_member_retry_at_ms(),
                })));
            }
            RefreshAction::FixedMemberChanged => {
                return Err(refuse(
                    "runner_head_fixed_member_changed",
                    "Nothing was sent: the new plan changes something that is fixed when a chat begins, so only a new chat can take it. Moving the Fonso to another program gives it one.",
                ));
            }
            _ => {}
        }
        let mut reply = build_reply(agent_id, &outcome, applied);
        if matches!(when, When::NextView) && reply["outcome"] != "unchanged" {
            let pending = &outcome.status["reply"]["pending"];
            if pending["policy"] == "immediately" && pending["generation"] == reply["generation"] {
                reply["applies_from_next_run"] = json!(true);
            }
            if reply["applies_from_next_run"] == true {
                reply["urgency_cause"] = json!(outcome.status["urgency_cause"]
                    .as_str()
                    .unwrap_or("already_immediate"));
            }
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sent_outcome(policy: &str) -> RefreshOutcome {
        RefreshOutcome {
            status: json!({
                "generation": 1,
                "applied_generation": 0,
                "baseline": {
                    "applied_generation": 0,
                    "accepted_generation": 1,
                    "pending": {"generation": 1, "policy": policy}
                },
                "reply": {
                    "pending": {"generation": 1, "policy": policy},
                    "run_in_progress": false
                },
                "outcome": "accepted"
            }),
            owner_notice: None,
            action: RefreshAction::Sent,
        }
    }

    #[test]
    fn sent_without_applies_reports_next_view_wait_as_not_applying() {
        // A runner that omits applies_from_next_run still reports honestly:
        // a wait scheduled for the next view does not apply with the next message.
        let reply = build_reply("agent_1", &sent_outcome("on_next_view"), 0);
        assert_eq!(reply["applies_from_next_run"], json!(false));
        assert_eq!(reply["outcome"], json!("accepted"));
    }

    #[test]
    fn sent_without_applies_reports_immediate_wait_as_applying() {
        let reply = build_reply("agent_1", &sent_outcome("immediately"), 0);
        assert_eq!(reply["applies_from_next_run"], json!(true));
    }

    #[test]
    fn sent_without_applies_and_unknown_policy_reports_false() {
        let mut outcome = sent_outcome("on_next_view");
        outcome.status["baseline"]["pending"] = json!({"generation": 1});
        let reply = build_reply("agent_1", &outcome, 0);
        assert_eq!(reply["applies_from_next_run"], json!(false));
    }
}
