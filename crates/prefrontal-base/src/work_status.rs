//! `work.status`: the open work one agent owns, for its own flow and head.
//!
//! This op gives a flow its owner's open work:
//! standalone items the owner's sessions launched, and slices of campaigns the
//! owner owns. It uses the same ownership rule `agent.details` and the campaign
//! owner checks use, never a caller-supplied owner, agent id or session.
//!
//! The daemon stamps the flow identity and owner agent on the call's scope.
//! That stamp is the only owner source for a flow. An agent's own session (its
//! head) can also call the op for itself; the daemon stamps that agent on the
//! session's route, and the same code serves both callers.
//! Everyone else is refused.
//!
//! Per item, the reply carries only execution facts, never transcript, prompt,
//! brief, file content, diff or tool output: `work_id`, `title`, `kind`
//! (`standalone` or `slice`, with `campaign_id` for slices), `state` (one of
//! `running`, `waiting_on_ask`, `idle`, `paused`, `queued`,
//! `delivered_unsettled`, `ended`, each derived from the item's latest
//! execution with the same predicates `work show` and the idle-mason watchdog
//! use), `started_at_ms`, `last_commit_at_ms`,
//! `last_activity_at_ms`, `idle_since_ms`, `pending_ask_id` with
//! `pending_ask_age_ms` when the worker has its own open ask,
//! `delivered_at_ms` for an unsettled delivery, and `ended_reason` with
//! `ended_at_ms` when the latest execution ended without producing a result
//! (cancelled, errored, interrupted, or completed without a declaration);
//! an ended execution with a result is `delivered_unsettled` instead.
//! `running` is reported only while that execution is still running. The
//! list is capped (newest activity first) with `truncated: true` when cut,
//! and `generated_at_ms` carries core's clock so flows may measure ages
//! against it.

use std::collections::HashMap;

use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::CanonicalStatus;
use prefrontal_core_store::work_status::WorkStatusCandidate;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

pub const OP: &str = "work.status";
/// At most this many items per reply, newest activity first.
pub const PAGE_CAP: usize = 50;
/// A flow whose approved audience is workspace or global carries no agent, so
/// there is no owner's work to read. Basal treats this code as final, the same
/// way it treats `flow_scope_not_supported`: it hands the refusal to the
/// script unchanged and never retries it.
pub const FLOW_OWNER_NOT_AN_AGENT: &str = "flow_owner_not_an_agent";
/// A caller that is neither the owning agent's flow nor that agent's head route.
pub const NOT_PERMITTED: &str = "not_permitted";

/// The idle-mason quiet window, shared with the watchdog and `diagnostics`:
/// a running mason with no active run is idle, not starting, only after this
/// long without generation.
pub const IDLE_MASON_MS: i64 = 15 * 60_000;

/// A typed refusal for this op: a fixed code so Basal can treat
/// `flow_owner_not_an_agent` as final, and a sentence naming the reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkStatusError {
    pub code: &'static str,
    pub message: String,
}

impl WorkStatusError {
    fn refused(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn store(message: impl std::fmt::Display) -> Self {
        Self {
            code: "store_error",
            message: message.to_string(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
}

/// Request params: none required. Owner, agent id or session fields in params
/// are accepted and ignored; identity comes only from the daemon-stamped
/// scope, so a forged owner param can never move the read to another agent.
#[derive(Debug, Default)]
struct Request {
    limit: Option<usize>,
}

fn request(params: &Value) -> Result<Request, WorkStatusError> {
    match params {
        Value::Null => Ok(Request { limit: None }),
        Value::Object(_) => {
            let limit = match params.get("limit") {
                None | Some(Value::Null) => None,
                Some(value) => Some(
                    value
                        .as_u64()
                        .and_then(|limit| usize::try_from(limit).ok())
                        .filter(|limit| *limit >= 1 && *limit <= PAGE_CAP)
                        .ok_or_else(|| {
                            WorkStatusError::invalid(format!(
                                "limit must be an integer from 1 to {PAGE_CAP}"
                            ))
                        })?,
                ),
            };
            // Any other field, including a forged owner, agent id or session,
            // is ignored: the scope alone decides whose work is read.
            Ok(Request { limit })
        }
        _ => Err(WorkStatusError::invalid("params must be an object")),
    }
}

/// Whose work this call reads, resolved only from the daemon-stamped scope.
pub fn resolve_owner(
    store: &AlfonsoCoreStore,
    scope: Option<&subc_protocol::scope::ScopeStamp>,
    params: &Value,
) -> Result<String, WorkStatusError> {
    // Prove params cannot move the read: decode them first so a forged owner
    // is accepted and dropped, never trusted.
    let _ = request(params)?;
    let Some(scope) = scope else {
        return Err(WorkStatusError::refused(
            NOT_PERMITTED,
            "work.status is served only to a flow scope or a head route",
        ));
    };
    if scope
        .attributes
        .flow_id
        .as_deref()
        .is_some_and(|id| !id.is_empty())
    {
        scope
            .attributes
            .flow_version
            .ok_or_else(|| WorkStatusError::invalid("the flow scope names no approved version"))?;
        scope.attributes.agent_id.clone().ok_or_else(|| {
            WorkStatusError::refused(
                FLOW_OWNER_NOT_AN_AGENT,
                "this flow has no agent audience (workspace or global), so there is no owner's work to read",
            )
        })
    } else if scope.kind == subc_protocol::scope::ScopeKind::Head
        && scope.attributes.run_id.is_none()
    {
        let row = store
            .session_scope_for_ref(&scope.scope_ref)
            .map_err(WorkStatusError::store)?
            .filter(|row| row.removed_at.is_none())
            .ok_or_else(|| {
                WorkStatusError::refused(
                    NOT_PERMITTED,
                    "the head scope is not a live scope core owns",
                )
            })?;
        if row.kind != prefrontal_core_store::session_scope::SessionScopeKind::Head {
            return Err(WorkStatusError::refused(
                NOT_PERMITTED,
                "work.status serves only head routes, not workers",
            ));
        }
        if row.scope_epoch != scope.scope_epoch {
            return Err(WorkStatusError::refused(
                NOT_PERMITTED,
                "the route was opened at another epoch of its head scope",
            ));
        }
        let stamped = scope
            .attributes
            .agent_id
            .clone()
            .filter(|id| !id.is_empty());
        if row.agent_id.as_deref() != stamped.as_deref() {
            return Err(WorkStatusError::refused(
                NOT_PERMITTED,
                "the head scope belongs to another agent",
            ));
        }
        stamped.ok_or_else(|| {
            WorkStatusError::refused(NOT_PERMITTED, "this head scope carries no agent")
        })
    } else {
        Err(WorkStatusError::refused(
            NOT_PERMITTED,
            "work.status is served only to a flow scope or a head route",
        ))
    }
}

/// Everything one reply needs from the running module, gathered once so the
/// checks read the same clock and the same in-memory view.
pub struct Inputs<'a> {
    pub store: &'a AlfonsoCoreStore,
    pub candidacy: &'a HashMap<String, SessionCandidacy>,
    pub now: i64,
}

fn is_terminal_state(state: Option<&str>) -> bool {
    matches!(
        state,
        Some("completed" | "error" | "cancelled" | "interrupt")
    )
}

fn last_activity_ms(
    progress_json: Option<&str>,
    candidacy: Option<&SessionCandidacy>,
    launched: i64,
) -> i64 {
    if let Some(candidacy) = candidacy {
        let progress_at =
            crate::task_lifecycle::worker_visibility::progress_last_message_at(progress_json)
                .unwrap_or(0);
        candidacy.last_activity_ms.max(progress_at)
    } else {
        crate::task_lifecycle::worker_visibility::progress_last_message_at(progress_json)
            .unwrap_or(launched)
    }
}

fn is_idle_candidate(
    candidate: &WorkStatusCandidate,
    candidacy: Option<&SessionCandidacy>,
    now: i64,
    launched: i64,
) -> bool {
    candidate.task_state.as_deref() == Some("running")
        && candidacy.is_some_and(|observation| observation.last_status == CanonicalStatus::Idle)
        && now.saturating_sub(launched) > IDLE_MASON_MS
        && !candidate.run_active
        && !candidate.run_queued
}

/// Serve one `work.status` request for an already-admitted owner.
pub fn reply(inputs: Inputs<'_>, owner: &str, params: Value) -> Result<Value, WorkStatusError> {
    let requested = request(&params)?;
    let now = inputs.now;
    let store = inputs.store;
    let candidates = store
        .work_status_candidates(owner)
        .map_err(WorkStatusError::store)?;
    let mut items: Vec<(i64, Value, Option<crate::worktree::TaskWorktree>)> =
        Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let launched = candidate.started_at_ms.unwrap_or(
            candidate
                .time_created_ms
                .unwrap_or(candidate.work_item_created_at_ms),
        );
        let task_id = candidate.background_task_id.clone();
        // Claiming completion already stamps completed_at for recovery, but
        // the execution is still running until the terminal write lands.
        let completing = candidate.task_state.as_deref() == Some("completing");
        let execution_ended = task_id.is_some()
            && !completing
            && (is_terminal_state(candidate.task_state.as_deref())
                || candidate.completed_at_ms.is_some()
                || candidate.finalized_at_ms.is_some());
        let paused = !execution_ended
            && !completing
            && task_id
                .as_deref()
                .is_some_and(|id| store.is_task_paused(id).unwrap_or(true));
        let ask = task_id
            .as_deref()
            .filter(|_| !execution_ended && !completing)
            .and_then(|id| {
                prefrontal_core::ask::store::AskStore::get_active_for_task(store, id)
                    .ok()
                    .flatten()
            });
        let candidacy = candidate
            .session_id
            .as_deref()
            .and_then(|session| inputs.candidacy.get(session));
        // An ended execution with a result snapshotted during this run is a
        // delivery the open item still waits to have settled. A worker that
        // ran and failed still counts when it produced output. An ended
        // execution with no result (cancelled, errored, interrupted, or
        // completed without a declaration) has nothing to review: the item is
        // `ended`, never `running`.
        let state = if execution_ended {
            if candidate.has_result {
                "delivered_unsettled"
            } else {
                "ended"
            }
        } else if paused {
            "paused"
        } else if ask.is_some() {
            "waiting_on_ask"
        } else if candidate.background_task_id.is_none()
            || matches!(
                candidate.task_state.as_deref(),
                Some("pending" | "detached_pending")
            )
        {
            "queued"
        } else if is_idle_candidate(&candidate, candidacy, now, launched) {
            "idle"
        } else {
            "running"
        };
        let activity = last_activity_ms(candidate.progress_json.as_deref(), candidacy, launched);
        let kind = if candidate.campaign_id.is_some() {
            "slice"
        } else {
            "standalone"
        };
        let mut item = json!({
            "work_id": candidate.work_id,
            "title": candidate.title,
            "kind": kind,
            "state": state,
            "started_at_ms": launched,
            "last_activity_ms": activity,
        });
        if let Some(campaign_id) = candidate.campaign_id {
            item["campaign_id"] = json!(campaign_id);
        }
        // The newest commit on the branch after its base, read only for the
        // items this reply returns (below).
        // A missing worktree or an unreadable branch carries no commit time
        // rather than failing the whole read.
        let worktree = candidate
            .worktree_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<crate::worktree::TaskWorktree>(raw).ok());
        if state == "idle" || state == "paused" || state == "waiting_on_ask" {
            item["idle_since_ms"] = json!(activity);
        }
        if let Some(ask) = ask {
            item["pending_ask_id"] = json!(ask.request_id);
            item["pending_ask_age_ms"] = json!(now.saturating_sub(ask.asked_at));
        }
        if state == "delivered_unsettled" {
            let delivered_at = candidate
                .completed_at_ms
                .or(candidate.time_updated_ms)
                .unwrap_or(candidate.work_item_updated_at_ms);
            item["delivered_at_ms"] = json!(delivered_at);
        }
        if state == "ended" {
            // The execution's own terminal cause (`cancelled`,
            // `session_error`, `launch_unbound_timeout`, ...), falling back to
            // its terminal state when no cause was recorded.
            let reason = candidate
                .terminal_reason
                .clone()
                .or_else(|| candidate.task_state.clone())
                .unwrap_or_else(|| "ended".to_string());
            item["ended_reason"] = json!(reason);
            let ended_at = candidate
                .completed_at_ms
                .or(candidate.finalized_at_ms)
                .or(candidate.time_updated_ms)
                .unwrap_or(candidate.work_item_updated_at_ms);
            item["ended_at_ms"] = json!(ended_at);
        }
        items.push((activity, item, worktree));
    }
    // Newest activity first, so a flow that wakes on one worker reads the most
    // urgent one. Ties break by work id so the order is stable.
    items.sort_by(|left, right| {
        right.0.cmp(&left.0).then_with(|| {
            left.1["work_id"]
                .as_str()
                .unwrap_or_default()
                .cmp(right.1["work_id"].as_str().unwrap_or_default())
        })
    });
    let cap = requested.limit.unwrap_or(PAGE_CAP);
    let truncated = items.len() > cap;
    items.truncate(cap);
    let items: Vec<Value> = items
        .into_iter()
        .map(|(_, mut item, worktree)| {
            let work_id = item["work_id"].as_str().unwrap_or_default().to_owned();
            if let Some(at) = worktree.as_ref().and_then(|worktree| {
                crate::task_lifecycle::worker_visibility::recorded_last_task_commit(
                    worktree, &work_id,
                )
            }) {
                item["last_commit_at_ms"] = json!(at);
            }
            item
        })
        .collect();
    Ok(json!({
        "generated_at_ms": now,
        "items": items,
        "truncated": truncated,
    }))
}

#[cfg(test)]
#[path = "work_status_tests.rs"]
mod tests;
