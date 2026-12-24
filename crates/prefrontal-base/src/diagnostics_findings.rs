//! `diagnostics.findings`: what core knows is wrong with itself, in one reply.
//!
//! A flow uses this to wake someone with evidence instead of letting a person
//! notice a broken seat, a stranded notice or a parked campaign first. Every
//! finding names a check, a measured value (usually a row count), the oldest
//! and newest rows, a plain sentence saying what is wrong, up to five samples,
//! and where to look next.
//!
//! A check with nothing to report contributes no finding, so a clean core answers
//! with an empty list rather than a page of zeroes. Every row comes from a store
//! method, so the SQL lives beside the schema it reads rather than here.
use crate::core_config::{
    applied::{AppliedSettings, SettingsRefusal},
    paths,
};
use crate::inbox::family_c::peer_ready;
use crate::session_activity::{SessionActivity, SessionActivityTracker};
use crate::task_lifecycle::parse_llm_runner_run_state;
use crate::task_lifecycle::work_launch_items::{
    is_revival_account_refusal, linked_revival_prompt_receipt, prompt_intent_receipt,
    RunPromptLanding,
};
use prefrontal_core::effects::{store::EffectStore, types::EffectIntent};
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::CanonicalStatus;
use prefrontal_core_store::diagnostics::{
    DiagnosticsTaskRow, FailedSeatRow, QueuedLaunchRow, StrandedInboxRow, StuckEffectRow,
    TerminalTaskRow,
};
use prefrontal_core_store::inbox::OverdueRunnerQueueOwner;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

pub const OP: &str = "diagnostics.findings";

/// The default window: long enough to cover a working session, short enough that
/// a reply describes what is wrong now rather than last week.
pub const DEFAULT_WINDOW_MS: i64 = 6 * 60 * 60 * 1_000;
/// The widest window a caller may ask for.
pub const MAX_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
/// Samples per finding. Enough to see a pattern, few enough that one noisy check
/// cannot crowd the reply.
pub const MAX_SAMPLES: usize = 5;
/// The reply's size budget. Trimming starts with samples, because a sample is the
/// part a reader can most cheaply do without; finding headers and hints stay.
pub const REPLY_BUDGET_BYTES: usize = 64 * 1024;

/// An effect intent older than this without settling is stuck: it is well past the
/// reconciler's own grace for a fresh dispatch.
pub const STUCK_EFFECT_GRACE_MS: i64 = 5 * 60 * 1_000;
/// A deliverable notice older than this has not landed although its target is
/// live: ten minutes is longer than any claim, send and receipt cycle takes.
pub const STRANDED_INBOX_AGE_MS: i64 = 10 * 60 * 1_000;
/// A running mason quiet this long has no active run: it is idle, not starting.
pub const IDLE_MASON_MS: i64 = 15 * 60 * 1_000;
/// A launch queued this long has not been served a slot.
pub const QUEUED_LAUNCH_MS: i64 = 10 * 60 * 1_000;
/// A campaign parked or awaiting a head decision this long is stuck waiting.
/// Match the owned-execution stall monitor's 15-minute quiet limit: a busy head
/// may hold notices for any length of turn while activity keeps arriving, but a
/// silent host needs attention even when the scheduler keeps renewing its hold.
pub const BUSY_PROGRESS_QUIET_MS: i64 = 15 * 60 * 1_000;

pub const INVALID_WINDOW: &str = "invalid_request";
pub const STORE_FAILED: &str = "store_error";

/// A request this op could not serve at all: a bad parameter, or a store read that
/// failed. Both carry a fixed code, so the caller's error frame keeps a `'static`
/// code like every other manager error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FatalError {
    pub code: &'static str,
    pub message: String,
}

impl FatalError {
    fn invalid(message: String) -> Self {
        Self {
            code: INVALID_WINDOW,
            message,
        }
    }

    fn store(message: String) -> Self {
        Self {
            code: STORE_FAILED,
            message,
        }
    }
}

/// Terminal reasons that describe the machinery around a run failing, not the work
/// in it. A worker that dies of one of these never wrote bad code: its host went
/// away, its plan never loaded, its first send never landed, or the runner itself
/// errored. Code failures (a failed build, a rejected diff, an agent that gave up)
/// are deliberately absent, so a caller can tell "the fleet broke" from "the work
/// went badly".
pub const INFRASTRUCTURE_TERMINAL_REASONS: &[&str] = &[
    "crashed",
    "provider_unreadable",
    "gate_unreadable",
    "runner_error",
    "llm_runner_error",
    "launch_unbound_timeout",
    "create_failed",
    "zombie_start",
    "plan_unavailable",
    "plan_baseline_unconfirmed",
    "broca_provider_outage",
    "broca_interrupted",
    "host_interrupted",
    "initial_prompt_undelivered",
    "worktree_prepare_failed",
    "worktree_create_failed",
    "scope_owner_mismatch",
    "checkout_reclaimed",
];

/// Whether `reason` is one of [`INFRASTRUCTURE_TERMINAL_REASONS`] or names one as
/// its prefix: several terminal paths record `<reason>: <cause>`, and the cause
/// does not change what kind of failure it is.
pub fn is_infrastructure_reason(reason: &str) -> bool {
    INFRASTRUCTURE_TERMINAL_REASONS.iter().any(|known| {
        reason == *known || reason.starts_with(known) && reason[known.len()..].starts_with(':')
    })
}

/// The one sentence a finding prints under its check name.
pub fn summary_for(check: &str, count: i64, subject: &str) -> String {
    match check {
        "seat_failures" => format!(
            "{count} consult or spec seat {subject} failed in the window, so those seats' answers came only from retries"
        ),
        "stuck_effect_intents" => format!(
            "{count} effect {subject} is still unsettled past its reconcile deadline, so the delivery it carries has not happened"
        ),
        "stranded_inbox_items" => format!(
            "{count} wake {subject} is past its delivery deadline for a live target"
        ),
        "unretired_inbox_items" => format!(
            "{count} {subject} is still open for a worker whose task already ended, so retirement left it behind"
        ),
        "missing_session_inbox_items" => format!(
            "{count} {subject} is waiting for a head whose target session is gone"
        ),
        "idle_masons" => format!(
            "{count} running {subject} without an active run for over fifteen minutes"
        ),
        "contract_stalls" => format!(
            "{count} mason {subject} cannot get its completion declaration accepted, so its work waits on a decision nobody was told to make"
        ),
        "worker_infra_failures" => format!(
            "{count} task {subject} was terminated by the machinery around it rather than by its own work"
        ),
        "preservation_exhausted" => format!(
            "{count} finished {subject} can no longer have its worktree preserved, so the checkout is kept without further retries"
        ),
        "queued_launches" => format!(
            "{count} launch {subject} has waited over ten minutes for a concurrency slot"
        ),
        "health_degraded" => format!("core reports its own health as degraded: {subject}"),
        "runner_head_refresh_failed" => format!("{count} runner-hosted head plan changes could not restart and remain pending"),
        "runner_head_conversion_blocked" => format!("{count} runner-hosted agents' stored plan state couldn't be converted after an upgrade, so their plans don't refresh"),
        "operator_harness_switch_stalled" => format!("{count} harness switches started from a terminal have stayed open over an hour, so their agents take no deliveries"),
        "overdue_runner_inbox_sends" => format!("{count} messages to agents have no receipt after 15 minutes, and the runner hasn't said lately that it still holds them, or they have waited over six hours. New wakes go on without them."),
        _ => format!("{count} {subject}"),
    }
}

/// Where to look next, per check.
pub fn hint_for(check: &str) -> &'static str {
    match check {
        "runner_head_refresh_failed" => "Read runner_head.status for the pending generation and restart failure. Repair the runner or provider named by the failure; the finding clears when session.baseline clears pending_failure.",
        "runner_head_conversion_blocked" => "Read runner_head.status for each named agent and the prefrontal log line for its blocked conversion, which names the row that failed. The agent keeps its current plan until the stored state is repaired.",
        "operator_harness_switch_stalled" => "Each sample names the agent and switch. Finish it with switch-harness commit once the new session is staged, or abort it if nothing has moved yet. Don't abort after Magic Context moved the memory: the move can't be undone, so finish it instead.",
        "overdue_runner_inbox_sends" => "Check the runner's send status for each send ID. A returned call does not prove the items reached a turn.",
        "seat_failures" => {
            "Open the failing attempt's consult with athena(action=\"show\") (the id is in each sample) \
             to see each seat's model and error. A seat that keeps reaching \
             output_exhausted_without_answer needs a larger output budget or a shorter brief; a \
             content_filter or policy refusal needs a prompt change, not a retry."
        }
        "stuck_effect_intents" => {
            "Call manager.status and read its critical-unsettled intents, which carry the same ids. \
             An intent whose host is gone is settled by the recovery cadence; one that keeps being \
             rescheduled names a host that needs restarting."
        }
        "stranded_inbox_items" => {
            "Read the target's own view: ask.list_pending_for_user for a head, or work(action=\"show\") \
             for a worker. The claim block kind says why the item was never claimed (busy host, \
             missing capability or backoff), and a block that keeps \
             renewing names the host that must be restarted."
        }
        "unretired_inbox_items" => {
            "Nothing is owed to these targets: the worker's task is terminal, finalized or gone. \
             The inbox scheduler's pass retires such items as target_terminal unless their family \
             may revive the worker (a parent answer, user answer or user message); one that stays \
             open names a pass that is not running or a family that should have revived the worker."
        }
        "missing_session_inbox_items" => {
            "The samples name the agent and the session the host reported missing. The owner or \
             operator should decide whether to restore that session or move the head's residence. \
             The items stay pending and delivery resumes when the session reappears or the residence moves."
        }
        "idle_masons" => {
            "Steer the mason with work(action=\"prompt\") asking it to finish or declare, or cancel it \
             with work(action=\"cancel\") when its work is already on the branch. Until then it holds \
             its model's slot and its worktree."
        }
        "contract_stalls" => {
            "Answer the mason's open ask with ask.get then ask.resolve_user_ask, or read its \
             submit_result refusal under work(action=\"show\") to see which part of the declaration \
             the schema rejected."
        }
        "worker_infra_failures" => {
            "Check the harness and provider the tasks launched on (work(action=\"show\") prints the \
             model and residence) and the daemon log for the same window; a launch or first-send \
             timeout usually names a host that never started."
        }
        "queued_launches" => {
            "Run work(action=\"show\") on a queued task to see the model it waits for. A queue that \
             never moves means every slot for that model is held by an idle or stalled session rather \
             than by real work."
        }
        "health_degraded" => {
            "Call manager.status for the same detail with its counters. Run store.vacuum only inside a \
             maintenance window, and only when the detail names store growth."
        }
        "preservation_exhausted" => {
            "Read the sample's lastError for the exact remaining paths, then clear or preserve \
             those files by hand and discard the task to remove its worktree. manager.status \
             carries the same rows under worktreePreservationExhausted."
        }
        _ => "Inspect this check's samples; they name the rows it counted.",
    }
}

/// One check's result, before it becomes the reply's finding object.
pub struct Check {
    pub name: &'static str,
    /// The noun the summary names the rows by.
    subject: String,
    /// The check's own rows, before samples are trimmed.
    pub count: i64,
    first_seen_ms: i64,
    last_seen_ms: i64,
    severity: &'static str,
    pub samples: Vec<Value>,
}

impl Check {
    /// Renders the finding, keeping at most [`MAX_SAMPLES`] samples: the cap is the
    /// op's contract, so it holds for every check rather than for the ones whose
    /// builder happened to trim.
    pub fn into_finding(mut self) -> Value {
        self.samples.truncate(MAX_SAMPLES);
        json!({
            "check": self.name,
            "key": self.name,
            "severity": self.severity,
            "count": self.count,
            "first_seen_ms": self.first_seen_ms,
            "last_seen_ms": self.last_seen_ms,
            "summary": summary_for(self.name, self.count, &self.subject),
            "samples": self.samples,
            "hint": hint_for(self.name),
        })
    }
}

fn parsed(raw: &Option<String>) -> Value {
    raw.as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null)
}

/// The model a task ran, rendered as the `provider/model` key readers look up.
fn model_key(model_json: &Option<String>) -> Option<String> {
    let model = parsed(model_json);
    let provider = model
        .get("providerID")
        .or_else(|| model.get("providerId"))
        .or_else(|| model.get("provider"))
        .and_then(Value::as_str);
    let id = model
        .get("modelID")
        .or_else(|| model.get("modelId"))
        .or_else(|| model.get("model"))
        .and_then(Value::as_str);
    match (provider, id) {
        (Some(provider), Some(id)) => Some(format!("{provider}/{id}")),
        (None, Some(id)) => Some(id.to_string()),
        (Some(provider), None) => Some(provider.to_string()),
        (None, None) => model_json
            .as_deref()
            .filter(|raw| !raw.is_empty() && *raw != "null")
            .map(str::to_owned),
    }
}

fn bounds(mut values: impl Iterator<Item = i64>) -> (i64, i64) {
    let first = values.next();
    match first {
        None => (0, 0),
        Some(first) => values.fold((first, first), |(low, high), value| {
            (low.min(value), high.max(value))
        }),
    }
}

/// Consult and spec seat attempts that failed in the window. Rows arrive newest
/// first, so the samples are the most recent failures; the bounds still cover the
/// whole set. A campaign guard can refuse a reply without the seat failing, and
/// attempts stopped because their consult or campaign ended are not failures.
fn seat_failures(mut rows: Vec<FailedSeatRow>) -> Option<Check> {
    rows.retain(|row| row.code != "parent_terminal" && !row.spec_guard_refusal);
    if rows.is_empty() {
        return None;
    }
    let (first_seen_ms, last_seen_ms) = bounds(rows.iter().map(|row| row.settle_window_ms));
    let samples = rows
        .iter()
        .take(MAX_SAMPLES)
        .map(|row| {
            let mut sample = json!({
                "consult_id": row.consult_id,
                "attempt_id": row.attempt_id,
                "route_key": row.route_key,
                "code": row.code,
                "final_step_finish_reason": row.final_step_finish_reason,
                "settled_at_ms": row.settle_window_ms,
            });
            if let Some(provider_code) = &row.provider_code {
                sample["provider_code"] = json!(provider_code);
            }
            if let Some(usage) = &row.usage_json {
                sample["usage"] = parsed(&Some(usage.clone()));
            }
            sample
        })
        .collect();
    Some(Check {
        name: "seat_failures",
        subject: "attempts".to_string(),
        count: rows.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "error",
        samples,
    })
}

#[cfg(test)]
mod seat_failure_tests {
    use super::*;
    use prefrontal_core::campaign::spec::{SlicePlanRejected, SlicePlanRejectionClass};
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use rusqlite::params;

    fn row(attempt_id: &str, code: &str, settle_window_ms: i64) -> FailedSeatRow {
        FailedSeatRow {
            consult_id: "consult".into(),
            attempt_id: attempt_id.into(),
            route_key: None,
            code: code.into(),
            spec_guard_refusal: false,
            provider_code: None,
            final_step_finish_reason: None,
            usage_json: None,
            settle_window_ms,
        }
    }

    #[test]
    fn diagnostics_seat_failures_exclude_parent_terminal() {
        assert!(seat_failures(vec![row("stopped", "parent_terminal", 30)]).is_none());

        let check = seat_failures(vec![
            row("newer", "parent_terminal", 30),
            row("failed", "content_filter", 20),
            row("older", "parent_terminal", 10),
        ])
        .expect("real failure produces a finding");
        assert_eq!(check.count, 1);
        assert_eq!((check.first_seen_ms, check.last_seen_ms), (20, 20));
        assert_eq!(check.samples.len(), 1);
        assert_eq!(check.samples[0]["attempt_id"], "failed");
        assert_eq!(check.samples[0]["code"], "content_filter");
    }

    #[test]
    fn diagnostics_seat_failures_exclude_campaign_guard_refusals() {
        let dir = ScratchDir::new("diagnostics-seat-guard");
        let descriptor = dev_descriptor(
            "diagnostics-seat-guard",
            dir.join("store.db").to_string_lossy(),
        );
        let store = open_migrated_for_tests(&descriptor)
            .unwrap()
            .with_test_scratch(dir);
        store.with_board_write_for_test(|conn| {
            conn.execute_batch(
                "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
                        resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,
                        caller_project_id,caller_project_id_provisional)
                 VALUES('ct_guard','spec','primary','/fixture','{}','{}','synthesize',0,-1,1,1,
                        '/fixture','project_fixture',0);
                 INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,
                        attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,
                        created_at,settled_at,error_json)
                 VALUES('at_filtered','ct_guard','spec','merge',0,'spec-aggregator',1,0,'d','ses1','send1',
                        'failed',0,1,20,'{\"code\":\"content_filter\"}'),
                       ('at_guard','ct_guard','spec','synthesize',-1,'spec-aggregator-slice-plan',1,
                        0,'d','ses2','send2','failed',0,1,30,NULL);",
            )
        }).unwrap();
        let set_error = |error: &str| {
            store
                .with_board_write_for_test(|conn| {
                    conn.execute(
                        "UPDATE llm_attempt SET error_json=?1 WHERE attempt_id='at_guard'",
                        params![error],
                    )
                })
                .unwrap();
        };

        let mechanical = SlicePlanRejected {
            classes: vec![SlicePlanRejectionClass::MechanicalValidationRejected],
            detail: "the plan violates a structural limit".into(),
        };
        for error in [
            r#"{"code":"fold_over_budget"}"#,
            r#"{"code":"shared_serialized_paths_require_integration_ref"}"#,
            r#"{"code":"file_churn_rejected,mechanical_validation_rejected"}"#,
            &mechanical.attempt_error_json(),
        ] {
            set_error(error);
            let check = seat_failures(store.diagnostics_failed_seats(20).unwrap())
                .expect("the real failure still produces a finding");
            assert_eq!(check.count, 1, "{error}");
            assert_eq!((check.first_seen_ms, check.last_seen_ms), (20, 20));
            assert_eq!(check.samples.len(), 1);
            assert_eq!(check.samples[0]["code"], "content_filter");
            assert!(
                seat_failures(store.diagnostics_failed_seats(30).unwrap()).is_none(),
                "{error}"
            );
        }

        for error in [
            r#"{"code":"mechanical_validation_rejected","detail":"campaign could not be read"}"#,
            r#"{"code":"slice_plan_absent"}"#,
            r#"{"provider_code":"fold_over_budget"}"#,
            r#"{"detail":{"code":"fold_over_budget"}}"#,
            r#"{"code":"file_churn_rejected,unknown"}"#,
        ] {
            set_error(error);
            assert!(
                seat_failures(store.diagnostics_failed_seats(30).unwrap()).is_some(),
                "{error}"
            );
        }
    }
}

fn stuck_effects(rows: Vec<StuckEffectRow>, now: i64) -> Option<Check> {
    if rows.is_empty() {
        return None;
    }
    let (first_seen_ms, last_seen_ms) = bounds(rows.iter().map(|row| row.overdue_since_ms));
    let samples = rows
        .iter()
        .take(MAX_SAMPLES)
        .map(|row| {
            json!({
                "effect_id": row.effect_id,
                "effect_type": row.effect_type,
                "status": row.status,
                "overdue_since_ms": row.overdue_since_ms,
                "age_ms": now.saturating_sub(row.overdue_since_ms),
                "target_session": row.target_session,
            })
        })
        .collect();
    Some(Check {
        name: "stuck_effect_intents",
        subject: "intents".to_string(),
        count: rows.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples,
    })
}

/// Undelivered inbox items, split by what their target is. A wake item for an
/// awake live head or a still-running worker is stranded: something should have
/// delivered it. Items that may only join a turn already running (ride
/// items) and pending items with a future delivery or account retry are excluded
/// by the store read. An item for a worker whose task already ended is reported
/// apart, as unretired: no delivery is owed, and retirement should have closed
/// it. An item waiting on a
/// head held busy by the scheduler is neither while fresh activity confirms it
/// is still working. A quiet busy head stays stranded, regardless of how often
/// its hold renews. A head whose host confirmed its session is gone is
/// reported separately; a live registry residence does not make that session live.
/// Low-urgency peer messages wait for the scheduler's maximum deferral before
/// counting as stranded, since a busy recipient can deliberately keep them pending.
pub fn inbox_checks(
    rows: Vec<StrandedInboxRow>,
    now: i64,
    activity: &SessionActivityTracker,
) -> [Option<Check>; 3] {
    let (ended, live): (Vec<_>, Vec<_>) = rows.into_iter().partition(|row| row.target_ended);
    let (missing, live): (Vec<_>, Vec<_>) = live.into_iter().partition(|row| {
        row.target_kind == "head"
            && row.claim_block_kind.as_deref() == Some("target_session_missing")
    });
    let live: Vec<_> = live
        .into_iter()
        // No quiet time: allow the full peer deferral even if the scheduler could
        // deliver sooner after the recipient has been idle for a minute.
        .filter(|row| {
            row.family != "peer_message"
                || peer_ready(
                    row.urgency.as_deref().unwrap_or("medium"),
                    row.sent_at_ms.unwrap_or(row.created_at_ms),
                    None,
                    now,
                )
        })
        .filter(|row| !quiet_busy_wait(row, now, activity) && !behind_confirmed_send(row, now))
        .collect();
    [
        inbox_check(live, now, "stranded_inbox_items"),
        inbox_check(ended, now, "unretired_inbox_items"),
        inbox_check(missing, now, "missing_session_inbox_items"),
    ]
}

/// A claim block explains why delivery waits, but only the live activity tracker
/// can show that the head is still moving. Renewing a block is not progress.
fn quiet_busy_wait(row: &StrandedInboxRow, now: i64, activity: &SessionActivityTracker) -> bool {
    if row.target_kind != "head" || row.claim_block_kind.as_deref() != Some("busy") {
        return false;
    }
    row.target_session
        .as_deref()
        .and_then(|session| activity.latest_reading(session))
        .is_some_and(|(state, at)| {
            state == SessionActivity::Busy && now.saturating_sub(at) < BUSY_PROGRESS_QUIET_MS
        })
}

/// The target works in a turn, and its runner keeps saying that it holds a send for it.
fn behind_confirmed_send(row: &StrandedInboxRow, now: i64) -> bool {
    matches!(row.claim_block_kind.as_deref(), None | Some("busy"))
        && confirmed_wait(row.runner_confirmed_ms, row.created_at_ms, now)
}

/// The wait reason a sample names when its claim block says why the item was
/// never claimed: a busy block names the turn's length, a backoff names the
/// retry delay, a capability block names the missing capability, and a missing
/// session names the gone session.
fn wait_reason(row: &StrandedInboxRow, now: i64) -> Option<String> {
    match row.claim_block_kind.as_deref() {
        Some("busy") => {
            let since = row.claim_block_activity_seq?;
            Some(format!(
                "target busy for {}",
                busy_duration_words(now.saturating_sub(since))
            ))
        }
        Some("backoff") => Some("backoff".to_string()),
        Some("capability") => Some("missing capability".to_string()),
        Some("target_session_missing") => Some("session gone".to_string()),
        Some("no_adapter") => Some("no delivery path for the host the target lives on".to_string()),
        _ => None,
    }
}

/// A compact busy length for the wait reason: minutes under an hour, hours and
/// minutes under a day, days above that.
fn busy_duration_words(total_ms: i64) -> String {
    let total_minutes = total_ms.max(0) / 60_000;
    if total_minutes < 60 {
        return format!("{}m", total_minutes.max(1));
    }
    let hours = total_minutes / 60;
    if hours < 24 {
        let remainder = total_minutes % 60;
        return if remainder > 0 {
            format!("{hours}h {remainder}m")
        } else {
            format!("{hours}h")
        };
    }
    let days = hours / 24;
    let remainder = hours % 24;
    if remainder > 0 {
        format!("{days}d {remainder}h")
    } else {
        format!("{days}d")
    }
}

/// An agent can work for hours in one turn, and what it was sent waits for the end of
/// that turn. This isn't worth a finding while the runner keeps confirming the send.
const CONFIRMED_WAIT_LIMIT_MS: i64 = 6 * 60 * 60_000;
const CONFIRMATION_FRESH_MS: i64 = 5 * 60_000;

fn confirmed_wait(confirmed_ms: Option<i64>, since_ms: i64, now: i64) -> bool {
    confirmed_ms.is_some_and(|at| now.saturating_sub(at) < CONFIRMATION_FRESH_MS)
        && now.saturating_sub(since_ms) < CONFIRMED_WAIT_LIMIT_MS
}

fn overdue_runner_inbox_sends(mut rows: Vec<OverdueRunnerQueueOwner>, now: i64) -> Option<Check> {
    rows.retain(|row| !confirmed_wait(row.last_report_ms, row.returned_at_ms, now));
    if rows.is_empty() {
        return None;
    }
    let (first_seen_ms, last_seen_ms) = bounds(rows.iter().map(|row| row.returned_at_ms));
    Some(Check {
        name: "overdue_runner_inbox_sends",
        subject: "runner inbox send".into(),
        count: rows.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples: rows
            .iter()
            .take(MAX_SAMPLES)
            .map(|row| {
                json!({
                    "agent_id": row.agent_id,
                    "attempt_id": row.attempt_id,
                    "send_id": row.send_id,
                    "age_ms": now.saturating_sub(row.returned_at_ms),
                })
            })
            .collect(),
    })
}

fn inbox_check(rows: Vec<StrandedInboxRow>, now: i64, name: &'static str) -> Option<Check> {
    if rows.is_empty() {
        return None;
    }
    let (first_seen_ms, last_seen_ms) = bounds(rows.iter().map(|row| row.created_at_ms));
    let samples = rows
        .iter()
        .take(MAX_SAMPLES)
        .map(|row| {
            let mut sample = json!({
                "item_id": row.item_id,
                "target_kind": row.target_kind,
                "target": row.target_id,
                "family": row.family,
                "age_ms": now.saturating_sub(row.created_at_ms),
                "claim_block_kind": row.claim_block_kind,
            });
            if matches!(
                row.claim_block_kind.as_deref(),
                Some("target_session_missing" | "no_adapter")
            ) {
                sample["target_name"] = json!(row.target_name);
                sample["target_session"] = json!(row.target_session);
            }
            if let Some(reason) = wait_reason(row, now) {
                sample["wait_reason"] = json!(reason);
            }
            sample
        })
        .collect();
    Some(Check {
        name,
        subject: "inbox item".to_string(),
        count: rows.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples,
    })
}

/// The idle-mason rule the liveness passes use: a mason whose run state carries no
/// active run and no queued send, whose candidacy says the session reported Idle,
/// and that is neither paused nor waiting on an ask or a scheduled account retry
/// for its current prompt.
fn idle_masons(
    store: &AlfonsoCoreStore,
    rows: Vec<DiagnosticsTaskRow>,
    candidacy: &HashMap<String, SessionCandidacy>,
    checks: &IdleChecks<'_>,
    now: i64,
) -> Option<Check> {
    let mut idle: Vec<(i64, Value)> = Vec::new();
    for row in rows {
        let Some(session) = row
            .session_id
            .as_deref()
            .filter(|session| !session.is_empty())
        else {
            continue;
        };
        let rim = now.saturating_sub(row.started_at_ms);
        if rim < IDLE_MASON_MS {
            continue;
        }
        let task = crate::task_lifecycle::diagnostics_task_record(&row);
        let state = parse_llm_runner_run_state(&task);
        if state.active_run_id.is_some() || !state.queued_send_ids.is_empty() {
            continue;
        }
        if !candidacy
            .get(session)
            .is_some_and(|candidate| candidate.last_status == CanonicalStatus::Idle)
        {
            continue;
        }
        if (checks.paused)(session)
            || (checks.awaiting)(session)
            || current_prompt_account_wait(store, &row, session, now)
        {
            continue;
        }
        idle.push((
            row.started_at_ms,
            json!({
                "task_id": row.task_id,
                "session_id": session,
                "agent": row.agent,
                "idle_since_ms": row.started_at_ms,
                "idle_for_ms": rim,
            }),
        ));
    }
    if idle.is_empty() {
        return None;
    }
    idle.sort_by(|left, right| {
        left.0.cmp(&right.0).then_with(|| {
            left.1["task_id"]
                .as_str()
                .unwrap_or_default()
                .cmp(right.1["task_id"].as_str().unwrap_or_default())
        })
    });
    let (first_seen_ms, last_seen_ms) = bounds(idle.iter().map(|(started, _)| *started));
    Some(Check {
        name: "idle_masons",
        subject: "masons".to_string(),
        count: idle.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples: idle
            .into_iter()
            .take(MAX_SAMPLES)
            .map(|(_, row)| row)
            .collect(),
    })
}

fn future_account_receipt(intent: &EffectIntent, now: i64) -> RunPromptLanding {
    let receipt = prompt_intent_receipt(intent, now);
    if let RunPromptLanding::WaitingForAccount { next_check_at } = receipt {
        if next_check_at <= now
            || !crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref())
                .is_some_and(|wait| {
                    intent
                        .next_reconcile_at
                        .is_some_and(|at| at <= wait.deadline)
                        && (crate::routing_wait::account_availability_code(&wait.reason)
                            || crate::routing_wait::account_refusal_code(&wait.reason)
                            || crate::llm_runner_consumer::refusal_rule::account_wait_code(
                                &wait.reason,
                            ))
                })
        {
            return RunPromptLanding::Pending;
        }
    }
    receipt
}

/// Use the same anchored prompt and linked receipt as stall recovery, without
/// consulting declarations or treating an unscheduled or due retry as a wait.
fn current_prompt_account_wait(
    store: &AlfonsoCoreStore,
    row: &DiagnosticsTaskRow,
    session: &str,
    now: i64,
) -> bool {
    let Ok(Some(prompt)) = store.revival_prompt_intent(&row.task_id, row.started_at_ms) else {
        return false;
    };
    if prompt.target_session.as_deref() != Some(session) {
        return false;
    }
    let direct = matches!(
        future_account_receipt(&prompt, now),
        RunPromptLanding::WaitingForAccount { .. }
    );
    if !direct && !is_revival_account_refusal(&prompt) {
        return false;
    }
    let Ok(Some(task)) = store.get_task(&row.task_id) else {
        return false;
    };
    if task.started_at != Some(row.started_at_ms)
        || task.session_id.as_deref() != Some(session)
        || task.task_state.as_deref() != Some("running")
        || task.finalized_at.is_some()
    {
        return false;
    }
    let state = crate::task_lifecycle::decode_run_state(task.substrate_run_json.as_deref());
    if state
        .as_ref()
        .is_some_and(|state| state.active_run_id.is_some() || !state.queued_send_ids.is_empty())
    {
        return false;
    }
    if direct {
        return true;
    }
    let Some(state) = state else {
        return false;
    };
    let current_run = state.status_run_id();
    let failed_run = current_run.filter(|run| {
        state
            .run_sends
            .get(*run)
            .is_some_and(|send| send.send_id == prompt.effect_id)
    });
    let receipt =
        linked_revival_prompt_receipt(store, &row.task_id, failed_run, &prompt, |retry| {
            let receipt = future_account_receipt(retry, now);
            if matches!(receipt, RunPromptLanding::WaitingForAccount { .. })
                && (retry.effect_type != "prompt_session"
                    || !serde_json::from_str::<Value>(&retry.payload_json).is_ok_and(|payload| {
                        payload["broca_account_retry_prompt"].as_str()
                            == Some(prompt.effect_id.as_str())
                            && match payload.get("broca_account_retry_run") {
                                Some(Value::String(run)) => current_run == Some(run.as_str()),
                                Some(Value::Null) => current_run.is_none() || failed_run.is_some(),
                                _ => false,
                            }
                    }))
            {
                return RunPromptLanding::Pending;
            }
            receipt
        });
    matches!(receipt, RunPromptLanding::WaitingForAccount { .. })
}

fn contract_stalls(stalls: Vec<Value>) -> Option<Check> {
    if stalls.is_empty() {
        return None;
    }
    let (first_seen_ms, last_seen_ms) = bounds(
        stalls
            .iter()
            .filter_map(|stall| stall["run_started_at_ms"].as_i64()),
    );
    Some(Check {
        name: "contract_stalls",
        subject: "masons".to_string(),
        count: stalls.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples: stalls.into_iter().take(MAX_SAMPLES).collect(),
    })
}

fn worker_infrastructure_failures(rows: Vec<TerminalTaskRow>) -> Option<Check> {
    let infra: Vec<&TerminalTaskRow> = rows
        .iter()
        .filter(|row| is_infrastructure_reason(&row.terminal_reason))
        .collect();
    if infra.is_empty() {
        return None;
    }
    let (first_seen_ms, last_seen_ms) = bounds(infra.iter().map(|row| row.completed_at_ms));
    let samples = infra
        .iter()
        .take(MAX_SAMPLES)
        .map(|row| {
            json!({
                "task_id": row.task_id,
                "reason": row.terminal_reason,
                "model": model_key(&row.model_json),
                "completed_at_ms": row.completed_at_ms,
                "last_error": row.last_error,
            })
        })
        .collect();
    Some(Check {
        name: "worker_infra_failures",
        subject: "tasks".to_string(),
        count: infra.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples,
    })
}

pub fn tool_result_json_dumps(store: &AlfonsoCoreStore, since: i64) -> Result<Vec<Value>, String> {
    let mut by_tool = std::collections::BTreeMap::<
        String,
        Vec<prefrontal_core_store::diagnostics::ToolDumpHit>,
    >::new();
    for hit in store.diagnostics_tool_dumps(since)? {
        by_tool.entry(hit.tool.clone()).or_default().push(hit);
    }
    Ok(by_tool.into_iter().map(|(tool, hits)| {
        let newest = hits.last().expect("groups contain at least one hit");
        let sessions = hits.iter().map(|hit| &hit.session_id).collect::<std::collections::HashSet<_>>().len();
        let rendered_tool = prefrontal_core::wakes::render::sanitize_wake_value(&tool);
        json!({
            "check": "tool_result_json_dump",
            "key": format!("tool_result_json_dump/{}", blake3::hash(tool.as_bytes()).to_hex()),
            "tool": rendered_tool, "severity": "warn", "count": hits.len(), "sessions": sessions,
            "first_seen_ms": hits[0].time_ms, "last_seen_ms": newest.time_ms,
            "summary": format!(
                "{rendered_tool}: {} results in {sessions} chats reached the model as a raw JSON dump instead of readable text.",
                hits.len()),
            "hint": "Find the layer that produced the JSON: the tool provider's reply, a relay that wraps it again, or the host that renders it, and render the result as text there. The excerpt is the newest result. If another seat owns the tool, report it to that owner with the excerpt. Tools that return the caller's own data (bash, read, read_json, codemode, todowrite) are never counted.",
            "samples": [{"tool": rendered_tool, "sessions": sessions, "excerpt": newest.excerpt}],
        })
    }).collect())
}

fn queued_launches(rows: Vec<QueuedLaunchRow>, now: i64) -> Option<Check> {
    if rows.is_empty() {
        return None;
    }
    let (first_seen_ms, last_seen_ms) = bounds(rows.iter().map(|row| row.queued_at_ms));
    let samples = rows
        .iter()
        .take(MAX_SAMPLES)
        .map(|row| {
            json!({
                "task_id": row.task_id,
                "model": model_key(&row.model_json),
                "queued_at_ms": row.queued_at_ms,
                "waiting_ms": now.saturating_sub(row.queued_at_ms),
                "position": row.position,
            })
        })
        .collect();
    Some(Check {
        name: "queued_launches",
        subject: "launches".to_string(),
        count: rows.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples,
    })
}

/// Preservations core recorded exhausted after repeated consecutive failures: the
/// checkout is kept without further retries, so these rows never degrade health,
/// but the task, the checkout, and the exact remaining paths stay visible. Only
/// rows terminalized inside the window are reported.
fn preservation_exhausted(
    report: &subc_client_rs::HealthReport,
    since: i64,
    now: i64,
) -> Option<Check> {
    let rows: Vec<Value> = report
        .metrics
        .as_ref()?
        .get("worktreePreservationExhausted")
        .and_then(Value::as_array)?
        .iter()
        .filter(|row| {
            row.get("terminalAt")
                .and_then(Value::as_i64)
                .is_some_and(|terminal_at| terminal_at >= since)
        })
        .cloned()
        .collect();
    if rows.is_empty() {
        return None;
    }
    let (first_seen_ms, last_seen_ms) = bounds(
        rows.iter()
            .map(|row| row.get("terminalAt").and_then(Value::as_i64).unwrap_or(now)),
    );
    let count = rows.len() as i64;
    let samples = rows
        .into_iter()
        .take(MAX_SAMPLES)
        .map(|row| {
            json!({
                "task_id": row.get("taskId"),
                "path": row.get("path"),
                "retry_count": row.get("retryCount"),
                "terminal_at_ms": row.get("terminalAt"),
                "last_error": row.get("lastError"),
            })
        })
        .collect();
    Some(Check {
        name: "preservation_exhausted",
        subject: "tasks".to_string(),
        count,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples,
    })
}

fn health_degraded(report: &subc_client_rs::HealthReport, now: i64) -> Option<Check> {
    if report.status == subc_client_rs::HealthStatus::Ok {
        return None;
    }
    let detail = report
        .detail
        .clone()
        .filter(|detail| !detail.is_empty())
        .unwrap_or_else(|| {
            "the health report is degraded and names no detail; read manager.status".to_string()
        });
    Some(Check {
        name: "health_degraded",
        // The report's own sentence is the subject: the finding repeats what core
        // says is wrong instead of restating it in this op's words.
        subject: detail.clone(),
        count: 1,
        first_seen_ms: now,
        last_seen_ms: now,
        severity: "error",
        samples: vec![json!({
            "detail": detail,
            "status": report.status,
        })],
    })
}

fn runner_head_refresh_failed(
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<Option<Check>, prefrontal_core_store::CoreStoreError> {
    let samples = crate::runner_head_refresh::pending_failure_samples(store)?;
    if samples.is_empty() {
        return Ok(None);
    }
    let (first, last) = bounds(samples.iter().map(|sample| {
        sample["pending_failure"]["last_attempt_ms"]
            .as_i64()
            .unwrap_or(now)
    }));
    Ok(Some(Check {
        name: "runner_head_refresh_failed",
        subject: "heads".to_owned(),
        count: samples.len() as i64,
        first_seen_ms: first,
        last_seen_ms: last,
        severity: "error",
        samples,
    }))
}

fn runner_head_conversion_blocked(
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<Option<Check>, prefrontal_core_store::CoreStoreError> {
    use prefrontal_core_store::runner_head_typed::conversion::ConversionState;
    let mut samples = Vec::new();
    for agent in store.typed_runner_head_agent_ids()? {
        if store.runner_head_conversion_state(&agent)? == Some(ConversionState::Blocked) {
            samples.push(json!({"agent_id": agent}));
        }
    }
    Ok((!samples.is_empty()).then(|| Check {
        name: "runner_head_conversion_blocked",
        subject: "heads".to_owned(),
        count: samples.len() as i64,
        first_seen_ms: now,
        last_seen_ms: now,
        severity: "error",
        samples,
    }))
}

fn runner_head_fixed_member_findings(
    store: &AlfonsoCoreStore,
) -> Result<Vec<Value>, prefrontal_core_store::CoreStoreError> {
    Ok(crate::runner_head_refresh::fixed_member_samples(store)?
        .into_iter()
        .map(|sample| {
            let agent = sample["agent_id"].as_str().unwrap_or_default();
            let member = sample["member"].as_str().unwrap_or_default();
            json!({
                "check": "runner_head_refresh_failed",
                "key": format!("runner_head_refresh_failed/{agent}/{member}"),
                "severity": "error",
                "count": 1,
                "first_seen_ms": sample["since_ms"],
                "last_seen_ms": sample["last_seen_ms"],
                "summary": format!(
                    "runner head {agent} takes no plan updates: its {member} changed from {} to {} more than 10 minutes ago, and a running session can't change it",
                    sample["old_value"], sample["new_value"]
                ),
                "hint": format!(
                    "find why {member} changed, for example a provider replaced or no longer declaring its capability; if the provider is fixed, refreshes resume by themselves, and if the change is wanted, start the head on a new runner session"
                ),
                "samples": [sample],
            })
        })
        .collect())
}

fn operator_harness_switch_stalled(
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<Option<Check>, prefrontal_core_store::CoreStoreError> {
    let rows = store.stalled_operator_harness_switches(now)?;
    if rows.is_empty() {
        return Ok(None);
    }
    let (first_seen_ms, last_seen_ms) = bounds(rows.iter().map(|row| row.started_at_ms));
    Ok(Some(Check {
        name: "operator_harness_switch_stalled",
        subject: "harness switches".into(),
        count: rows.len() as i64,
        first_seen_ms,
        last_seen_ms,
        severity: "warn",
        samples: rows
            .into_iter()
            .take(MAX_SAMPLES)
            .map(|row| {
                json!({
                    "agent_id": row.agent_id,
                    "switch_id": row.switch_id,
                    "age_ms": now.saturating_sub(row.started_at_ms),
                })
            })
            .collect(),
    }))
}

/// Request parameters: an optional `window_ms`.
pub fn window_ms(params: &Value) -> Result<i64, String> {
    match params {
        Value::Null => return Ok(DEFAULT_WINDOW_MS),
        Value::Object(_) => {}
        _ => return Err("params must be an object".into()),
    }
    match params.get("window_ms") {
        None | Some(Value::Null) => Ok(DEFAULT_WINDOW_MS),
        Some(value) => value
            .as_i64()
            .filter(|window| (1..=MAX_WINDOW_MS).contains(window))
            .ok_or_else(|| format!("window_ms must be an integer from 1 to {MAX_WINDOW_MS}")),
    }
}

mod reply_budget;
pub use reply_budget::fit_reply;

fn severity_rank(finding: &Value) -> u8 {
    match finding["severity"].as_str() {
        Some("error") => 0,
        Some("info") => 2,
        _ => 1,
    }
}

/// Completion latencies are boot-lifetime observations, independent of the
/// findings query window. Keep parked/model waits out of active-work quantiles.
pub fn attach_tool_call_latency(
    reply: &mut Value,
    requests: &crate::request_liveness::RequestLiveness,
) {
    reply["tool_call_latency"] = requests.tool_latency_snapshot();
    fit_reply(reply, REPLY_BUDGET_BYTES);
}

#[cfg(test)]
mod tool_latency_tests {
    use super::*;

    #[test]
    fn diagnostics_keeps_boot_latencies_when_findings_are_trimmed() {
        let requests = crate::request_liveness::RequestLiveness::new();
        drop(requests.time_tool_call("work", &json!({"action": "show"})));
        drop(requests.time_tool_call("room_wait", &json!({})));
        let mut reply = json!({
            "window_ms": 1,
            "findings": [{"samples": ["x".repeat(REPLY_BUDGET_BYTES)]}],
        });
        attach_tool_call_latency(&mut reply, &requests);
        assert_eq!(reply["tool_call_latency"]["scope"], "since_boot");
        assert_eq!(
            reply["tool_call_latency"]["active"]["work:show"]["count"],
            1
        );
        assert_eq!(
            reply["tool_call_latency"]["declared_wait"]["room_wait"]["count"],
            1
        );
        assert!(reply["findings"][0]["samples"]
            .as_array()
            .unwrap()
            .is_empty());
        assert!(serde_json::to_vec(&reply).unwrap().len() <= REPLY_BUDGET_BYTES);
    }
}

/// The two session questions the idle rule asks, each answered by the running
/// module's own ledger rather than by a second copy of the rule.
pub struct IdleChecks<'a> {
    /// Whether the session has an open blocking ask of its own.
    pub awaiting: &'a dyn Fn(&str) -> bool,
    /// Whether the worker behind the session is paused by its owner.
    pub paused: &'a dyn Fn(&str) -> bool,
}

/// Everything one reply needs from the running module, gathered once so the
/// checks read the same clock and the same in-memory view.
pub struct Inputs<'a> {
    pub store: &'a Arc<AlfonsoCoreStore>,
    pub activity: &'a SessionActivityTracker,
    pub report: &'a subc_client_rs::HealthReport,
    pub now: i64,
    pub candidacy: &'a HashMap<String, SessionCandidacy>,
    /// Git-backed standing findings from the periodic pass, never probed by a query.
    pub unshipped_settled_work: &'a [Value],
}

fn store_foreign_key_failure(store: &AlfonsoCoreStore) -> Option<Value> {
    use prefrontal_core_store::foreign_keys::BackgroundOutcome;
    let report = store.background_foreign_key_report()?;
    let summary = report.failure_summary()?;
    let (error, hint, scan_complete) = match &report.outcome {
        BackgroundOutcome::Clean => return None,
        BackgroundOutcome::Violations(error) => (error,
            "Rows point at rows that don't exist, so core serves reads only and refuses writes. Stop core, repair or remove the listed rows, confirm `PRAGMA foreign_key_check` returns no rows, then clear the tripped breaker in boot-strikes.json beside the store and restart core.", true),
        BackgroundOutcome::Incomplete(error) => (error,
            "The check could not finish, so whether any rows are broken is unknown. Writes stay available. Read the last error in the sample; core runs the check again at its next start.", false),
    };
    Some(json!({
        "check": "store_foreign_keys",
        "key": "store_foreign_keys",
        "severity": "error",
        "count": 1,
        "first_seen_ms": report.completed_at_ms,
        "last_seen_ms": report.completed_at_ms,
        "summary": summary,
        "hint": hint,
        "samples": [{"error": error, "attempts": report.attempts, "scan_complete": scan_complete,
            "elapsed_ms": report.elapsed.as_millis() as u64}],
    }))
}

fn refused_settings(
    check: &str,
    key: String,
    summary: String,
    path: &str,
    refusal: &SettingsRefusal,
    now: i64,
) -> Value {
    json!({
        "check": check,
        "key": key,
        "severity": "warn",
        "count": 1,
        "first_seen_ms": refusal.at_ms,
        "last_seen_ms": now,
        "summary": summary,
        "hint": "Correct the file. The change applies by itself.",
        "samples": [{"path": path, "code": refusal.code, "detail": refusal.reason}],
    })
}

/// The service refused the person's settings file, so what it says isn't in force.
pub fn refused_user_settings(settings: &AppliedSettings, now: i64) -> Option<Value> {
    let refusal = settings.refused_user()?;
    let path = paths::global_config_path().display().to_string();
    let runs_on = if settings.user_view().is_some() {
        "the last settings that worked"
    } else {
        "its default settings"
    };
    let summary = format!(
        "The settings file {path} was refused: {}. Prefrontal runs on {runs_on}.",
        refusal.reason.trim_end_matches('.')
    );
    Some(refused_settings(
        "user_settings_refused",
        "user_settings_refused".into(),
        summary,
        &path,
        &refusal,
        now,
    ))
}

/// Projects whose settings file the service refused.
pub fn refused_project_settings(settings: &AppliedSettings, now: i64) -> Vec<Value> {
    let user = settings.refused_user();
    settings
        .refused_projects()
        .into_iter()
        // A project's view contains the user's file, so a mistake there is refused
        // for every project too. The user's own finding reports it once.
        .filter(|refused| {
            !user.as_ref().is_some_and(|user| {
                user.code == refused.refusal.code && user.reason == refused.refusal.reason
            })
        })
        .map(|refused| {
            let path = refused.root.as_deref().map_or_else(
                || refused.project.clone(),
                |root| paths::project_config_path(root).display().to_string(),
            );
            let reason = refused.refusal.reason.trim_end_matches('.');
            let summary = if refused.keeps_last_view {
                format!("The project's settings file {path} was refused: {reason}. The project stays on its last settings that worked.")
            } else {
                format!("The project's settings file {path} was refused: {reason}. The project runs on your user settings, so its own rules don't apply, for example how long a question waits for an answer.")
            };
            refused_settings(
                "project_settings_refused",
                format!("project_settings_refused/{}", refused.project),
                summary,
                &path,
                &refused.refusal,
                now,
            )
        })
        .collect()
}

/// The first import of the identities was refused for a reason that doesn't
/// pass, so this computer shows no agents until somebody repairs that reason.
fn agents_not_imported(store: &AlfonsoCoreStore, now: i64) -> Result<Option<Value>, String> {
    use prefrontal_core_store::agent_identity_replica::CutoverState;
    let failed = |error: prefrontal_core_store::CoreStoreError| error.to_string();
    if store.agent_identity_cutover_state().map_err(failed)? != Some(CutoverState::AwaitingImport) {
        return Ok(None);
    }
    let Some(enrollment) = store.agent_identity_import_enrollment().map_err(failed)? else {
        return Ok(None);
    };
    let code = enrollment["outcome"]["code"].as_str().unwrap_or_default();
    if enrollment["outcome_kind"] != "refusal"
        || crate::agent_identity_relay::import_refusal_passes(code)
    {
        return Ok(None);
    }
    Ok(Some(json!({
        "check": "agents_not_imported",
        "key": "agents_not_imported",
        "severity": "error",
        "count": 1,
        "first_seen_ms": now,
        "last_seen_ms": now,
        "summary": format!("Agents and Projects refused to hand over its list of Fonsos ({code}), so no Fonso can be shown or started. This answer isn't one that passes by itself."),
        "hint": "Read `detail` for its reason and repair it there, then restart prefrontal.",
        "samples": [{"code": code, "detail": enrollment["outcome"]["message"]}],
    })))
}

fn slow_store_access(store: &AlfonsoCoreStore) -> impl Iterator<Item = Value> {
    store.slow_store_access().into_iter().map(|access| {
        let first = access.samples.iter().map(|s| s.at_ms).min().unwrap_or(0);
        let last = access.samples.iter().map(|s| s.at_ms).max().unwrap_or(0);
        let samples: Vec<_> = access.samples.iter().map(|sample| json!({
            "label": access.label,
            "duration_ms": sample.duration.as_millis() as u64,
            "at_ms": sample.at_ms,
            "kind": sample.kind.as_str(),
            "phase": if sample.wait { "wait" } else { "execution" },
            "wait": sample.wait,
        })).collect();
        let contention = access.contention.as_ref().map(|c| {
            let connection = match c.kind {
                prefrontal_core_store::access_timing::AccessKind::Write => "writer",
                prefrontal_core_store::access_timing::AccessKind::Read => "read_pool",
            };
            let holders: Vec<_> = c.holders.iter().map(|h| json!({
                "label": h.label,
                "held_ms": h.duration.as_millis() as u64,
            })).collect();
            let evidence = c.holders.iter().map(|h| format!("{} ({} ms)", h.label, h.duration.as_millis()))
                .collect::<Vec<_>>().join(", ");
            // Each duration is how long that holder overlapped this wait.
            let wording = match c.kind {
                prefrontal_core_store::access_timing::AccessKind::Write =>
                    "the write connection was held during this wait by",
                prefrontal_core_store::access_timing::AccessKind::Read =>
                    "every read connection was in use; the longest holders during this wait were",
            };
            (format!("held_by: {wording} {evidence}"), json!({
                "connection": connection, "wait_ms": c.wait.as_millis() as u64,
                "at_ms": c.at_ms, "holders": holders,
            }))
        });
        let mut finding = json!({
            "check": "slow_store_access",
            "key": format!("slow_store_access/{}:{:016x}", access.label, access.label_hash),
            "severity": if access.error { "error" } else { "warn" },
            "count": access.count,
            "first_seen_ms": first,
            "last_seen_ms": last,
            "summary": format!(
                "{}: {} store calls since collection began; max execution {} ms, max wait {} ms; slow access in the last 15 minutes.",
                access.label, access.count, access.max.as_millis(), access.wait_max.as_millis()),
            "samples": samples,
            "hint": "Inspect this operation or background pass and its SQL/query plan on the live store. A wait sample means connection contention: investigate the operation named in held_by, which held the connection, not this one's SQL.",
            "execution_total_ms": access.total.as_millis() as u64,
            "wait_total_ms": access.wait_total.as_millis() as u64,
            "window_ms": 900_000,
            "slow_window_total_ms_lower_bound": access.slow_total.as_millis() as u64,
        });
        if let Some((line, evidence)) = contention {
            let summary = finding["summary"].as_str().unwrap();
            finding["summary"] = json!(format!("{summary}\n{line}"));
            finding["held_by"] = json!(line);
            finding["contention"] = evidence;
        }
        finding
    })
}

/// Serve one `diagnostics.findings` request for an already-admitted caller.
///
/// `idle_checks` answers whether a session is waiting on its own ask or is paused;
/// both are the running module's own views, so the idle rule here is the same one
/// its nudges apply.
pub fn reply(
    inputs: Inputs<'_>,
    params: Value,
    idle_checks: &IdleChecks<'_>,
) -> Result<Value, FatalError> {
    let Inputs {
        store,
        activity,
        report,
        now,
        candidacy,
        unshipped_settled_work,
    } = inputs;
    let window = window_ms(&params).map_err(FatalError::invalid)?;
    let since = now.saturating_sub(window);
    let store_error = FatalError::store;

    let running = store.diagnostics_running_masons().map_err(store_error)?;
    let checks = [
        runner_head_refresh_failed(store, now).map_err(|error| store_error(error.to_string()))?,
        runner_head_conversion_blocked(store, now)
            .map_err(|error| store_error(error.to_string()))?,
        operator_harness_switch_stalled(store, now)
            .map_err(|error| store_error(error.to_string()))?,
        overdue_runner_inbox_sends(
            store
                .inbox_overdue_runner_queue_owners(now)
                .map_err(|error| store_error(error.to_string()))?,
            now,
        ),
        seat_failures(store.diagnostics_failed_seats(since).map_err(store_error)?),
        stuck_effects(
            store
                .diagnostics_stuck_effects(now, STUCK_EFFECT_GRACE_MS)
                .map_err(store_error)?,
            now,
        ),
        idle_masons(store, running.clone(), candidacy, idle_checks, now),
        contract_stalls(contract_stall_rows(store, running, now)),
        worker_infrastructure_failures(
            store
                .diagnostics_terminal_tasks(since)
                .map_err(store_error)?,
        ),
        queued_launches(
            store
                .diagnostics_queued_launches(now.saturating_sub(QUEUED_LAUNCH_MS))
                .map_err(store_error)?,
            now,
        ),
        health_degraded(report, now),
        preservation_exhausted(report, since, now),
    ];

    let inbox = inbox_checks(
        store
            .diagnostics_stranded_inbox(now.saturating_sub(STRANDED_INBOX_AGE_MS), now)
            .map_err(store_error)?,
        now,
        activity,
    );
    let mut findings: Vec<Value> = checks
        .into_iter()
        .chain(inbox)
        .flatten()
        .map(Check::into_finding)
        .chain(
            runner_head_fixed_member_findings(store)
                .map_err(|error| store_error(error.to_string()))?,
        )
        .chain(store_foreign_key_failure(store))
        .chain(agents_not_imported(store, now).map_err(store_error)?)
        .chain(slow_store_access(store))
        .chain(tool_result_json_dumps(store, since).map_err(store_error)?)
        .chain(unshipped_settled_work.iter().cloned())
        .collect();
    // Worst first, then the widest: a reader who reads one line reads the most
    // actionable one, and the tail is the smallest concern, which the size budget
    // may drop first.
    findings.sort_by(|left, right| {
        severity_rank(left)
            .cmp(&severity_rank(right))
            .then_with(|| {
                right["count"]
                    .as_i64()
                    .unwrap_or(0)
                    .cmp(&left["count"].as_i64().unwrap_or(0))
            })
            .then_with(|| {
                left["check"]
                    .as_str()
                    .unwrap_or_default()
                    .cmp(right["check"].as_str().unwrap_or_default())
            })
    });
    let mut reply = json!({
        "generated_at_ms": now,
        "window_ms": window,
        "findings": findings,
    });
    fit_reply(&mut reply, REPLY_BUDGET_BYTES);
    Ok(reply)
}

/// Masons that filed a contract-stall ask, or whose current run recorded a
/// submission the schema never validated: the declaration never reached the shape
/// it was written for, so nothing that run submitted was accepted.
///
/// A store failure yields no stalls rather than failing the whole read: the other
/// checks still describe the fleet, and a partial reply tells a reader more than an
/// error for all of it.
fn contract_stall_rows(
    store: &Arc<AlfonsoCoreStore>,
    running: Vec<DiagnosticsTaskRow>,
    now: i64,
) -> Vec<Value> {
    let mut out = Vec::new();
    for row in running {
        if store.task_has_held_worker_ask(&row.task_id).unwrap_or(true) {
            continue;
        }
        let Some(session) = row
            .session_id
            .as_deref()
            .filter(|session| !session.is_empty())
        else {
            continue;
        };
        let task = crate::task_lifecycle::diagnostics_task_record(&row);
        let state = parse_llm_runner_run_state(&task);
        // Only the current run is still fixable; a submission recorded for an
        // earlier run of the same task was already recovered from.
        let unvalidated = state.status_run_id().is_some_and(|run| {
            state.mason_submissions.get(run).is_some_and(|submission| {
                crate::finalization_contract::mason_submission_in_task_window(
                    &task, &state, submission,
                ) && crate::structured_output::RunReport::from_status_member(Some(
                    &submission.report,
                ))
                .is_some_and(|report| report.validation == "absent")
            })
        });
        let stalled_ask = store
            .diagnostics_contract_stall_ask(&row.task_id)
            .unwrap_or(false);
        if !unvalidated && !stalled_ask {
            continue;
        }
        out.push(json!({
            "task_id": row.task_id,
            "session_id": session,
            "agent": row.agent,
            "reason": if unvalidated { "submission_validation_absent" } else { "contract_stall_ask" },
            "run_started_at_ms": row.started_at_ms,
            "checked_at_ms": now,
        }));
    }
    out.sort_by(|left, right| {
        left["run_started_at_ms"]
            .as_i64()
            .unwrap_or(0)
            .cmp(&right["run_started_at_ms"].as_i64().unwrap_or(0))
            .then_with(|| {
                left["task_id"]
                    .as_str()
                    .unwrap_or_default()
                    .cmp(right["task_id"].as_str().unwrap_or_default())
            })
    });
    out
}
