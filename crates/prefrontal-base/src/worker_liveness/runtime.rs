//! Runtime declarations physically owned by the worker-liveness behavior family.
//!
//! The item macro expands in `manager_runtime.rs`, where liveness declarations
//! share the runtime module's imports.

use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, TranscriptOrder};
use serde_json::Value;

pub fn last_user_is_finalizing(messages: &[CanonicalMessage], finalize: &str) -> bool {
    messages
        .iter()
        .rev()
        .find(|message| message.role == "user" && !message.notice)
        .is_some_and(|message| {
            message
                .parts
                .iter()
                .any(|part| matches!(part, CanonicalPart::Text { text } if text.contains(finalize)))
        })
}

#[cfg(test)]
#[test]
fn template_datetime_notice_does_not_hide_finalizing_prompt() {
    let raw: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
    ))
    .unwrap();
    let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(raw).unwrap();
    let notice = snapshot.messages[0].clone();
    assert!(notice.notice);
    let mut prompt = notice.clone();
    prompt.notice = false;
    prompt.parts = vec![CanonicalPart::Text {
        text: "finish your answer".into(),
    }];
    assert!(last_user_is_finalizing(
        &[prompt, notice.clone()],
        "finish your answer"
    ));
    assert!(!last_user_is_finalizing(
        &[notice],
        "Now: Wed 18 Nov 22:52Z"
    ));
}

pub const MODEL_OUTPUT_TRUNCATED: &str = "model_output_truncated";
pub const PROVIDER_QUOTA_EXHAUSTED: &str = "provider_quota_exhausted";
/// Attempt error recorded when Broca reports a consult run `interrupted`: Broca
/// itself stopped the run (its restart seal ends every in-flight run this way),
/// neither the model nor this module. Like a dropped transport, it says nothing
/// about the model, so the attempt is resent rather than counted as a failure.
pub const RUN_INTERRUPTED: &str = "run_interrupted";
/// Cancel-grace code for an attempt whose run Broca interrupted before its own
/// deadline. It keeps such an expiry from counting toward the terminal-replay
/// allowance. A failed row keeps the error the harvest recorded ([`RUN_INTERRUPTED`]),
/// so this code lands on the row only when the harvest recorded none.
pub const INTERRUPTED_RUN_GRACE_CODE: &str = "cancel_grace_interrupted_run_superseded";
/// Whether an attempt error code says Broca interrupted the run. Retry paths treat
/// such an attempt like a transient transport drop: the same seat gets the same
/// prompt in a fresh run, and a panel seat whose last attempt ended this way has
/// not missed the round.
pub fn is_interrupted_run_code(code: &str) -> bool {
    code == RUN_INTERRUPTED || code == INTERRUPTED_RUN_GRACE_CODE
}

/// Whether an attempt's recorded error says its provider refused the input
/// ([`crate::llm_runner_consumer::PROVIDER_REFUSED`]). Such an attempt is never resent to
/// the same model: a refusal repeats on the same input.
pub fn attempt_error_is_provider_refused(error_json: Option<&str>) -> bool {
    error_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|error| error.get("code").and_then(Value::as_str).map(str::to_owned))
        .is_some_and(|code| code == crate::llm_runner_consumer::PROVIDER_REFUSED)
}
const HOST_QUOTA_PREFIX: &str = "All ";
const HOST_QUOTA_ACCOUNTS: &str = " account(s) rate-limited for ";
const HOST_QUOTA_RESET: &str = ". Quota resets in ";
const HOST_QUOTA_SUFFIX: &str = ". Add more accounts with `opencode auth login` or wait and retry.";

/// Parsed form of the host's terminal account-pool quota banner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderQuotaExhaustion {
    pub provider: String,
    pub reset_window: String,
    pub retry_after_secs: u64,
    pub host_text: String,
}

/// Parse only the complete host-generated account-pool banner. Quota-related prose is not
/// routing evidence, so every fixed phrase and the complete input must match.
pub fn parse_host_rate_limit_text(text: &str) -> Option<ProviderQuotaExhaustion> {
    let body = text.strip_prefix(HOST_QUOTA_PREFIX)?;
    let (account_count, body) = body.split_once(HOST_QUOTA_ACCOUNTS)?;
    if account_count.is_empty() || !account_count.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let accounts = account_count.parse::<u64>().ok()?;
    if accounts == 0 || accounts.to_string() != account_count {
        return None;
    }
    let (provider, body) = body.split_once(HOST_QUOTA_RESET)?;
    if provider.is_empty()
        || !provider
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | '/'))
    {
        return None;
    }
    let reset_window = body.strip_suffix(HOST_QUOTA_SUFFIX)?;
    let retry_after_secs = parse_host_reset_window(reset_window)?;
    if retry_after_secs == 0 {
        return None;
    }
    Some(ProviderQuotaExhaustion {
        provider: provider.to_string(),
        reset_window: reset_window.to_string(),
        retry_after_secs,
        host_text: text.to_string(),
    })
}

/// The host prints the reset window with its two largest non-zero units in descending
/// order: `26h 22m`, `28m 26s`, `9m 40s`, and a single unit when the rest is zero.
/// Both minute-only and hour-inclusive forms must parse so a long provider cooldown
/// still schedules recovery. Units may appear once each, in descending order;
/// anything else is not the banner.
fn parse_host_reset_window(reset_window: &str) -> Option<u64> {
    const UNITS: [(char, u64); 3] = [('h', 3_600), ('m', 60), ('s', 1)];
    let mut total = 0u64;
    let mut next_unit = 0usize;
    let mut seen = 0usize;
    for token in reset_window.split(' ') {
        let unit = token.chars().last()?;
        let digits = &token[..token.len() - unit.len_utf8()];
        if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let position = UNITS[next_unit..]
            .iter()
            .position(|(name, _)| *name == unit)?;
        let (_, seconds_per_unit) = UNITS[next_unit + position];
        let value = digits.parse::<u64>().ok()?;
        if unit != 'h' && value >= 60 {
            return None;
        }
        total = total.checked_add(value.checked_mul(seconds_per_unit)?)?;
        next_unit += position + 1;
        seen += 1;
    }
    (seen > 0).then_some(total)
}

/// Inspect text parts from only the newest assistant message. An older banner must not override a
/// newer assistant reply, and joining the parts preserves a host banner split across stream chunks.
pub fn newest_assistant_provider_quota(
    messages: &[CanonicalMessage],
) -> Option<ProviderQuotaExhaustion> {
    let order = TranscriptOrder::new(messages);
    let (_, newest) = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| message.role == "assistant")
        .max_by(|left, right| order.cmp(*left, *right))?;
    let text = newest
        .parts
        .iter()
        .filter_map(|part| match part {
            CanonicalPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<String>();
    parse_host_rate_limit_text(&text)
}

/// Three-valued classification of a finalized task's daemon-created OpenCode session.
///
/// A store read error must not share a verdict with authoritative absence: the sweep
/// persists `AlreadyGone` from `NotWorker`, and that disposition is never reselected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinalizedWorkerSession {
    Worker(String),
    NotWorker,
    Unknown(String),
}

/// Outcome of attempting to record a finalized-worker abort intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinalizedWorkerSessionClose {
    NotWorker,
    /// The session-to-task read failed, so it is unknown whether the session is a worker.
    Unknown(String),
    /// The session is a worker, but no live provider can carry the abort right now.
    NoLiveOwner,
}

/// Host-probe result for one finalized worker session. `Unknown` must not stamp a
/// terminal disposition: the due query already reselects undisposed rows.

#[macro_export]
macro_rules! worker_liveness_items {
    () => {
        use $crate::worker_liveness::service_items::clear_dead_open_observation;
        use $crate::worker_liveness::service_items::committed_idle_finalize_action;
        use $crate::worker_liveness::service_items::committed_idle_finalize_escalation_due;
        use $crate::worker_liveness::service_items::committed_idle_finalize_generation_advanced;
        use $crate::worker_liveness::service_items::committed_idle_finalize_has_durable_stale_probe;
        use $crate::worker_liveness::service_items::committed_idle_finalize_state;
        use $crate::worker_liveness::service_items::completed_undeclared_action;
        use $crate::worker_liveness::service_items::completed_undeclared_decision_probe_with;
        use $crate::worker_liveness::service_items::completed_undeclared_quiet_elapsed;
        use $crate::worker_liveness::service_items::completed_undeclared_worktree_observation;
        use $crate::worker_liveness::service_items::completed_undeclared_worktree_observation_with;
        use $crate::worker_liveness::service_items::dead_open_assistant_is_sustained;
        use $crate::worker_liveness::service_items::failure_detail_detected_at;
        use $crate::worker_liveness::service_items::latest_run_declaration_block;
        use $crate::worker_liveness::service_items::newest_assistant_is_open;
        use $crate::worker_liveness::service_items::newest_assistant_message;
        use $crate::worker_liveness::service_items::newest_assistant_recency;
        use $crate::worker_liveness::service_items::observe_dead_open_assistant;
        #[cfg(test)]
        use $crate::worker_liveness::service_items::pending_tool_busy;
        use $crate::worker_liveness::service_items::pending_tool_busy_without_provider_boundary;
        use $crate::worker_liveness::service_items::pending_tool_suppression_line;
        use $crate::worker_liveness::service_items::probe_liveness_concurrently;
        use $crate::worker_liveness::service_items::progress_last_message_at;
        use $crate::worker_liveness::service_items::released_silent_stall_state;
        use $crate::worker_liveness::service_items::revival_generation_check_state;
        use $crate::worker_liveness::service_items::revival_generation_outcome;
        use $crate::worker_liveness::service_items::revival_wake_recheck;
        pub use $crate::worker_liveness::service_items::run_declaration_block;
        use $crate::worker_liveness::service_items::silent_stall_action_for_observation;
        use $crate::worker_liveness::service_items::silent_stall_generation_activity_ms;
        use $crate::worker_liveness::service_items::silent_stall_generation_resumed;
        use $crate::worker_liveness::service_items::silent_stall_liveness_disposition;
        use $crate::worker_liveness::service_items::silent_stall_observation_state;
        use $crate::worker_liveness::service_items::silent_stall_probe_due;
        use $crate::worker_liveness::service_items::silent_stall_release_probe_due;
        use $crate::worker_liveness::service_items::silent_stall_state;
        use $crate::worker_liveness::service_items::stored_message_order;
        use $crate::worker_liveness::service_items::synthesized_commit_evidence_delivery;
        pub use $crate::worker_liveness::service_items::task_has_commit_contract;
        use $crate::worker_liveness::service_items::transport_resume_dead_error;
        use $crate::worker_liveness::service_items::transport_resume_dead_worktree_trailer;
        use $crate::worker_liveness::service_items::transport_resume_liveness_action;
        use $crate::worker_liveness::service_items::unconditional_completion_sweep_skip_reason;
        use $crate::worker_liveness::service_items::undeclared_idle_finalize_action;
        use $crate::worker_liveness::service_items::undeclared_idle_finalize_effect_id;
        use $crate::worker_liveness::service_items::undeclared_idle_finalize_prompt;
        use $crate::worker_liveness::service_items::undeclared_idle_finalize_state;
        use $crate::worker_liveness::service_items::undeclared_idle_message_id;
        pub use $crate::worker_liveness::service_items::worker_nudge_payload;
        use $crate::worker_liveness::service_items::worker_post_prompt_activity;
        use $crate::worker_liveness::service_items::worker_post_prompt_needs_host_observation;
        use $crate::worker_liveness::service_items::worker_unresponsive_error;
        use $crate::worker_liveness::service_items::write_committed_idle_finalize_state;
        use $crate::worker_liveness::service_items::write_revival_generation_check_state;
        use $crate::worker_liveness::service_items::write_silent_stall_state;
        pub use $crate::worker_liveness::service_items::AssistantCheckpoint;
        pub use $crate::worker_liveness::service_items::CommittedDeliveryEvidence;
        use $crate::worker_liveness::service_items::CommittedIdleFinalizeAction;
        use $crate::worker_liveness::service_items::CommittedIdleFinalizeState;
        use $crate::worker_liveness::service_items::CompletedUndeclaredAction;
        use $crate::worker_liveness::service_items::CompletedUndeclaredDecisionProbe;
        use $crate::worker_liveness::service_items::CompletedUndeclaredWorktreeObservation;
        use $crate::worker_liveness::service_items::MasonReportRetryEvent;
        pub use $crate::worker_liveness::service_items::PendingToolBusy;
        use $crate::worker_liveness::service_items::PendingToolBusyReason;
        pub use $crate::worker_liveness::service_items::PendingToolIdleArm;
        use $crate::worker_liveness::service_items::RevivalGenerationCheckState;
        use $crate::worker_liveness::service_items::RevivalGenerationOutcome;
        use $crate::worker_liveness::service_items::RevivalWakeRecheck;
        use $crate::worker_liveness::service_items::SilentStallAction;
        use $crate::worker_liveness::service_items::SilentStallLivenessDisposition;
        use $crate::worker_liveness::service_items::SilentStallState;
        use $crate::worker_liveness::service_items::TransportResumeLivenessAction;
        use $crate::worker_liveness::service_items::UnconditionalCompletionSweepGuard;
        use $crate::worker_liveness::service_items::UndeclaredIdleFinalizeAction;
        use $crate::worker_liveness::service_items::UndeclaredIdleFinalizeState;
        pub use $crate::worker_liveness::service_items::WorkerLivenessConfig;
        pub use $crate::worker_liveness::service_items::WorkerLivenessObservation;
        use $crate::worker_liveness::service_items::WorkerUnresponsiveTrigger;
        pub use $crate::worker_liveness::service_items::COMMITTED_IDLE_FINALIZE_ESCALATION_MS;
        use $crate::worker_liveness::service_items::COMMITTED_IDLE_FINALIZE_PROMPT;
        use $crate::worker_liveness::service_items::DEAD_OPEN_CONSECUTIVE_PROBES;
        use $crate::worker_liveness::service_items::DEAD_OPEN_SUSTAINED_MS;
        use $crate::worker_liveness::service_items::DEGENERATE_OUTPUT_ACTIVE_WINDOW_MS;
        use $crate::worker_liveness::service_items::DEGENERATE_OUTPUT_SAMPLE_INTERVAL_MS;
        use $crate::worker_liveness::service_items::FAILURE_DETAIL_STALE_MS;
        use $crate::worker_liveness::service_items::LIVENESS_PROBE_CONCURRENCY;
        #[cfg(test)]
        pub use $crate::worker_liveness::service_items::LIVENESS_TRANSCRIPT_TEST_GATES;
        use $crate::worker_liveness::service_items::MAX_STALL_NUDGE_ATTEMPTS;
        use $crate::worker_liveness::service_items::OPEN_ASSISTANT_DEFER_MAX_MS;
        pub use $crate::worker_liveness::service_items::SESSION_ERROR_CONTINUATION_PROMPT;
        use $crate::worker_liveness::service_items::SILENT_HANG_MIN_DURATION_MS;
        use $crate::worker_liveness::service_items::SILENT_HANG_ROUTE_COOLDOWN_MS;
        use $crate::worker_liveness::service_items::SILENT_STALL_CONSECUTIVE_PROBES;
        use $crate::worker_liveness::service_items::SILENT_STALL_PROBE_INTERVAL_MS;
        use $crate::worker_liveness::service_items::SILENT_STALL_RELEASE_COOLDOWN_MS;
        use $crate::worker_liveness::service_items::SILENT_STALL_RESUME_CHECK_MS;
        use $crate::worker_liveness::service_items::SILENT_STALL_STALE_AFTER_MS;
        use $crate::worker_liveness::service_items::SILENT_STALL_TERMINALIZE_AFTER_MS;
        use $crate::worker_liveness::service_items::STALL_CONTINUATION_PROMPT;
        use $crate::worker_liveness::service_items::STALL_NUDGE_AFTER_MS;
        use $crate::worker_liveness::service_items::STALL_NUDGE_INTERVAL_MS;
        use $crate::worker_liveness::service_items::STALL_TERMINALIZE_AFTER_MS;
        use $crate::worker_liveness::service_items::TRANSPORT_AUTO_RESUME_MAX;
        use $crate::worker_liveness::service_items::UNCONDITIONAL_COMPLETION_SWEEP_INTERVAL_MS;
        use $crate::worker_liveness::service_items::UNCONDITIONAL_COMPLETION_SWEEP_LIMIT;
        use $crate::worker_liveness::service_items::UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS;
        use $crate::worker_liveness::service_items::UNDECLARED_IDLE_FINALIZE_MAX_NUDGES;
        use $crate::worker_liveness::service_items::WORKER_POST_PROMPT_QUIET_MS;

        /// The finalized-worker reaper shares the recovery cadence, so one stale backlog cannot monopolize

        #[cfg(test)]
        fn silent_stall_action(
            config: WorkerLivenessConfig,
            now: i64,
            last_activity_ms: i64,
            state: &SilentStallState,
        ) -> SilentStallAction {
            silent_stall_action_for_observation(config, now, last_activity_ms, state, false)
        }
    };
}

pub use crate::worker_liveness_items;
