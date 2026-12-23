use crate::task_lifecycle::work_delivery_items::format_notice_time;
use crate::worktree_runtime::service_items::WorktreePreparation;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::effects::types::EffectIntent;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
use serde_json::Value;

/// Serializes the store half of `work.restamp` (the state-version read and the audited
/// write) across every item in this process. See `task_lifecycle_work_restamp_op`.
pub static RESTAMP_WRITE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The terminal reason of a worker that was stopped for repeating one tool call.
pub const CIRCUIT_BREAKER_TERMINAL_REASON: &str = "circuit_breaker";

/// The last error of that worker. `repetition` says which call it was, and how often.
pub fn repeated_call_last_error(repetition: &str) -> String {
    format!("the worker was stopped because it kept repeating one tool call: {repetition}")
}

pub fn parent_terminal_launch_reply(parent_session_id: &str) -> Value {
    json!({
        "ok": false,
        "code": "parent_terminal",
        "error": format!(
            "Cannot launch a child; managed parent session {parent_session_id} is terminal"
        ),
        "parentSessionId": parent_session_id,
    })
}

/// How many status sweeps in a row must not list a session before the crash check looks
/// for it. One missing answer can come from a runner that is just restarting.
pub const ABSENT_SWEEPS_BEFORE_CHECK: u32 = 3;

/// Max concurrent gate evals. Sized below the host connection's read capacity so
/// the slow sweep's reads are never starved.
pub const MAX_CONCURRENT_GATE_EVALS: usize = 4;

/// Max concurrent status polls in the slow sweep. Bounds the burst of host
/// session_status reads while letting a slow provider stall only its own poll.
pub const MAX_CONCURRENT_STATUS_POLLS: usize = 8;

/// Max concurrent session.deleted cascades. Bounds the spawn fan-out under a delete storm (a parent
/// with many children, or a bulk teardown) so cascades do not pile up on the single store Mutex.
pub const MAX_CONCURRENT_DELETE_CASCADES: usize = 4;

/// Per-provider sub-cap on concurrent status polls (< MAX_CONCURRENT_STATUS_POLLS) so one down
/// provider cannot monopolize the global poll budget and starve healthy providers.
pub const MAX_POLLS_PER_PROVIDER: usize = 4;

/// How long after a terminal a finalization intent (notify/abort) waits before the
/// finalization reconciler will redrive it. The eager in-process dispatch settles it well
/// inside this window on the happy path; the grace exists so a crash mid-finalize recovers
/// quickly without the reconciler racing the eager dispatch on every normal completion.
pub const FINALIZE_DISPATCH_GRACE_MS: i64 = 5_000;

/// The redrive deadline carried on a finalization intent. NOTE: for the SIDE-EFFECT finalization
/// types (notify_parent / abort_session) the reconciler NEVER gives up (decide_reconcile
/// reschedules them indefinitely: losing a wake/abort is permanent and unrecoverable), so this
/// deadline does not terminalize them; it only bounds OTHER deadline-bearing intents. Side-effect
/// intents stay unsettled (retained, surfaced in the health unsettled-intent depth) until they land.
pub const FINALIZE_RECONCILE_DEADLINE_MS: i64 = 10 * 60_000;

/// Keep the parent tool-metadata patch durable for a full day. Unlike the old in-process

/// Wall-clock window the durable INITIAL-PROMPT effect (the worker's first task message) reconciles
/// before giving up. Bounded (not never-give-up): a `running` task whose first prompt never lands has
/// an escape: the zombie-start backstop fails it `zombie_start` (resumeAllowed) + aborts the bound
/// session, so the parent/router can re-dispatch. (A finalization wake, by contrast, redrives forever
/// because a terminal task has NO later path to re-emit it.) The zombie-start path is exempted while
/// THIS intent is still unsettled, so a worker waiting for its first prompt is never killed early.
pub const INITIAL_PROMPT_RECONCILE_DEADLINE_MS: i64 = 5 * 60_000;

/// How long preparing a task's worktree (re-creating the directory and the copy-on-write
/// cache hydration) may run before the task is failed as `worktree_preparation_stuck`.
/// An explicit limit rather than a progress measure: hydration clones each cache
/// directory with one copy-on-write call (minutes for a large `target/`), so there is no intermediate progress to observe. Six times the prompt-delivery
/// deadline leaves room for a large tree on a heavily loaded host.
pub const WORKTREE_PREPARATION_LIMIT_MS: i64 = 30 * 60_000;

/// Terminal reason for a launch whose worktree preparation never finished (see
/// `WORKTREE_PREPARATION_LIMIT_MS`). The worker session exists but was never prompted.
pub const WORKTREE_PREPARATION_STUCK: &str = "worktree_preparation_stuck";

/// Terminal reason for a running task whose first prompt was never delivered to its session:
/// the initial-prompt effect settled terminal without delivery and the session produced no
/// output. The host or its transport failed, not the model, so no route outcome is recorded.
pub const INITIAL_PROMPT_UNDELIVERED: &str = "initial_prompt_undelivered";

/// The launch path's decision for a bound task still `starting` after a non-durable
/// initial-prompt attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitialPromptGiveUp {
    /// Keep the task `starting`; a later recovery pass retries the prompt.
    Wait,
    /// The prompt could not be delivered within the deadline after the worktree was ready.
    Undeliverable,
    /// Worktree preparation has been running past `WORKTREE_PREPARATION_LIMIT_MS`.
    PreparationStuck { preparing_for_ms: i64 },
}

/// Decide whether a launch whose first prompt has not landed should give up. Time the task
/// spent preparing its own worktree does not count against the prompt: the deadline runs from
/// when the worktree became ready (or from the task start when no preparation was recorded,
/// e.g. a task without a worktree or after a module restart). While a worktree operation is in
/// flight the prompt is only waiting, unless the recorded preparation has run past its limit.
pub fn initial_prompt_give_up(
    task_started_at: i64,
    preparation: Option<WorktreePreparation>,
    worktree_op_in_flight: bool,
    now: i64,
) -> InitialPromptGiveUp {
    if worktree_op_in_flight {
        return match preparation {
            Some(p) if p.ready_at.is_none() => {
                let preparing_for_ms = now.saturating_sub(p.started_at);
                if preparing_for_ms >= WORKTREE_PREPARATION_LIMIT_MS {
                    InitialPromptGiveUp::PreparationStuck { preparing_for_ms }
                } else {
                    InitialPromptGiveUp::Wait
                }
            }
            _ => InitialPromptGiveUp::Wait,
        };
    }
    let anchor = preparation
        .and_then(|p| p.ready_at)
        .map_or(task_started_at, |ready_at| ready_at.max(task_started_at));
    if now.saturating_sub(anchor) >= INITIAL_PROMPT_RECONCILE_DEADLINE_MS {
        InitialPromptGiveUp::Undeliverable
    } else {
        InitialPromptGiveUp::Wait
    }
}

/// Terminal reason for a revived run (follow-up or resume) whose prompt never reached the worker
/// session within the prompt-delivery deadline. It names the failure so the parent does not read
/// the run as a completed revision or a worker crash: nothing was asked of the worker.
pub const REVIVAL_PROMPT_UNDELIVERED: &str = "follow_up_prompt_undelivered";

/// Whether the prompt that started a task's current run reached its session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunPromptLanding {
    /// The task's first run. Its launch prompt is owned by the start path and its own give-up.
    FirstRun,
    /// A delivered receipt on the run's prompt intent, or a message created in this run.
    Landed,
    /// The run's prompt intent is still being delivered, or a store read failed: no verdict yet.
    Pending,
    /// Routing refused admission and the prompt has a scheduled account recheck.
    WaitingForAccount { next_check_at: i64 },
    /// No evidence the prompt reached the session and nothing is still delivering it.
    Undelivered,
}

pub fn prompt_intent_receipt(intent: &EffectIntent, now: i64) -> RunPromptLanding {
    match intent.status {
        EffectStatus::Completed => RunPromptLanding::Landed,
        EffectStatus::SentPending | EffectStatus::OutcomeUnknown => {
            // The reconciler clears the error at the start of the next admission attempt.
            // The payload's budget alone is not a hold, nor is the provider's reset a deadline.
            let Some(wait) =
                crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref())
            else {
                return RunPromptLanding::Pending;
            };
            if now >= wait.deadline || wait.retry_at > wait.deadline {
                return RunPromptLanding::Undelivered;
            }
            RunPromptLanding::WaitingForAccount {
                next_check_at: intent
                    .next_reconcile_at
                    .unwrap_or(wait.retry_at)
                    .min(wait.retry_at),
            }
        }
        EffectStatus::WaitingOnRun | EffectStatus::NotSent => RunPromptLanding::Pending,
        EffectStatus::Terminal | EffectStatus::Superseded => RunPromptLanding::Undelivered,
    }
}

pub fn prompt_account_wait_text(next_check_at: i64) -> String {
    format!("The prompt is waiting for a provider account that is at its limit. It is delivered when the account frees; next check {}.", format_notice_time(next_check_at))
}

pub fn revival_prompt_account_wait_reply(
    action: &str,
    session_id: &str,
    next_check_at: i64,
) -> Value {
    json!({
        "ok": true, "action": action, "state": "running", "sessionId": session_id,
        "generationCheck": "armed", "delivery": "account_wait", "nextCheckAt": next_check_at,
        "accountWait": prompt_account_wait_text(next_check_at),
    })
}

pub fn is_revival_account_refusal(intent: &EffectIntent) -> bool {
    intent.status == EffectStatus::Terminal
        && intent
            .error_code
            .as_deref()
            .is_some_and(crate::routing_wait::account_refusal_code)
}

/// A named account retry uses the failed run ID. An unnamed retry uses the
/// failed send ID. Only follow attempts tied to the revival's original send.
pub(crate) fn linked_revival_prompt_receipt<'a>(
    store: &AlfonsoCoreStore,
    task_id: &str,
    failed_runs: impl IntoIterator<Item = &'a str>,
    intent: &'a EffectIntent,
    receipt: impl Fn(&EffectIntent) -> RunPromptLanding,
) -> RunPromptLanding {
    let suffixes = failed_runs
        .into_iter()
        .chain(std::iter::once(intent.effect_id.as_str()));
    let mut pending = RunPromptLanding::Undelivered;
    for suffix in suffixes {
        let effect_id = format!("account-reprobe-{task_id}-{suffix}");
        let retry = match store.get_intent(&effect_id) {
            Ok(Some(retry))
                if retry.task_id == intent.task_id
                    && retry.created_at >= intent.created_at
                    && retry.target_session == intent.target_session =>
            {
                retry
            }
            Ok(_) => continue,
            Err(_) => return RunPromptLanding::Pending,
        };
        match receipt(&retry) {
            RunPromptLanding::Landed
                if serde_json::from_str::<Value>(&retry.payload_json).is_ok_and(|payload| {
                    payload["broca_account_retry_prompt"].as_str()
                        == Some(intent.effect_id.as_str())
                }) =>
            {
                return RunPromptLanding::Landed;
            }
            wait @ RunPromptLanding::WaitingForAccount { .. } => pending = wait,
            RunPromptLanding::Pending if pending == RunPromptLanding::Undelivered => {
                pending = RunPromptLanding::Pending
            }
            _ => (),
        }
    }
    pending
}

/// A non-compaction message of any role the host created at or after `run_started_at`: the
/// session ran a turn during this run, and a revived session is idle until its prompt lands, so
/// the prompt reached it. Assistant messages count, not only user ones, because the transcript
/// page is the newest messages: a revived worker that ran long enough pushes its prompt off the
/// page while its settled receipt is pruned; checking only user messages would then
/// classify an actively working worker as undelivered. Activity in the revived
/// session must therefore count as delivery progress even when no new commit exists.
pub fn session_activity_since(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    run_started_at: i64,
) -> bool {
    messages
        .iter()
        .any(|m| !m.is_compaction && m.created_at >= run_started_at)
}

/// How long the completing-recovery pass retries a `completing` row it cannot snapshot (no
/// session / no result / no readable transcript) before giving up as SnapshotFailed. Bounds a
/// row that no owner can otherwise resolve (drains are fenced from completing).
pub const COMPLETING_RECOVERY_DEADLINE_MS: i64 = 15 * 60_000;

/// On the SLOW CADENCE (not boot), a `completing` row may have a LIVE finalizer mid-flight (it
/// claimed running→completing then is reading its fresh snapshot to write the result). Recovery
/// must not race it: for a row with NO stored result yet, recovery waits this grace window (since
/// the durable claim timestamp) before reading a fresh transcript + winning the write-once
/// snapshot: else a lagging recovery read could permanently win with staler text than the live
/// finalizer's gate-validated read. MUST exceed CALL_TIMEOUT (10s) + channel-acquire latency by a
/// comfortable margin: a live finalizer that is slow ONLY because its provider is slow (its
/// acquire_channel + session_transcript can take up to CALL_TIMEOUT each) must still beat recovery
/// to the write-once snapshot, else recovery locks in staler text than the gate-validated read. At
/// 60s a finalizer would need >60s of host-read latency to lose, far beyond two CALL_TIMEOUTs. Tiny
/// vs the 15-min deadline. On BOOT there is no live finalizer, so recovery runs immediately.
pub const COMPLETING_RECOVERY_GRACE_MS: i64 = 60_000;

/// Extra delay after lease expiry before ask answer revival may take ownership from a non-Gone
/// provider.
pub const ASK_OWNER_REVIVAL_GRACE_MS: i64 = 10_000;
#[cfg(any(test, feature = "test-support"))]
pub const ASK_OWNER_LEASE_TTL_MS: i64 = 60_000;

/// Bound abort delivery in terminal tails so cleanup still runs if a provider hangs.
pub const TERMINAL_ABORT_DISPATCH_TIMEOUT_MS: u64 = 10_000;

pub const ASK_DELIVERY_PASS_LIMIT: usize = 128;

pub const COMPLETED_DELIVERY_BACKFILL_LIMIT: usize = 32;
