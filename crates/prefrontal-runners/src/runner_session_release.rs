//! The pass that cancels runs and releases runner sessions core has finished with.
//!
//! Core releases finished sidekick sessions only when their retention policy
//! keeps nothing. Fresh scenario probe sessions replaced by reset have their
//! own cleanup path. Other kept sessions are not released before expiry.
//! For kept workers, the ledger records only the run to cancel.
//!
//! For a due release intent, this pass stops any outstanding run before it
//! calls `session.release`, unless cancellation shows the session is already gone.
//! An abandoned, published switch source is already frozen and can skip cancellation.
//! The runner answers
//! `pending` (it deletes once the active run ends, on its own), `deleted` or
//! `absent`; each means core is done. Thalamus also answers `released` when it
//! deleted an imported copy and its claim on the source chat on this call (and
//! `absent` when that copy was already gone); it too means core is done. Failed
//! calls retry with backoff. If the
//! runner says core isn't the owner, ordinary release intents stop, but an
//! abandoned switch source keeps its cleanup obligation. A refused conditional
//! release (`revision_changed` or `run_active`) stops every intent: the runner
//! released nothing, and the same request cannot succeed when sent again.
//! `sealed_part_in_use` is a wait, not a failure: the session's messages are in
//! a sealed part, and it goes once `history_part_release` had the part deleted.
//! A runner that doesn't know a session the chat left has nothing to delete, so
//! that ends the row like `absent`.
//! The hidden copy of an archived or moved chat is released once its agent has
//! ended. A runner version that can't delete such a copy yet refuses
//! `session_held_elsewhere`, so the row stays and is asked again until an
//! updated runner deletes the copy.
//! A crash between the intent and the call, or between the call and marking
//! the row done, only repeats the call, and a repeated release answers
//! `absent`. An intent for a session that may not be released (an earlier
//! core recorded intents for kept sessions too) is marked finished as
//! `superseded` without calling the runner.

use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::future::Future;
use std::path::{Path, PathBuf};

use cortexkit_role_llm_runner::session_retention::{ReleaseReply, ReleaseState};
use prefrontal_core_store::{
    runner_session_release::{reason, SEALED_PART_IN_USE},
    AlfonsoCoreStore, CoreStoreError,
};
use serde_json::{json, Value};

use crate::llm_runner_consumer::session_retention::{
    conditional_release_refusal, may_release, OP_SESSION_RELEASE,
};
use crate::llm_runner_consumer::{
    parse_cancel_reply, parse_envelope, run_state_has_ended, session_read_gone, CancelReply,
    LlmRunnerCancelOutcome, LlmRunnerConsumer, LlmRunnerConsumerError, LlmRunnerLineageRunState,
    RunStatusEnvelope, OP_RUN_CANCEL, OP_RUN_STATUS,
};

/// Due intents released in one pass.
const PASS_LIMIT: i64 = 64;
/// First retry delay after a failed release call; doubled per attempt.
const FIRST_RETRY_MS: i64 = 1_000;
/// A former head's run can outlast several recovery passes. Start polling it
/// less often than the 30-second recovery cadence.
const FIRST_RUN_END_RETRY_MS: i64 = 60_000;
/// First retry of a release that waits for another one. That other release makes
/// it due again itself, so this poll only covers what core can't see.
pub(crate) const FIRST_WAIT_RETRY_MS: i64 = 60_000;
/// Longest delay between retries of one release.
const MAX_RETRY_MS: i64 = 60 * 60 * 1_000;
/// After this long core stops trying. The runner's retention policy is the
/// fallback when a release cannot be delivered. Releases of a retired agent's
/// chat have no such fallback, so they don't end by age.
const GIVE_UP_AFTER_MS: i64 = 31 * 24 * 60 * 60 * 1_000;
/// The outcome recorded for an intent dropped unsent because its session may
/// not be released (it is kept, or core never named it and sent no policy).
const SUPERSEDED: &str = "superseded";

/// What one pass did, for logs and tests.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReleasePass {
    pub released: usize,
    pub cancelled: usize,
    pub deferred: usize,
    pub expired: usize,
    /// Intents dropped unsent because their session may not be released.
    pub superseded: usize,
}

impl std::ops::AddAssign for ReleasePass {
    fn add_assign(&mut self, more: Self) {
        self.released += more.released;
        self.cancelled += more.cancelled;
        self.deferred += more.deferred;
        self.expired += more.expired;
        self.superseded += more.superseded;
    }
}

pub enum CleanupOutcome {
    AwaitingRunEnd {
        state: Option<LlmRunnerLineageRunState>,
        run_id: Option<String>,
        cancel_acknowledged: bool,
    },
    Cancelled,
    Superseded,
    Released(ReleaseState),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReleaseTarget {
    Workflow,
    FormerHead,
    PublishedSwitchSource,
    /// A session that a chat left when it switched harness, or the hidden copy
    /// that an archive or a move left. It runs nothing.
    LeftSession,
}

pub async fn release_completed_session(
    consumer: &LlmRunnerConsumer,
    root: &Path,
    session: &str,
) -> Result<CleanupOutcome, LlmRunnerConsumerError> {
    // The current setting can turn release off for an old intent, but cannot
    // turn it on for a session whose opening send promised retention.
    let head = match consumer.session_head(root, session).await {
        Ok(head) => head,
        Err(error) if session_read_gone(&error) => {
            return Ok(CleanupOutcome::Released(ReleaseState::absent()));
        }
        Err(error) => return Err(error),
    };
    if head["retention_policy"]["keep"] != "none" || !may_release(root, session) {
        return Ok(CleanupOutcome::Superseded);
    }
    // Check settings after discovery, cancellation, and the head read: any of
    // those calls can wait across a live settings update.
    consumer
        .release_session(root, session)
        .await
        .map(CleanupOutcome::Released)
}

/// Record release intents in one transaction for sessions whose workflow's
/// current settings allow release. The cleanup pass also checks eligibility.
pub fn record_placed_releases(
    store: &AlfonsoCoreStore,
    sessions: &[(String, String, WorkerPlacement)],
    reason: &str,
    now_ms: i64,
) -> Result<(), CoreStoreError> {
    let releasable: Vec<_> = sessions
        .iter()
        .filter(|(root, session, _)| may_release(root.as_ref(), session))
        .cloned()
        .collect();
    store.record_placed_runner_session_releases(&releasable, reason, now_ms)
}

pub fn retry_delay_ms(first_retry_ms: i64, attempts: i64) -> i64 {
    let shift = attempts.clamp(0, 30) as u32;
    first_retry_ms
        .saturating_mul(1_i64 << shift)
        .min(MAX_RETRY_MS)
}

/// Release every due intent through `release`. `declared` says whether the
/// connected runner declares `session_retention` (`None`: unknown right now).
/// Only a runner that declares the group serves `session.release`, so the
/// intents back off while the answer is anything but `Some(true)`.
/// Intents for sessions that may not be released are dropped unsent either way.
#[cfg(test)]
pub async fn run_release_pass<F, Fut>(
    store: &AlfonsoCoreStore,
    declared: Option<bool>,
    now_ms: i64,
    mut release: F,
) -> ReleasePass
where
    F: FnMut(PathBuf, String) -> Fut,
    Fut: Future<Output = Result<ReleaseState, LlmRunnerConsumerError>>,
{
    // Exercise release delivery with immediate cleanup enabled for sidekicks and gathers.
    let may_release = |_: &Path, session: &str| {
        use crate::llm_runner_consumer::session_retention::RetainedSessionKind;
        matches!(
            RetainedSessionKind::of_session(session),
            Some(RetainedSessionKind::Sidekick | RetainedSessionKind::Gather)
        )
    };
    run_placed_release_pass(
        store,
        now_ms,
        may_release,
        |_, root, session, _, _, _, _| {
            let call = (declared == Some(true)).then(|| release(root, session));
            async move {
                match call {
                    Some(call) => Some(call.await.map(CleanupOutcome::Released)),
                    None => None,
                }
            }
        },
    )
    .await
}

/// Drive cancellation and release on each session's recorded runner. The intent
/// backs off when the route or required capability is unavailable.
pub async fn run_placed_release_pass<F, Fut>(
    store: &AlfonsoCoreStore,
    now_ms: i64,
    may_release: impl Fn(&Path, &str) -> bool,
    mut cleanup: F,
) -> ReleasePass
where
    F: FnMut(
        WorkerPlacement,
        PathBuf,
        String,
        Option<String>,
        bool,
        ReleaseTarget,
        Option<String>,
    ) -> Fut,
    Fut: Future<Output = Option<Result<CleanupOutcome, LlmRunnerConsumerError>>>,
{
    let mut pass = ReleasePass::default();
    let due = match store.due_runner_session_releases(now_ms, PASS_LIMIT) {
        Ok(due) => due,
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: runner session release: could not read due releases: {error}"
            );
            return pass;
        }
    };
    for intent in due {
        let may_live_again = matches!(
            intent.reason.as_str(),
            reason::AGENT_TERMINAL | reason::UNUSED_DESTINATION
        );
        // Calls for earlier rows can take long enough for a chat that had moved
        // away to come back with this session.
        if intent.history_agent_id.is_some()
            && !store
                .history_session_release_waits(&intent.project_root, &intent.session_id)
                .unwrap_or(false)
        {
            continue;
        }
        let target = match intent.reason.as_str() {
            reason::SWITCH_SOURCE => ReleaseTarget::PublishedSwitchSource,
            reason::AGENT_TERMINAL | reason::PROBE_REPLACED | reason::UNUSED_DESTINATION => {
                ReleaseTarget::FormerHead
            }
            reason::LEFT_SESSION | reason::HIDDEN_COPY => ReleaseTarget::LeftSession,
            _ => ReleaseTarget::Workflow,
        };
        let release = target != ReleaseTarget::Workflow
            || intent.reason == reason::FONSO_RESTORED_AWAY
            || (intent.reason != reason::TASK_ENDED
                && may_release(intent.project_root.as_ref(), &intent.session_id));
        let settle = |outcome: &str, error: Option<&str>| {
            store.settle_runner_session_cleanup(
                &intent.project_root,
                &intent.session_id,
                &intent.run_id,
                outcome,
                error,
                now_ms,
            )
        };
        // A runner keeps a head's chat until it's told to release it, so no retention
        // policy makes up for a release that core stops asking for.
        let never_expires = matches!(
            target,
            ReleaseTarget::PublishedSwitchSource | ReleaseTarget::LeftSession
        ) || intent.reason == reason::AGENT_TERMINAL
            || intent.history_agent_id.is_some();
        if may_live_again
            || matches!(
                target,
                ReleaseTarget::PublishedSwitchSource | ReleaseTarget::LeftSession
            )
        {
            let harness = &intent.placement.harness;
            let session = &intent.session_id;
            let reused = if target != ReleaseTarget::PublishedSwitchSource {
                store.terminal_release_session_reused(harness, session)
            } else {
                store.switch_source_release_session_reused(harness, session)
            };
            match reused {
                Ok(false) => {}
                Ok(true) => {
                    if settle(SUPERSEDED, None).unwrap_or(false) {
                        pass.superseded += 1;
                    }
                    continue;
                }
                Err(_) => continue,
            }
        }
        // Retention may have changed since the intent was recorded. Drop the
        // release, but still cancel a run when the intent explicitly names one.
        if !release && intent.run_id.is_empty() {
            if settle(SUPERSEDED, None).unwrap_or(false) {
                pass.superseded += 1;
            }
            continue;
        }
        let run_id = if target != ReleaseTarget::Workflow {
            // A head session isn't governed by worker-owned run records.
            None
        } else if intent.run_id.is_empty() {
            // A release intent fixes the end of an ephemeral session, even if
            // a runner observation arrives after the intent was recorded.
            match store.owned_unended_run(&intent.session_id) {
                Ok(run) => run,
                Err(_) => continue,
            }
        } else {
            Some(intent.run_id.clone())
        };
        if !never_expires
            && run_id.is_none()
            && now_ms.saturating_sub(intent.requested_at_ms) >= GIVE_UP_AFTER_MS
        {
            if settle("expired", None).unwrap_or(false) {
                pass.expired += 1;
            }
            continue;
        }
        let runner = intent.placement.module.clone();
        let outcome = cleanup(
            intent.placement,
            PathBuf::from(&intent.project_root),
            intent.session_id.clone(),
            run_id,
            release,
            target,
            intent.acknowledged_cancel_run_id,
        )
        .await
        .unwrap_or_else(|| {
            Err(LlmRunnerConsumerError::Message(
                "the session's runner or required cleanup capability is unavailable".into(),
            ))
        });
        let (failure, first_retry_ms, acknowledged_run_id) = match outcome {
            Ok(CleanupOutcome::AwaitingRunEnd {
                state,
                run_id,
                cancel_acknowledged,
            }) => {
                let failure = format!(
                    "waiting for former head run to end: run_id={run_id:?}, state={state:?}"
                );
                (
                    failure,
                    FIRST_RUN_END_RETRY_MS,
                    run_id.filter(|_| cancel_acknowledged),
                )
            }
            Ok(CleanupOutcome::Cancelled) => {
                if settle("cancelled", None).unwrap_or(false) {
                    pass.cancelled += 1;
                }
                continue;
            }
            Ok(CleanupOutcome::Superseded) => {
                if settle(SUPERSEDED, None).unwrap_or(false) {
                    pass.superseded += 1;
                }
                continue;
            }
            Ok(CleanupOutcome::Released(
                state @ (ReleaseState::Pending | ReleaseState::Deleted | ReleaseState::Absent),
            )) => {
                let state: String = state.into();
                if settle(&state, None).unwrap_or(false) {
                    pass.released += 1;
                }
                continue;
            }
            // Releasing an imported copy is finished when Thalamus dropped the
            // copy and its claim on the source; its `released` is not a
            // session_retention state, so it arrives as `Unknown`.
            Ok(CleanupOutcome::Released(ReleaseState::Unknown(text))) if text == "released" => {
                if settle("released", None).unwrap_or(false) {
                    pass.released += 1;
                }
                continue;
            }
            // A chat that moved here brought the record of sessions that only ran
            // on its earlier computer. A runner that never knew one is done with it.
            Err(error) if target == ReleaseTarget::LeftSession && session_read_gone(&error) => {
                let absent: String = ReleaseState::Absent.into();
                if settle(&absent, None).unwrap_or(false) {
                    pass.released += 1;
                }
                continue;
            }
            Err(LlmRunnerConsumerError::Module { code, .. })
                if code == SEALED_PART_IN_USE && intent.history_agent_id.is_some() =>
            {
                (code, FIRST_WAIT_RETRY_MS, None)
            }
            Err(LlmRunnerConsumerError::Module {
                code,
                message,
                detail,
                ..
            }) if (code == "scope_owner_mismatch"
                && !matches!(
                    target,
                    ReleaseTarget::PublishedSwitchSource | ReleaseTarget::LeftSession
                ))
                || conditional_release_refusal(&code) =>
            {
                let error = serde_json::json!({"code":code,"message":message,"detail":detail});
                match settle(&code, Some(&error.to_string())) {
                    Ok(true) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: session.release refused for session {} on runner {runner} in project {}: {error}",
                        intent.session_id, intent.project_root,
                    ),
                    Ok(false) => {},
                    Err(write_error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: could not settle refused release for session {} on runner {runner} in project {}: {write_error}",
                        intent.session_id, intent.project_root,
                    ),
                }
                continue;
            }
            Ok(CleanupOutcome::Released(other)) => (
                format!("unrecognised release state {:?}", String::from(other)),
                FIRST_RETRY_MS,
                None,
            ),
            Err(error) => (error.to_string(), FIRST_RETRY_MS, None),
        };
        let next = now_ms.saturating_add(retry_delay_ms(first_retry_ms, intent.attempts));
        if intent.attempts == 0 && failure != SEALED_PART_IN_USE {
            if first_retry_ms == FIRST_RUN_END_RETRY_MS {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] runner session release for {} deferred: {failure}",
                    intent.session_id
                );
            } else {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: runner session release for {} failed; retrying with backoff: {failure}",
                    intent.session_id
                );
            }
        }
        if store
            .defer_runner_session_cleanup_with_cancel(
                &intent.project_root,
                &intent.session_id,
                &intent.run_id,
                &failure,
                next,
                acknowledged_run_id.as_deref(),
            )
            .unwrap_or(false)
        {
            pass.deferred += 1;
        }
    }
    pass
}

/// A cancel acknowledgement is not proof the run ended. Let the next durable
/// pass check the session again; it can also see any queued run that started
/// in the meantime.
pub async fn release_former_head(
    consumer: &LlmRunnerConsumer,
    session: &str,
    acknowledged_cancel_run_id: Option<&str>,
) -> Result<CleanupOutcome, LlmRunnerConsumerError> {
    use LlmRunnerLineageRunState::{Active, Idle, Paused};
    match consumer
        .call_replaced_head::<RunStatusEnvelope>(session, OP_RUN_STATUS, json!({}))
        .await
    {
        Ok(status) => match status.state {
            Some(Idle) => {}
            state if run_state_has_ended(state) => {}
            state => {
                let mut cancel_acknowledged = false;
                if matches!(state, Some(Active | Paused)) {
                    if let Some(run_id) = status
                        .run_id
                        .as_deref()
                        .filter(|id| Some(*id) != acknowledged_cancel_run_id)
                    {
                        let reply = consumer
                            .call_replaced_head::<Value>(
                                session,
                                OP_RUN_CANCEL,
                                json!({"run_id":run_id}),
                            )
                            .await?;
                        cancel_acknowledged = parse_cancel_reply(&reply)? == CancelReply::Ack;
                    }
                }
                return Ok(CleanupOutcome::AwaitingRunEnd {
                    state,
                    run_id: status.run_id,
                    cancel_acknowledged,
                });
            }
        },
        Err(error) if session_read_gone(&error) => {}
        Err(error) => return Err(error),
    }
    release_head_session(consumer, session).await
}

pub async fn release_head_session(
    consumer: &LlmRunnerConsumer,
    session: &str,
) -> Result<CleanupOutcome, LlmRunnerConsumerError> {
    consumer
        .call_replaced_head::<ReleaseReply>(session, OP_SESSION_RELEASE, json!({}))
        .await
        .map(|reply| CleanupOutcome::Released(reply.state))
}

pub enum OwnedRunCancel {
    Settled,
    SessionAbsent,
}

/// Durable cleanup targets a known run ID. A missing or expired session
/// also settles the run and should not be released by name again.
pub async fn cancel_owned_run(
    store: &AlfonsoCoreStore,
    consumer: &LlmRunnerConsumer,
    root: &std::path::Path,
    session: &str,
    run: &str,
) -> Result<OwnedRunCancel, LlmRunnerConsumerError> {
    let store_error = |error: CoreStoreError| LlmRunnerConsumerError::Message(error.to_string());
    if store.owned_run_ended(session, run).map_err(store_error)? {
        return Ok(OwnedRunCancel::Settled);
    }
    let outcome = send_owned_run_cancel(consumer, root, session, run).await?;
    store
        .mark_owned_run_cancelled(session, run, crate::relay_custody::now_ms())
        .map_err(store_error)?;
    Ok(outcome)
}

async fn send_owned_run_cancel(
    consumer: &LlmRunnerConsumer,
    root: &std::path::Path,
    session: &str,
    run: &str,
) -> Result<OwnedRunCancel, LlmRunnerConsumerError> {
    use subc_client_rs::CallError;
    match consumer
        .raw_call(
            root,
            session,
            OP_RUN_CANCEL,
            serde_json::json!({"run_id":run}),
        )
        .await
    {
        Ok(bytes) => match parse_cancel_reply(&parse_envelope(OP_RUN_CANCEL, &bytes)?)? {
            CancelReply::Ack => Ok(OwnedRunCancel::Settled),
            CancelReply::NotActive => confirm_owned_run_ended(consumer, root, session, run)
                .await
                .map(|()| OwnedRunCancel::Settled),
        },
        Err(CallError::Module(body))
            if matches!(body.code.as_str(), "unknown_session" | "expired") =>
        {
            Ok(OwnedRunCancel::SessionAbsent)
        }
        Err(CallError::Module(body)) => Err(LlmRunnerConsumerError::Module {
            method: OP_RUN_CANCEL.into(),
            code: body.code,
            message: body.message,
            detail: body.detail,
        }),
        Err(error) => Err(LlmRunnerConsumerError::Message(error.to_string())),
    }
}

async fn confirm_owned_run_ended(
    consumer: &LlmRunnerConsumer,
    root: &std::path::Path,
    session: &str,
    run: &str,
) -> Result<(), LlmRunnerConsumerError> {
    match consumer
        .confirm_cancel_target_ended(root, session, run)
        .await
    {
        Ok(
            LlmRunnerCancelOutcome::AlreadyEnded { .. }
            | LlmRunnerCancelOutcome::Missed {
                state: Some(LlmRunnerLineageRunState::Unknown),
            },
        ) => Ok(()),
        Ok(other) => Err(LlmRunnerConsumerError::Message(format!("{other:?}"))),
        Err(error) => Err(error),
    }
}

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
#[path = "runner_session_release_tests.rs"]
pub mod tests;
