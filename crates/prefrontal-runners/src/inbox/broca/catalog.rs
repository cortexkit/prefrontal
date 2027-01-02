//! Worker deliveries while the runner's model catalog is withdrawn.
//!
//! A refusal with that code left the message undelivered, so its items go back
//! to the inbox and wait for the worker's hold instead of the usual retry.
//! Only two answers prove it: the error of the send itself, or a matching
//! `not_delivered` status. Everything here is off until a trust reader is
//! supplied. A hold recorded earlier then stays held and sends nothing.

use prefrontal_core_store::inbox::worker_catalog::{
    WorkerCatalogChange, WorkerCatalogDisposition, WorkerCatalogHold, WorkerCatalogProof,
    WorkerCatalogRefusal, WorkerCatalogState,
};

use super::*;
use crate::inbox::runner_head::{catalog_snapshot, head_catalog_record};
use crate::llm_runner_consumer::catalog_policy::{
    CatalogBlock, CatalogHold, CatalogHoldState, CatalogPolicy, CatalogSend, CatalogSurface,
};
use crate::llm_runner_consumer::{is_permanent_send_refusal, LlmRunnerDeliveredAs};

const CODE: &str = cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN;

/// Core's own reasons for not calling the runner. They look like a reply, but
/// say nothing about an earlier call under the same send ID.
const NOT_CALLED: [&str; 2] = ["owner_paused", "worker_no_longer_idle"];

/// Whether core answered this send itself, without calling the runner.
pub fn runner_not_called(reply: &LlmRunnerSendReply) -> bool {
    matches!(&reply.response, LlmRunnerSendResponse::NotDelivered { reason }
        if NOT_CALLED.contains(&reason.as_str()))
}

/// The send a recorded attempt went out as, with what the runner confirmed.
pub fn worker_catalog_send(
    store: &AlfonsoCoreStore,
    attempt: &InboxAttempt,
) -> Result<CatalogSend, prefrontal_core_store::CoreStoreError> {
    Ok(CatalogSend {
        session_id: address_value_session(&attempt.address).unwrap_or_default(),
        send_id: attempt.send_id.clone(),
        submission_id: store.inbox_worker_submission(&attempt.attempt_id)?,
        run_id: attempt.runner_run_id.clone(),
    })
}

#[derive(Default)]
pub(super) struct CatalogState {
    /// Attempts this process already sent or repeated, with the revision of
    /// their hold at that repeat. Each gets one repeat per process that the
    /// runner answers, and one more after each release of its hold.
    repeats: HashMap<String, Option<i64>>,
    /// Attempts whose repeat got no answer. They are repeated at every check
    /// until the silence limit, which counts from their first repeat.
    lost: std::collections::HashSet<String>,
    /// Attempts this process called the runner for. A local failure after the
    /// call must read the send's status, not send again.
    called: std::collections::HashSet<String>,
    /// Attempts whose call the runner itself refused in this process. If it has
    /// no record of the send either, the message was not delivered.
    refused: std::collections::HashSet<String>,
}

impl BrocaWorkerAdapter {
    /// Hold worker deliveries through a catalog withdrawal. Call once, at
    /// composition: a second policy is ignored.
    pub fn set_catalog_policy(&self, policy: Arc<CatalogPolicy>) {
        let _ = self.catalog.set(policy);
    }

    pub fn catalog_enabled(&self) -> bool {
        self.catalog.get().is_some()
    }

    fn catalog_state(&self) -> std::sync::MutexGuard<'_, CatalogState> {
        self.catalog_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Forget the attempts this adapter no longer sends or follows.
    pub(super) fn catalog_forget_settled(&self) {
        if !self.catalog_enabled() {
            return;
        }
        let live = {
            let state = self.state();
            let outbox = state.outbox.iter().cloned();
            outbox
                .chain(state.followed.keys().cloned())
                .collect::<std::collections::HashSet<_>>()
        };
        let mut state = self.catalog_state();
        state.repeats.retain(|id, _| live.contains(id));
        state.lost.retain(|id| live.contains(id));
        state.called.retain(|id| live.contains(id));
        state.refused.retain(|id| live.contains(id));
    }

    /// Without a trust reader, a send that belongs to a hold is left alone.
    pub(super) fn catalog_dormant(&self, attempt_id: &str) -> Result<bool, InboxError> {
        Ok(!self.catalog_enabled() && self.store.inbox_worker_catalog_owns_send(attempt_id)?)
    }

    /// Whether to call the runner for this attempt now. If not, its items go
    /// back to the inbox, or a call already made is followed by its send ID.
    pub(super) fn catalog_may_send(
        &self,
        attempt: &InboxAttempt,
        now_ms: i64,
    ) -> Result<bool, InboxError> {
        let id = &attempt.attempt_id;
        let Some(policy) = self.catalog.get() else {
            return Ok(!self.catalog_dormant(id)?);
        };
        if self.catalog_state().called.contains(id) {
            self.follow_now(id);
            return Ok(false);
        }
        let bound = self.store.inbox_worker_catalog_bound_hold(id)?;
        let allowed = self.store.inbox_worker_catalog_can_dispatch(id, now_ms)?
            && bound.is_none_or(|row| {
                catalog_snapshot(&row.policy)
                    .is_some_and(|hold| policy.can_dispatch(&hold, CatalogSurface::Worker))
            });
        if !allowed {
            self.store.inbox_worker_catalog_defer_unsent(id, now_ms)?;
            return Ok(false);
        }
        self.catalog_state().called.insert(id.clone());
        Ok(true)
    }

    pub(super) fn follow_now(&self, id: &str) {
        self.state().followed.insert(
            id.to_owned(),
            Followed {
                due_now: true,
                ..Followed::default()
            },
        );
    }

    /// The error of a send call. False leaves it to the ordinary handling.
    pub(super) fn catalog_send_error(
        &self,
        attempt: &InboxAttempt,
        error: &LlmRunnerConsumerError,
        repeat: bool,
    ) -> Result<bool, InboxError> {
        let Some(policy) = self.catalog.get() else {
            return Ok(false);
        };
        let Some(attempt) = self.store.inbox_attempt(&attempt.attempt_id)? else {
            return Ok(true);
        };
        let sent = worker_catalog_send(&self.store, &attempt)?;
        let answered =
            matches!(error, LlmRunnerConsumerError::Module { .. }) && !error.is_daemon_refusal();
        let (
            Some(block),
            LlmRunnerConsumerError::Module {
                code,
                message,
                detail,
                ..
            },
        ) = (policy.direct_send_refusal(&sent, error), error)
        else {
            if answered && !repeat {
                let id = attempt.attempt_id.clone();
                self.catalog_state().refused.insert(id);
            }
            return Ok(false);
        };
        let proof = WorkerCatalogProof::Direct {
            error: json!({"code":code, "message":message, "detail":detail}),
        };
        self.record_refusal(policy, &attempt, block, proof, repeat)?;
        Ok(true)
    }

    fn record_refusal(
        &self,
        policy: &CatalogPolicy,
        attempt: &InboxAttempt,
        block: CatalogBlock,
        proof: WorkerCatalogProof,
        repeat: bool,
    ) -> Result<(), InboxError> {
        let now = policy.now_ms();
        let id = &attempt.attempt_id;
        let send = block.send().clone();
        let expected = self.store.inbox_worker_catalog_bound_hold(id)?;
        let new_id = || format!("{id}:catalog-input");
        let waiting = match &expected {
            // The original call was refused after its repeat. The check that
            // refusal scheduled still stands.
            Some(row)
                if row.policy.state == WorkerCatalogState::Waiting
                    && matches!(proof, WorkerCatalogProof::Queued { .. }) =>
            {
                row.policy.clone()
            }
            Some(row) => {
                let Some(mut hold) = catalog_snapshot(&row.policy) else {
                    return Ok(());
                };
                if !hold.bind_release_send(send.clone()) || !hold.reblock(block, new_id(), now) {
                    return Ok(());
                }
                head_catalog_record(&hold)
            }
            None => head_catalog_record(&CatalogHold::new(new_id(), block, now)),
        };
        let refusal = WorkerCatalogRefusal {
            send_id: send.send_id,
            proof,
        };
        let change = self.store.inbox_worker_catalog_refused(
            id,
            &refusal,
            expected.as_ref(),
            &waiting,
            repeat,
            now,
        )?;
        if change == WorkerCatalogChange::Applied && !repeat {
            self.clear_owned_send(attempt)?;
            self.state().followed.remove(id);
        } else {
            self.state().followed.entry(id.clone()).or_default();
        }
        Ok(())
    }

    /// A reply to the send or to a read of its status. False leaves it to the
    /// ordinary handling; true means it was settled here, or that it does not
    /// match the send and so changes nothing.
    pub(super) fn catalog_reply(
        &self,
        attempt: &InboxAttempt,
        reply: &LlmRunnerSendReply,
        now_ms: i64,
    ) -> Result<bool, InboxError> {
        let Some(policy) = self.catalog.get() else {
            return Ok(false);
        };
        let id = &attempt.attempt_id;
        if runner_not_called(reply) {
            // The ordinary handling delays the items; the release stays unused.
            self.store.inbox_worker_catalog_unbind(id, now_ms)?;
            return Ok(false);
        }
        let Some(attempt) = self.store.inbox_attempt(id)? else {
            return Ok(true);
        };
        let sent = worker_catalog_send(&self.store, &attempt)?;
        let turn_run = (reply.delivered == Some(LlmRunnerDeliveredAs::Turn))
            .then_some(reply.correlation.delivered_ref.as_deref())
            .flatten()
            .filter(|run| !run.is_empty());
        let mismatched = || {
            self.state().followed.entry(id.clone()).or_default();
            Ok(true)
        };
        if !policy.status_matches(&sent, &sent, reply) {
            return mismatched();
        }
        match &reply.response {
            LlmRunnerSendResponse::NotDelivered { reason }
                if reason == CODE && policy.takes_holds() =>
            {
                // Core also infers this reason from a failed run. That never
                // proves the message was not delivered.
                let Some(block) = policy.queued_refusal(&sent, &sent, reply) else {
                    return mismatched();
                };
                let proof = WorkerCatalogProof::Queued {
                    receipt: serde_json::to_value(block.proof())
                        .map_err(|error| InboxError(error.to_string()))?,
                    submission_id: reply.correlation.submission_id.clone(),
                    run_id: reply.unreceipted_run_id.clone(),
                };
                self.record_refusal(policy, &attempt, block, proof, false)?;
                return Ok(true);
            }
            LlmRunnerSendResponse::NotDelivered { .. } => return Ok(false),
            LlmRunnerSendResponse::Unknown => {}
            _ => {
                // Without a turn receipt, the named run may only be the one
                // this message was meant to join.
                if !self.store.inbox_worker_catalog_record_admission(
                    id,
                    &sent.send_id,
                    reply.correlation.submission_id.as_deref(),
                    turn_run,
                    now_ms,
                )? {
                    return mismatched();
                }
            }
        }
        let Some(row) = self.store.inbox_worker_catalog_bound_hold(id)? else {
            return Ok(false);
        };
        let disposition = match (&reply.response, reply.delivered) {
            (LlmRunnerSendResponse::Unknown, None) => WorkerCatalogDisposition::Unknown,
            (_, Some(LlmRunnerDeliveredAs::Turn)) => match turn_run {
                Some(run) => {
                    let Some(mut hold) = catalog_snapshot(&row.policy) else {
                        return mismatched();
                    };
                    let advanced = if hold.state() == CatalogHoldState::Waiting {
                        hold.record_delayed_original_turn(&sent, reply)
                    } else {
                        hold.bind_release_send(sent.clone())
                            && hold.record_delivered_turn(&sent, reply)
                    };
                    if !advanced {
                        return mismatched();
                    }
                    WorkerCatalogDisposition::DeliveredTurn {
                        run_id: run.to_owned(),
                        episode: head_catalog_record(&hold),
                    }
                }
                // Older runners name no turn. The input landed, but there is
                // no run to continue the backoff on.
                None => WorkerCatalogDisposition::Delivered,
            },
            (_, Some(_)) | (LlmRunnerSendResponse::DeliveredStepWithoutRun, _) => {
                WorkerCatalogDisposition::Delivered
            }
            _ => return Ok(false),
        };
        self.dispose(&attempt, &row, &disposition, now_ms)?;
        Ok(true)
    }

    fn dispose(
        &self,
        attempt: &InboxAttempt,
        row: &WorkerCatalogHold,
        disposition: &WorkerCatalogDisposition,
        now_ms: i64,
    ) -> Result<(), InboxError> {
        let id = &attempt.attempt_id;
        if self
            .store
            .inbox_worker_catalog_dispose(row, &attempt.send_id, disposition, now_ms)?
            != WorkerCatalogChange::Applied
        {
            self.state().followed.entry(id.clone()).or_default();
            return Ok(());
        }
        if *disposition == WorkerCatalogDisposition::Unknown {
            return self.set_unconfirmed_follow(id, now_ms);
        }
        self.clear_owned_send(attempt)?;
        self.state().followed.remove(id);
        Ok(())
    }

    /// Another refusal ended a released send. Its own handling decides about
    /// the items; the catalog no longer holds them.
    pub(super) fn catalog_refused_otherwise(&self, attempt_id: &str) -> Result<(), InboxError> {
        if self.catalog_enabled() {
            if let Some(row) = self.store.inbox_worker_catalog_bound_hold(attempt_id)? {
                self.store
                    .inbox_worker_catalog_retire(&row, crate::clock::now_ms())?;
            }
        }
        Ok(())
    }

    /// Whether the silence limit is suspended: waiting for trust is not a
    /// stuck send. The limit runs again once the hold is released.
    pub(super) fn catalog_waits(&self, attempt_id: &str) -> Result<bool, InboxError> {
        Ok(self.catalog_enabled()
            && self
                .store
                .inbox_worker_catalog_bound_hold(attempt_id)?
                .is_some_and(|row| row.policy.state == WorkerCatalogState::Waiting))
    }

    /// Silence ended a released send. True when its hold was resolved with it.
    pub(super) fn catalog_silent(
        &self,
        attempt: &InboxAttempt,
        now_ms: i64,
    ) -> Result<bool, InboxError> {
        if !self.catalog_enabled() {
            return Ok(false);
        }
        let Some(row) = self
            .store
            .inbox_worker_catalog_bound_hold(&attempt.attempt_id)?
        else {
            return Ok(false);
        };
        self.dispose(attempt, &row, &WorkerCatalogDisposition::Unknown, now_ms)?;
        Ok(true)
    }

    pub(super) fn settle_final_unknown_send(
        &self,
        attempt: &InboxAttempt,
        now_ms: i64,
    ) -> Result<(), InboxError> {
        let id = &attempt.attempt_id;
        let held = match self.store.inbox_worker_catalog_bound_hold(id)? {
            Some(row) => {
                self.store.inbox_worker_catalog_dispose(
                    &row,
                    &attempt.send_id,
                    &WorkerCatalogDisposition::FinalUnknown,
                    now_ms,
                )? == WorkerCatalogChange::Applied
            }
            None => false,
        };
        if !held {
            self.store.inbox_final_unknown_send(id, now_ms)?;
        }
        self.clear_owned_send(attempt)?;
        self.state().followed.remove(id);
        Ok(())
    }

    /// The runner has no record of the send, which may still be on its way.
    /// Repeat the recorded request once under the same send ID while that is
    /// safe, and again when the runner refuses the repeat only for now.
    /// Otherwise the attempt keeps its unknown outcome.
    pub(super) async fn catalog_no_record(
        &self,
        attempt: &InboxAttempt,
        now_ms: i64,
    ) -> Result<(), InboxError> {
        let id = attempt.attempt_id.as_str();
        let Some(policy) = self.catalog.get() else {
            return Ok(());
        };
        if attempt.phase != AttemptPhase::Sending {
            return Ok(());
        }
        if self.catalog_state().refused.contains(id) {
            return self.apply(attempt, BrocaVerdict::Unsent(UnsentCause::Backoff), now_ms);
        }
        let bound = self.store.inbox_worker_catalog_bound_hold(id)?;
        if bound
            .as_ref()
            .is_some_and(|row| row.policy.state != WorkerCatalogState::Released)
        {
            return Ok(());
        }
        // Repeating is over for a released hold that cannot use its release;
        // without one, the silence limit ends the attempt.
        let give_up = |bound: Option<&WorkerCatalogHold>| match bound {
            Some(row) => self.dispose(attempt, row, &WorkerCatalogDisposition::Unknown, now_ms),
            None => Ok(()),
        };
        let (Some(task_id), Some(request)) =
            (Self::task_id(attempt), Self::stored_request(attempt))
        else {
            return give_up(bound.as_ref());
        };
        if !self.store.inbox_worker_catalog_repeatable(id, now_ms)? {
            return give_up(bound.as_ref());
        }
        if !self.store.inbox_worker_catalog_can_dispatch(id, now_ms)? {
            return Ok(());
        }
        if let Some(row) = &bound {
            if !catalog_snapshot(&row.policy)
                .is_some_and(|hold| policy.can_dispatch(&hold, CatalogSurface::Worker))
            {
                return Ok(());
            }
        }
        let revision = bound.as_ref().map(|row| row.policy.revision);
        let previous = self.catalog_state().repeats.insert(id.to_owned(), revision);
        if previous == Some(revision) {
            return give_up(bound.as_ref());
        }
        // The next check may then repeat again.
        let keep_repeat = || {
            let mut state = self.catalog_state();
            match previous {
                Some(previous) => state.repeats.insert(id.to_owned(), previous),
                None => state.repeats.remove(id),
            };
        };
        if !self.catalog_state().lost.contains(id) {
            self.store.inbox_report_progress(id, now_ms)?;
        }
        // The runner had no record of the message, and it takes one send ID only
        // once. So repeating again after a lost call can't deliver it twice.
        let repeat_lost_call = || {
            keep_repeat();
            self.catalog_state().lost.insert(id.to_owned());
        };
        let reply =
            tokio::time::timeout(SESSION_SEND_TIMEOUT, self.wire.repeat(task_id, request)).await;
        let reply = match reply {
            // Nothing was called.
            Ok(Ok(None)) => {
                keep_repeat();
                return Ok(());
            }
            Ok(Ok(Some(reply))) => Ok(reply),
            Ok(Err(error)) => Err(error),
            Err(_) => {
                repeat_lost_call();
                return Ok(());
            }
        };
        match reply {
            Err(error) if error.is_final_send_unknown() => {
                self.apply(attempt, send_error_verdict(&error), now_ms)?;
            }
            Err(LlmRunnerConsumerError::Message(_) | LlmRunnerConsumerError::Unavailable(_)) => {
                repeat_lost_call();
            }
            Err(error) => {
                // Any other refusal is about the repeat, not the first call. The
                // withdrawal gets here only when no hold can be taken for it.
                let for_now = matches!(&error, LlmRunnerConsumerError::Module { code, .. }
                    if code == CODE || !is_permanent_send_refusal(&error));
                if !self.catalog_send_error(attempt, &error, true)? && for_now {
                    keep_repeat();
                }
            }
            Ok(reply) => {
                if !self.catalog_reply(attempt, &reply, now_ms)? {
                    self.apply(attempt, reply_verdict(&reply), now_ms)?;
                }
            }
        }
        Ok(())
    }

    /// Check trust for the holds that are due. A release only takes effect once
    /// its transaction commits; the woken pass then claims or repeats.
    pub(super) async fn reconcile_catalog_holds(&self, now_ms: i64) -> Result<(), InboxError> {
        let Some(policy) = self.catalog.get() else {
            return Ok(());
        };
        let candidates = self
            .store
            .inbox_worker_catalog_holds()?
            .into_iter()
            .filter(|row| row.policy.state == WorkerCatalogState::Waiting)
            .filter_map(|row| catalog_snapshot(&row.policy).map(|hold| (row, hold)))
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Ok(());
        }
        let hint = *policy.subscribe_hints().borrow();
        let holds = candidates.iter().map(|(_, hold)| hold).collect::<Vec<_>>();
        let Some(check) = policy.check_batch(&holds, hint).await else {
            return Ok(());
        };
        let mut released = false;
        for (row, mut hold) in candidates {
            if !policy.apply_check(&mut hold, &check, CatalogSurface::Worker) {
                continue;
            }
            let applied = self.store.inbox_worker_catalog_apply_check(
                &row,
                &head_catalog_record(&hold),
                policy.now_ms(),
            )? == WorkerCatalogChange::Applied;
            if applied && hold.state() == CatalogHoldState::Released {
                released = true;
                if let Some(id) = &row.claimed_attempt_id {
                    self.store.inbox_report_progress(id, now_ms)?;
                    self.follow_now(id);
                }
            }
        }
        if released {
            self.store.wake_inbox_pass();
        }
        Ok(())
    }

    pub(super) fn next_catalog_check(&self, now_ms: i64) -> Result<Option<i64>, InboxError> {
        if !self.catalog_enabled() {
            return Ok(None);
        }
        Ok(self
            .store
            .inbox_worker_catalog_holds()?
            .iter()
            .filter_map(|row| catalog_snapshot(&row.policy))
            .filter_map(|hold| hold.next_check_at_ms())
            .filter(|due| *due > now_ms)
            .min())
    }
}
