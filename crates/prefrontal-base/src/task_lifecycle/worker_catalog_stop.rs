//! A worker run that ended because the runner's model catalog was withdrawn.
//!
//! Several parts of core see such an end, in any order. The receipt of the send that
//! started the run decides who acts. If that send was not delivered, whoever holds it
//! sends it again and the run is not the worker's failure. If it started the turn, only a
//! new continuation prompt follows, once the catalog is trusted again. Until the receipt
//! can be read, nobody sends anything.

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::inbox::worker_catalog::WorkerCatalogAttempt;
use prefrontal_core_store::CoreStoreError;
use serde_json::Value;

use super::broca_provider_retry::BrocaProviderError;
use super::parse_llm_runner_run_state;
use super::work_ports::WorkPorts;
use super::work_service::WorkService;
use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::inbox::broca::worker_catalog_send;
use crate::inbox::runner_head::catalog_snapshot;
use crate::llm_runner_consumer::catalog_policy::{
    CatalogBlock, CatalogHold, CatalogHoldState, CatalogPolicy, CatalogSend,
};
use crate::llm_runner_consumer::worker_catalog::{
    edit_records, held_inputs, read_turn, run_before_refused, HeldSend, UnverifiedStop,
    CATALOG_REREAD_MS,
};
use crate::llm_runner_consumer::{
    task_project_root, LlmRunnerDeliveredAs, LlmRunnerLineageRunState, LlmRunnerRunCause,
    LlmRunnerRunState, LlmRunnerSendFollow, LlmRunnerSendReply, LlmRunnerSendResponse,
    LlmRunnerStatusSnapshot,
};
use crate::structured_output::RunReport;

/// Which send started a run, by the receipts core can read.
pub(super) enum RunOrigin {
    /// This caller's send, delivered as this turn.
    Turn(CatalogSend, LlmRunnerSendReply),
    /// A send the runner refused, so the run executed nothing. Its holder sends it again.
    Refused,
    /// A receipt that may name the run cannot be read yet.
    Unresolved,
    /// The runner cannot say whether the send was delivered.
    Unknown,
    /// No recorded send of this caller started it.
    NotOurs,
}

impl WorkService {
    pub fn set_catalog_policy(&self, policy: std::sync::Arc<CatalogPolicy>) {
        let _ = self.catalog_policy.set(policy);
    }

    /// Returns true when the run's own error handling must not see this stop.
    pub(super) async fn settle_catalog_stop(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session: &str,
        snapshot: &LlmRunnerStatusSnapshot,
    ) -> bool {
        let error = snapshot.error.as_ref().unwrap_or(&Value::Null);
        if snapshot.state != Some(LlmRunnerLineageRunState::Error)
            || error["provider_code"].as_str()
                != Some(cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN)
        {
            return false;
        }
        let state = parse_llm_runner_run_state(task);
        let Some(run) = snapshot.run_id.as_deref().or(state.status_run_id()) else {
            return false;
        };
        let id = &task.background_task_id;
        if self.catalog_stop_is_settled(task, run) {
            return true;
        }
        let policy = self.catalog_policy.get();
        if policy.is_some_and(|policy| !policy.takes_holds()) {
            // A stop noted before the trust record went missing would keep the
            // worker's other prompts waiting.
            self.forget_unverified_stop(id, run);
        }
        let Some(policy) = policy.filter(|policy| policy.takes_holds()) else {
            return match self.dormant_inbox_stop(id, &state, session, run) {
                Ok(inbox) => inbox,
                Err(error) => {
                    tracing::warn!(task_id = %id, run, %error,
                        "the message that started a stopped worker run could not be checked; the next status read retries");
                    true
                }
            };
        };
        if snapshot
            .awaits
            .as_ref()
            .is_some_and(|awaits| awaits.party != "caller")
        {
            // Someone else has to act on this stop, so it is not a catalog wait.
            return false;
        }
        let detail = BrocaProviderError::from_wire(error).message(task, run);
        let stopped = match self.run_origin(policy, task, session, &state, run).await {
            Ok(RunOrigin::Turn(sent, reply)) => {
                return self
                    .hold_stopped_turn(policy, task, session, &state, run, sent, reply)
                    .await;
            }
            Ok(RunOrigin::Refused) => {
                heap_future(|| self.skip_refused_run(policy, task, session, &state, run)).await;
                return true;
            }
            Ok(RunOrigin::Unresolved) => {
                self.note_unverified_stop(policy, id, run);
                return true;
            }
            // Continuing could repeat a message the worker already acted on.
            Ok(RunOrigin::Unknown) => detail,
            Ok(RunOrigin::NotOurs) => {
                if !held_inputs(task).is_empty() {
                    // The worker still has prompts to take. This turn was not theirs.
                    self.settle_catalog_run(id, run);
                    return true;
                }
                format!("{detail}; cannot retry safely: the admitting turn is not recorded")
            }
            Err(error) => {
                tracing::warn!(task_id = %id, run, %error,
                    "the message that started a stopped worker run could not be checked; the next status read retries");
                return true;
            }
        };
        self.terminalize_session_failure(
            ports,
            session,
            TaskTransitionEvent::SessionError,
            "session_error",
            Some(stopped),
            super::run_failure::RunFailure::from_error(task, Some(error)),
        )
        .await;
        true
    }

    /// Whether this stop already has its hold, its one continuation, or a refused send.
    fn catalog_stop_is_settled(&self, task: &ManagerTaskRecord, run: &str) -> bool {
        let Ok(Some(task)) = self.ctx.store.get_task(&task.background_task_id) else {
            return false;
        };
        let refused = |held: &HeldSend| held.refused_runs.iter().any(|refused| refused == run);
        read_turn(&task).is_some_and(|turn| {
            turn.stopped_run() == Some(run)
                || turn.settled.iter().any(|settled| settled == run)
                || turn.refused_runs.iter().any(|refused| refused == run)
                || turn.held.as_ref().is_some_and(refused)
        }) || held_inputs(&task)
            .iter()
            .filter_map(|send| send.catalog.as_ref())
            .any(refused)
    }

    /// Without a trust reader or record, only a message the inbox already holds for the
    /// catalog stays out of the ordinary recovery.
    fn dormant_inbox_stop(
        &self,
        task_id: &str,
        state: &LlmRunnerRunState,
        session: &str,
        run: &str,
    ) -> Result<bool, CoreStoreError> {
        let store = &self.ctx.store;
        let candidates = match self.named_send(state, session, run) {
            Some(send) => store
                .inbox_worker_catalog_attempt(task_id, &send)?
                .into_iter()
                .collect(),
            None => store
                .inbox_worker_catalog_run_candidates(task_id, run)?
                .into_iter()
                .filter(|candidate| candidate.attempt.runner_run_id.as_deref() == Some(run))
                .collect::<Vec<_>>(),
        };
        Ok(candidates
            .iter()
            .any(|candidate| candidate.refused || candidate.held))
    }

    /// The send recorded for a run. The runner names it in the run's start event, and core
    /// records it with the admission. Either can arrive first or be lost.
    fn named_send(&self, state: &LlmRunnerRunState, session: &str, run: &str) -> Option<String> {
        state
            .send_for_run(&self.ctx.project_root, session, run)
            .map(|send| send.send_id.clone())
            .or_else(|| match state.run_cause(run) {
                Some(
                    LlmRunnerRunCause::Core { send_id }
                    | LlmRunnerRunCause::OtherSender { send_id },
                ) => Some(send_id.clone()),
                _ => None,
            })
    }

    pub(super) async fn run_origin(
        &self,
        policy: &CatalogPolicy,
        task: &ManagerTaskRecord,
        session: &str,
        state: &LlmRunnerRunState,
        run: &str,
    ) -> Result<RunOrigin, CoreStoreError> {
        let store = &self.ctx.store;
        let id = &task.background_task_id;
        let named = self.named_send(state, session, run);
        if let Some(send) = &named {
            let origin = match store.inbox_worker_catalog_attempt(id, send)? {
                Some(attempt) => {
                    self.inbox_send_origin(policy, task, session, &attempt, run)
                        .await?
                }
                None => {
                    self.prompt_origin(policy, task, session, state, send, run)
                        .await
                }
            };
            if let Some(origin) = origin {
                return Ok(origin);
            }
        }
        // The recorded pairing can be a guess made from a run event. Ask every send whose
        // outcome is still open before calling the run someone else's.
        let mut unresolved = false;
        for candidate in store.inbox_worker_catalog_run_candidates(id, run)? {
            if named.as_deref() == Some(candidate.attempt.send_id.as_str()) {
                continue;
            }
            let known = candidate.attempt.runner_run_id.as_deref() == Some(run);
            if candidate.refused && !known {
                continue;
            }
            match self
                .inbox_send_origin(policy, task, session, &candidate, run)
                .await?
            {
                Some(RunOrigin::Unresolved) => unresolved = true,
                Some(RunOrigin::Unknown) if !known => {}
                Some(origin) => return Ok(origin),
                None => {}
            }
        }
        let mut open: Vec<String> = state
            .queued_send_ids
            .iter()
            .chain(&state.unknown_send_ids)
            .cloned()
            .collect();
        let turn = read_turn(task);
        open.extend(
            held_inputs(task)
                .iter()
                .filter_map(|send| send.catalog.as_ref())
                .chain(turn.as_ref().and_then(|turn| turn.held.as_ref()))
                .filter(|held| held.hold.state() == CatalogHoldState::Released || held.unresolved)
                .filter_map(|held| {
                    held.hold
                        .active_send()
                        .or(held.unresolved.then(|| held.hold.block().send()))
                })
                .map(|send| send.send_id.clone()),
        );
        open.sort();
        open.dedup();
        for send in open {
            if named.as_ref() == Some(&send) {
                continue;
            }
            match self
                .prompt_origin(policy, task, session, state, &send, run)
                .await
            {
                Some(RunOrigin::Unresolved) => unresolved = true,
                Some(RunOrigin::Unknown) | None => {}
                Some(origin) => return Ok(origin),
            }
        }
        Ok(if unresolved {
            RunOrigin::Unresolved
        } else {
            RunOrigin::NotOurs
        })
    }

    pub(super) async fn read_recorded_send(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        send_id: &str,
    ) -> Option<LlmRunnerSendFollow> {
        let consumer = self.llm_runner_consumer_for_session(session).await.ok()?;
        self.llm_runner_effect_executor(consumer)
            .read_catalog_send(&task.background_task_id, session, send_id)
            .await
            .inspect_err(|error| {
                tracing::warn!(task_id = %task.background_task_id, send_id, %error,
                    "a worker send's receipt was not recorded");
            })
            .ok()
            .flatten()
    }

    /// What a prompt's receipt says about `run`. `None` means it did not start that run.
    async fn prompt_origin(
        &self,
        policy: &CatalogPolicy,
        task: &ManagerTaskRecord,
        session: &str,
        state: &LlmRunnerRunState,
        send_id: &str,
        run: &str,
    ) -> Option<RunOrigin> {
        state.send_by_id(send_id)?;
        let Some(LlmRunnerSendFollow::Reply(reply)) =
            self.read_recorded_send(task, session, send_id).await
        else {
            return Some(RunOrigin::Unresolved);
        };
        let sent = CatalogSend {
            session_id: session.to_owned(),
            send_id: send_id.to_owned(),
            submission_id: state.send_submissions.get(send_id).cloned(),
            run_id: None,
        };
        receipt_origin(policy, sent, reply, run)
    }

    /// Read an inbox message's receipt again rather than trust `landed`, which also covers
    /// a message that joined another turn.
    async fn inbox_send_origin(
        &self,
        policy: &CatalogPolicy,
        task: &ManagerTaskRecord,
        session: &str,
        candidate: &WorkerCatalogAttempt,
        run: &str,
    ) -> Result<Option<RunOrigin>, CoreStoreError> {
        if candidate.refused {
            return Ok(Some(RunOrigin::Refused));
        }
        let sent = worker_catalog_send(&self.ctx.store, &candidate.attempt)?;
        if sent.session_id != session {
            return Ok(None);
        }
        // Once the inbox gave the message up, no later receipt can settle it.
        let unreadable = if candidate.open {
            RunOrigin::Unresolved
        } else {
            RunOrigin::Unknown
        };
        let Ok(consumer) = self.llm_runner_consumer_for_session(session).await else {
            return Ok(Some(unreadable));
        };
        let root = task_project_root(&self.ctx.project_root, task);
        let Ok(Some(LlmRunnerSendFollow::Reply(reply))) = consumer
            .read_send_status_once(&root, session, None, &sent.send_id)
            .await
        else {
            return Ok(Some(unreadable));
        };
        Ok(match receipt_origin(policy, sent, reply, run) {
            Some(RunOrigin::Unresolved) => Some(unreadable),
            origin => origin,
        })
    }

    /// Hold this stopped turn until the catalog is trusted again. False leaves a stop that
    /// is not the caller's to continue to the ordinary handling.
    #[allow(clippy::too_many_arguments)]
    async fn hold_stopped_turn(
        &self,
        policy: &CatalogPolicy,
        task: &ManagerTaskRecord,
        session: &str,
        state: &LlmRunnerRunState,
        run: &str,
        sent: CatalogSend,
        reply: LlmRunnerSendReply,
    ) -> bool {
        let id = &task.background_task_id;
        let submitted = state
            .mason_submissions
            .get(run)
            .and_then(|submission| RunReport::from_status_member(Some(&submission.report)))
            .is_some_and(|report| report.submitted_reply().is_some());
        if submitted {
            // The work was handed in before its closing step failed.
            self.settle_catalog_run(id, run);
            return true;
        }
        // Only the full run says why it stopped and whether it completed a step.
        let root = task_project_root(&self.ctx.project_root, task);
        let facts = match self.llm_runner_consumer_for_session(session).await {
            Ok(consumer) => policy
                .read_full_run_status(&consumer, &root, session, None, run)
                .await
                .ok()
                .flatten(),
            Err(_) => None,
        };
        let Some(facts) = facts else {
            self.note_unverified_stop(policy, id, run);
            return true;
        };
        if facts.withdrawal_cause().is_none() {
            self.forget_unverified_stop(id, run);
            return false;
        }
        let Some(block) = policy.stopped_turn(&sent, &sent, &reply, &facts) else {
            self.note_unverified_stop(policy, id, run);
            return true;
        };
        let inbox = match self.ctx.store.inbox_worker_catalog_episode(id) {
            Ok(row) => row.and_then(|row| catalog_snapshot(&row.policy)),
            Err(error) => {
                tracing::warn!(task_id = %id, run, %error, "a worker's catalog episode is unreadable");
                return true;
            }
        };
        let now = policy.now_ms();
        let due = edit_records(&self.ctx.store, id, now_ms(), |task, records| {
            let state = parse_llm_runner_run_state(task);
            if task.task_state.as_deref() != Some("running")
                || task.session_id.as_deref() != Some(session)
                || state.status_run_id() != Some(run)
                || state.abort_initiated
                || records.turn.stopped_run().is_some()
                || records.turn.settled.iter().any(|settled| settled == run)
            {
                return None;
            }
            let episode = records.turn.held.take().map(|held| held.hold);
            let hold = next_hold(
                episode.into_iter().chain(inbox.clone()),
                id,
                run,
                &block,
                now,
            );
            let due = hold.next_check_at_ms().unwrap_or(now);
            records.turn.unverified = None;
            records.turn.kept = None;
            records.turn.held = Some(HeldSend::new(hold));
            Some(due)
        });
        match due {
            Ok(Some(due)) => {
                self.watch_worker_catalog(id, due);
                self.clear_pending_session_error(session);
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(task_id = %id, run, %error,
                    "a stopped worker turn was not held; the next status read retries");
            }
        }
        true
    }

    /// The runner opened `run` for a send it then refused, so it executed nothing. The turn
    /// before it may have stopped for the same reason without core having seen that.
    async fn skip_refused_run(
        &self,
        policy: &CatalogPolicy,
        task: &ManagerTaskRecord,
        session: &str,
        state: &LlmRunnerRunState,
        run: &str,
    ) {
        let id = &task.background_task_id;
        if let Some(before) = run_before_refused(task, state, run) {
            let held = read_turn(task).is_some_and(|turn| turn.stopped_run() == Some(&before));
            let stopped = held || {
                let root = task_project_root(&self.ctx.project_root, task);
                let facts = match self.llm_runner_consumer_for_session(session).await {
                    Ok(consumer) => policy
                        .read_full_run_status(&consumer, &root, session, None, &before)
                        .await
                        .ok()
                        .flatten(),
                    Err(_) => None,
                };
                // The next status read asks again.
                let Some(facts) = facts else { return };
                facts.withdrawal_cause().is_some() && !self.catalog_stop_is_settled(task, &before)
            };
            if stopped {
                let Ok(consumer) = self.llm_runner_consumer_for_session(session).await else {
                    return;
                };
                if let Err(error) = self
                    .llm_runner_effect_executor(consumer)
                    .step_back_from_refused_run(id, session, run, &before)
                    .await
                {
                    tracing::warn!(task_id = %id, run, %error, "a refused worker run was not skipped");
                    return;
                }
                if !held {
                    self.note_unverified_stop(policy, id, &before);
                }
            }
        }
        self.note_refused_run(id, run);
    }

    pub(super) fn note_refused_run(&self, task_id: &str, run: &str) {
        let noted = edit_records(&self.ctx.store, task_id, now_ms(), |_, records| {
            records.turn.unverified.take_if(|stop| stop.run_id == run);
            records.turn.refuse_run(run);
            Some(())
        });
        if let Err(error) = noted {
            tracing::warn!(task_id, run, %error, "a refused worker run was not recorded");
        }
    }

    fn note_unverified_stop(&self, policy: &CatalogPolicy, task_id: &str, run: &str) {
        let noted = edit_records(&self.ctx.store, task_id, now_ms(), |task, records| {
            let current = parse_llm_runner_run_state(task);
            (task.task_state.as_deref() == Some("running")
                && current.status_run_id() == Some(run)
                && records.turn.stopped_run().is_none())
            .then(|| {
                records.turn.unverified = Some(UnverifiedStop {
                    run_id: run.to_owned(),
                });
            })
        });
        if let Err(error) = noted {
            tracing::warn!(task_id, run, %error, "an unread worker stop was not recorded");
        }
        self.watch_worker_catalog(task_id, policy.now_ms().saturating_add(CATALOG_REREAD_MS));
    }

    fn forget_unverified_stop(&self, task_id: &str, run: &str) {
        let _ = edit_records(&self.ctx.store, task_id, now_ms(), |_, records| {
            records
                .turn
                .unverified
                .take_if(|stop| stop.run_id == run)
                .map(|_| ())
        });
    }

    /// Remember that this run needs no continuation.
    fn settle_catalog_run(&self, task_id: &str, run: &str) {
        let settled = edit_records(&self.ctx.store, task_id, now_ms(), |_, records| {
            records.turn.unverified.take_if(|stop| stop.run_id == run);
            records.turn.settle(run);
            Some(())
        });
        if let Err(error) = settled {
            tracing::warn!(task_id, run, %error, "a worker stop was not settled");
        }
    }
}

/// Continue the backoff of the episode that started this run, or start a new hold.
fn next_hold(
    episodes: impl Iterator<Item = CatalogHold>,
    task_id: &str,
    run: &str,
    block: &CatalogBlock,
    now: i64,
) -> CatalogHold {
    let id = format!("{task_id}:{run}:catalog-turn");
    for mut episode in episodes {
        if episode.state() == CatalogHoldState::Episode
            && episode.reblock(block.clone(), id.clone(), now)
        {
            return episode;
        }
    }
    CatalogHold::new(id, block.clone(), now)
}

fn receipt_origin(
    policy: &CatalogPolicy,
    sent: CatalogSend,
    reply: LlmRunnerSendReply,
    run: &str,
) -> Option<RunOrigin> {
    if !policy.status_matches(&sent, &sent, &reply) {
        return Some(RunOrigin::Unresolved);
    }
    if let Some(block) = policy.queued_refusal(&sent, &sent, &reply) {
        let other = block.send().run_id.as_deref().is_some_and(|id| id != run);
        return (!other).then_some(RunOrigin::Refused);
    }
    match (&reply.response, reply.delivered) {
        (_, Some(LlmRunnerDeliveredAs::Turn)) => (reply.correlation.delivered_ref.as_deref()
            == Some(run))
        .then_some(RunOrigin::Turn(sent, reply)),
        (_, Some(LlmRunnerDeliveredAs::Step)) => None,
        (LlmRunnerSendResponse::Unknown, None) => Some(RunOrigin::Unknown),
        (LlmRunnerSendResponse::NotDelivered { reason }, None)
            if reason != cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN =>
        {
            None
        }
        _ => Some(RunOrigin::Unresolved),
    }
}
