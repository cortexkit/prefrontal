//! Follow a prompt that went out again after the runner refused the run it had named.
//!
//! A runner can accept a send, name its run and then refuse that run before any model
//! work, because no account or route was free. The refused send id stays finished on the
//! runner's record, so the prompt goes out again under a new id made from the prompt's
//! effect id and the refused run: a continuation. Asking about the original id returns the
//! old refusal forever. Only the newest continuation's id tells whether the prompt landed.
//! A prompt refused from the runner's queue for a withdrawn model catalog goes out again
//! the same way, under a numbered id (`worker_catalog`).

use super::send_confirmation::SendStanding;
use super::*;
use crate::effect_dispatch::DispatchError;
use prefrontal_core::effects::types::IntentOutcome;

const AFTER_REFUSED_RUN: &str = "-account-after-";

/// How long to wait before asking the runner again about a continuation it can't place yet.
const CONTINUATION_RECHECK_MS: i64 = 15_000;

pub(super) fn send_id(effect_id: &str, refused_run: &str) -> String {
    format!("{effect_id}{AFTER_REFUSED_RUN}{refused_run}")
}

/// The effect a continuation send id belongs to, or `None` for any other send id.
pub(super) fn effect_of(send_id: &str) -> Option<&str> {
    send_id
        .rsplit_once(AFTER_REFUSED_RUN)
        .map(|(effect_id, _)| effect_id)
        .or_else(|| worker_catalog::effect_of(send_id))
        // A next-turn replacement can embed a continuation id, but it is another attempt.
        .filter(|effect_id| !effect_id.starts_with("broca-undelivered-steer-"))
}

/// Whether `response` shows that `send`, a queued continuation of `effect_id`, started a
/// run. A continuation that joins a live run is settled by that run's own accounting.
pub(super) fn ran_its_own_turn(
    effect_id: &str,
    send: &RecordedSend,
    response: &LlmRunnerSendResponse,
) -> bool {
    effect_of(&send.send_id) == Some(effect_id)
        && SendDelivery::of_request(&send.request) == SendDelivery::Queue
        && matches!(
            response,
            LlmRunnerSendResponse::Active { .. } | LlmRunnerSendResponse::Finished { .. }
        )
}

/// Name the run that took the prompt in a settled effect's result.
pub(super) fn name_run(result: &mut Value, run_id: &str) {
    if result["prompt_receipt"]["runId"].is_null() {
        result["prompt_receipt"] =
            json!({"delivery": "accepted_into_run", "runId": run_id, "deliveryRef": null});
    }
}

impl LlmRunnerRunState {
    /// The newest continuation of `effect_id` that was handed to the runner. Retry history
    /// orders the attempts. Rows written before that history was kept have only the latest
    /// send to go by.
    pub(super) fn latest_continuation(&self, effect_id: &str) -> Option<&RecordedSend> {
        self.send_requests
            .values()
            .chain(self.run_sends.values())
            .chain(self.last_send.as_ref())
            .filter(|send| effect_of(&send.send_id) == Some(effect_id))
            .max_by_key(|send| {
                (
                    self.admission_retry_effects
                        .get(&send.send_id)
                        .map(refused_send::AdmissionRetry::attempts),
                    self.last_send
                        .as_ref()
                        .is_some_and(|last| last.send_id == send.send_id),
                )
            })
    }

    pub(super) fn forget_admission_retries(&mut self, effect_id: &str) {
        self.admission_retry_effects
            .retain(|_, retry| !retry.belongs_to(effect_id));
    }
}

impl LlmRunnerEffectExecutor {
    /// Decide a prompt's fate from its newest continuation, asking the runner read-only.
    ///
    /// `None` leaves the caller on its normal path: no continuation went out, the runner
    /// can't be asked without repeating a send, or it has no record of a continuation that
    /// is still kept for a retry. An answer that decides nothing defers the effect without
    /// using up its reconcile attempts or deadline, because giving up would report a prompt
    /// lost that may have landed.
    pub(super) async fn follow_refused_continuation(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        retained: Option<&refused_send::RefusedSend>,
        state: &mut LlmRunnerRunState,
    ) -> Result<Option<DispatchOutcome>, DispatchError> {
        // A send that joined a run, or a replacement made after the runner proved an
        // attempt undelivered, is newer than the continuation and settles on its own path.
        if state
            .pending_steers
            .get(effect_id)
            .is_some_and(|pending| pending.replaying || pending.run_id.is_some())
        {
            return Ok(None);
        }
        let recorded = match retained {
            // The kept send is the next attempt. Until it is journaled it never went out.
            Some(retry) if effect_of(&retry.recorded.send_id) == Some(effect_id) => {
                state.send_by_id(&retry.recorded.send_id)
            }
            Some(_) => None,
            None => state.latest_continuation(effect_id),
        };
        let Some(recorded) = recorded.cloned() else {
            return Ok(None);
        };
        let standing = self
            .read_send_standing(task, session, effect_id, &recorded, state)
            .await?;
        let pending = match standing {
            SendStanding::Settled(outcome) => return Ok(Some(outcome)),
            SendStanding::CannotAsk => return Ok(None),
            SendStanding::NoRecord if retained.is_some() => {
                // The runner never took it, so the kept request can go out as planned.
                state.unknown_send_ids.remove(&recorded.send_id);
                state.unknown_send_ids.remove(effect_id);
                return Ok(None);
            }
            SendStanding::Pending(response) => Some(response),
            SendStanding::NoRecord | SendStanding::Unknown => None,
        };
        if let Some(response) = pending {
            // The runner holds the send now, so it must not also wait in core's queue.
            state.unknown_send_ids.remove(&recorded.send_id);
            state.unknown_send_ids.remove(effect_id);
            state.record_send_reply(
                &recorded.send_id,
                SendDelivery::of_request(&recorded.request),
                response,
            );
            if let Some(retry) = retained {
                state
                    .admission_retry_effects
                    .insert(recorded.send_id.clone(), retry.into());
            }
            self.update_run_state(&task.background_task_id, state.clone())?;
            self.drop_kept_send(task, effect_id)?;
        }
        Ok(Some(DispatchOutcome::Deferred {
            retry_at: now_ms().saturating_add(CONTINUATION_RECHECK_MS),
        }))
    }

    /// Record that `recorded`, a continuation of `effect_id`, landed in a run.
    ///
    /// The run state is written before the kept refusal is dropped, and the caller settles
    /// the effect last. A restart between those writes finds the continuation in the run
    /// state and asks the runner about it again; it never sends the prompt again.
    pub(super) fn record_landed_continuation(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        recorded: &RecordedSend,
        response: LlmRunnerSendResponse,
        state: &mut LlmRunnerRunState,
    ) -> Result<DispatchOutcome, DispatchError> {
        let run_id = response.run_id().map(str::to_owned);
        // The worker may have started later turns since. An old send's answer must not make
        // its run the worker's current one again.
        let newer_run = state
            .last_send
            .as_ref()
            .is_some_and(|last| last.send_id != recorded.send_id)
            .then(|| (state.latest_run_id.clone(), state.active_run_id.clone()))
            .filter(|(latest, _)| latest.is_some());
        // A run already recorded for this send has its place in the worker's history.
        if !run_id.as_deref().is_some_and(|run| {
            state
                .run_sends
                .get(run)
                .is_some_and(|send| send.send_id == recorded.send_id)
        }) {
            state.record_send_reply(
                &recorded.send_id,
                SendDelivery::of_request(&recorded.request),
                response,
            );
        }
        if let Some((latest, active)) = newer_run {
            state.latest_run_id = latest;
            state.active_run_id = active;
        }
        state.complete_folded_send(effect_id);
        state.pending_steers.remove(effect_id);
        state.pending_answer_ids.retain(|id| id != effect_id);
        for id in [effect_id, recorded.send_id.as_str()] {
            state.forget_queued_send(id);
            state.unknown_send_ids.remove(id);
        }
        state.held_sends.retain(|held| held.effect_id != effect_id);
        if state
            .last_send_refusal
            .as_ref()
            .is_some_and(|refusal| refusal.send_id == recorded.send_id)
        {
            state.last_send_refusal = None;
        }
        state.forget_admission_retries(effect_id);
        self.update_run_state(&task.background_task_id, state.clone())?;
        self.drop_kept_send(task, effect_id)?;
        self.store
            .record_owned_send_receipt(session, effect_id, false)
            .map_err(|error| DispatchError::Store(error.to_string()))?;
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] prompt {effect_id} landed as {} in run {}; settling completed without resending",
            recorded.send_id,
            run_id.as_deref().unwrap_or("(unnamed)"),
        );
        Ok(match run_id {
            Some(run_id) => landed_outcome(&run_id),
            None => DispatchOutcome::Result {
                result_json: json!({"answer_delivery": "delivered", "confirmation": "send_status"})
                    .to_string(),
            },
        })
    }

    /// [`Self::record_landed_continuation`] for the queue follower, which has no reconcile
    /// pass behind it to settle the effect.
    pub(super) fn settle_landed_continuation(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        recorded: &RecordedSend,
        response: LlmRunnerSendResponse,
        state: &mut LlmRunnerRunState,
    ) -> Result<(), String> {
        let outcome = self
            .record_landed_continuation(task, session, effect_id, recorded, response, state)
            .map_err(|error| error.to_string())?;
        self.settle_followed_effect(effect_id, outcome)
    }

    /// Settle the effect when the runner finally refused its continuation. Only the
    /// continuation's own answer carries that refusal; the original id repeats the old one.
    pub(super) fn settle_failed_continuation(
        &self,
        effect_id: &str,
        send_id: &str,
        outcome: DispatchOutcome,
    ) -> Result<(), String> {
        if effect_of(send_id) != Some(effect_id) {
            return Ok(());
        }
        self.settle_followed_effect(effect_id, outcome)
    }

    fn settle_followed_effect(
        &self,
        effect_id: &str,
        outcome: DispatchOutcome,
    ) -> Result<(), String> {
        let settled = match outcome {
            DispatchOutcome::Result { result_json } => IntentOutcome::Completed { result_json },
            DispatchOutcome::Terminal {
                error_code,
                error_json,
            } => IntentOutcome::Terminal {
                error_code,
                error_json,
            },
            _ => return Ok(()),
        };
        crate::reconcile_driver::settle_open_intent(
            self.store.as_ref(),
            effect_id,
            settled,
            now_ms(),
        )
        .map(|_| ())
        .map_err(|error| error.to_string())
    }

    pub(super) fn drop_kept_send(
        &self,
        task: &ManagerTaskRecord,
        effect_id: &str,
    ) -> Result<(), DispatchError> {
        refused_send::remove_refused_send(
            &self.store,
            &task.background_task_id,
            effect_id,
            now_ms(),
        )
        .map_err(DispatchError::Store)
    }
}

fn landed_outcome(run_id: &str) -> DispatchOutcome {
    let mut result = json!({"answer_delivery": "delivered", "confirmation": "send_status"});
    name_run(&mut result, run_id);
    DispatchOutcome::Result {
        result_json: result.to_string(),
    }
}
