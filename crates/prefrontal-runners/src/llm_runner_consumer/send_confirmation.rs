//! Ask the runner read-only where one recorded send went, and settle what the answer proves.

use super::*;
use crate::effect_dispatch::DispatchError;
use prefrontal_core::effects::store::EffectStore;

/// What the runner's read-only answer about one send proves.
pub(super) enum SendStanding {
    /// The answer decided the effect, and the run state already records it.
    Settled(DispatchOutcome),
    /// The runner holds the send and has not started it.
    Pending(LlmRunnerSendResponse),
    /// The runner keeps no record of the send id.
    NoRecord,
    /// The read failed, or the runner itself doesn't know the outcome.
    Unknown,
    /// The runner has no read-only question to ask about this send.
    CannotAsk,
}

impl LlmRunnerEffectExecutor {
    pub(super) fn settle_host_refused(
        &self,
        task: &ManagerTaskRecord,
        effect_id: &str,
        send_id: &str,
        state: &mut LlmRunnerRunState,
    ) -> Result<DispatchOutcome, crate::effect_dispatch::DispatchError> {
        state.unknown_send_ids.remove(send_id);
        state.unknown_send_ids.remove(effect_id);
        state.pending_steers.remove(effect_id);
        state.pending_answer_ids.retain(|id| id != effect_id);
        state.forget_queued_send(send_id);
        record_send_refusal(
            state,
            send_id,
            cortexkit_role_llm_runner::send::REASON_HOST_REFUSED.into(),
        );
        self.update_run_state(&task.background_task_id, state.clone())?;
        refused_send::remove_refused_send(
            &self.store,
            &task.background_task_id,
            effect_id,
            now_ms(),
        )
        .map_err(crate::effect_dispatch::DispatchError::Executor)?;
        Ok(DispatchOutcome::Terminal {
            error_code: Some(cortexkit_role_llm_runner::send::REASON_HOST_REFUSED.into()),
            error_json: Some(
                json!({"reason":cortexkit_role_llm_runner::send::REASON_HOST_REFUSED}).to_string(),
            ),
        })
    }

    /// Read-only confirmation for a send an earlier reply left `unknown`.
    ///
    /// A lost reply flags the send id so later dispatches will not resend it
    /// blindly. But the send may have landed since, and the run it started is
    /// the proof. Ask Broca `session.send_status` for the recorded wire id and adopt a
    /// positive answer into the run state. Returns the settled outcome when
    /// Broca's answer decides the send's fate, or `None` when the send is still
    /// unplaced (`pending`), unknown to Broca (`unknown_send`), unreadable, or the
    /// runner has no `session.send_status` to ask: the caller keeps the previous
    /// ambiguous answer, so a send that never reached Broca still exhausts
    /// through the bounded reconcile loop instead of settling a delivery Broca
    /// never made. Definitive non-delivery instead rearms a fresh send for the
    /// next dispatch, just as a direct non-delivery reply does. Nothing here resends.
    pub async fn confirm_unknown_send_landed(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        state: &mut LlmRunnerRunState,
    ) -> Result<Option<DispatchOutcome>, DispatchError> {
        let Some(recorded) = state.send_by_id(effect_id).cloned() else {
            return Ok(None);
        };
        // A steer that joined a live run is owned by that run's accounting, not by
        // this confirmation: resurfacing one here as completed would misreport a
        // joined steer as its own delivered turn.
        if SendDelivery::of_request(&recorded.request) == SendDelivery::Steer {
            return Ok(None);
        }
        Ok(
            match self
                .read_send_standing(task, session, effect_id, &recorded, state)
                .await?
            {
                SendStanding::Settled(outcome) => Some(outcome),
                _ => None,
            },
        )
    }

    /// Ask once about `recorded`, the send that currently carries `effect_id`, and adopt a
    /// decisive answer. An undecided answer changes nothing.
    pub(super) async fn read_send_standing(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        recorded: &RecordedSend,
        state: &mut LlmRunnerRunState,
    ) -> Result<SendStanding, DispatchError> {
        let continuation = refused_continuation::effect_of(&recorded.send_id) == Some(effect_id);
        let delivery = SendDelivery::of_request(&recorded.request);
        let root = recorded
            .project_root
            .clone()
            .unwrap_or_else(|| task_project_root(&self.default_project_root, task));
        let scope = recorded
            .scope
            .clone()
            .or_else(|| state.session_send_scope.clone());
        let follow = match crate::bus::broca_run_events::read_as(
            "unknown_send_confirmation",
            self.consumer
                .read_send_status_once(&root, session, scope.as_ref(), &recorded.send_id),
        )
        .await
        {
            Ok(Some(follow)) => follow,
            // No session.send_status to ask.
            Ok(None) => return Ok(SendStanding::CannotAsk),
            // A failed read proves nothing, so the ambiguous answer stands.
            Err(_) => return Ok(SendStanding::Unknown),
        };
        if !matches!(follow, LlmRunnerSendFollow::TimedOut) {
            self.note_session_readable(session);
        }
        let reply = match follow {
            LlmRunnerSendFollow::Reply(reply) => reply,
            LlmRunnerSendFollow::UnknownSend => return Ok(SendStanding::NoRecord),
            LlmRunnerSendFollow::TimedOut => return Ok(SendStanding::Unknown),
        };
        if let Some(outcome) =
            self.settle_held_non_delivery(task, session, effect_id, recorded, state, &reply)?
        {
            return Ok(SendStanding::Settled(outcome));
        }
        let LlmRunnerSendReply {
            response,
            delivered,
            ..
        } = reply;
        if let LlmRunnerSendResponse::NotDelivered { reason } = &response {
            if reason == cortexkit_role_llm_runner::send::REASON_HOST_REFUSED {
                return self
                    .settle_host_refused(task, effect_id, &recorded.send_id, state)
                    .map(SendStanding::Settled);
            }
            let payload = self
                .store
                .get_intent(effect_id)
                .map_err(|error| DispatchError::Store(error.to_string()))?
                .and_then(|intent| serde_json::from_str(&intent.payload_json).ok())
                .unwrap_or_else(|| recorded.request.as_ref().clone());
            let request = prepare_steer_next_turn_request(
                task,
                self.work_item_title_for_task(task).as_deref(),
                session,
                &recorded.send_id,
                payload,
                &recorded.request,
                state,
            )
            .map_err(|error| DispatchError::Executor(error.to_string()))?;
            state.unknown_send_ids.remove(&recorded.send_id);
            state.unknown_send_ids.remove(effect_id);
            state.rearm_not_delivered(effect_id, recorded, request);
            self.update_run_state(&task.background_task_id, state.clone())?;
            if continuation {
                self.drop_kept_send(task, effect_id)?;
            }
            return Ok(SendStanding::Settled(DispatchOutcome::OutcomeUnknown));
        }
        if let LlmRunnerSendResponse::Finished { run_id, reason } = &response {
            if reason == "error" && delivered.is_none() {
                return self
                    .settle_failed_admission(
                        task,
                        &root,
                        session,
                        effect_id,
                        &recorded.send_id,
                        run_id,
                        state,
                        scope.as_ref(),
                    )
                    .await
                    .map(SendStanding::Settled);
            }
        }
        // Decide from Broca's answer, then adopt once below. A step/turn receipt
        // proves the worker saw the send whatever its state; an active or finished
        // admission proves the send started a run (as the eager dispatch treats
        // it). A paused admission hands the send to its run's accounting, as does a
        // steer's admission, whose run may have been live already. Anything
        // else (still queued, or no known outcome) keeps the ambiguous answer.
        let admitted = matches!(
            response,
            LlmRunnerSendResponse::Active { .. } | LlmRunnerSendResponse::Finished { .. }
        );
        let waiting_run = if delivered.is_some() || admitted && delivery != SendDelivery::Steer {
            None
        } else if admitted || response.paused() {
            response.run_id().map(str::to_owned)
        } else if response.queued() {
            return Ok(SendStanding::Pending(response));
        } else {
            return Ok(SendStanding::Unknown);
        };
        if continuation && waiting_run.is_none() {
            return self
                .record_landed_continuation(task, session, effect_id, recorded, response, state)
                .map(SendStanding::Settled);
        }
        state.unknown_send_ids.remove(&recorded.send_id);
        state.unknown_send_ids.remove(effect_id);
        state.record_send_reply(&recorded.send_id, delivery, response);
        if let Some(run_id) = waiting_run.as_ref().filter(|_| continuation) {
            // The run's end must be able to find the effect behind this send id.
            state
                .pending_steers
                .entry(effect_id.to_owned())
                .or_insert_with(|| PendingSteer {
                    request: recorded.request.as_ref().clone(),
                    ..Default::default()
                })
                .run_id = Some(run_id.clone());
        }
        self.update_run_state(&task.background_task_id, state.clone())?;
        if let Some(run_id) = waiting_run {
            if continuation {
                self.drop_kept_send(task, effect_id)?;
            }
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] prompt {effect_id} confirmed admitted into run {run_id} by session.send_status; waiting on that run"
            );
            return Ok(SendStanding::Settled(DispatchOutcome::WaitingOnRun {
                run_id,
            }));
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] prompt {effect_id} confirmed landed by session.send_status; settling completed without resending"
        );
        Ok(SendStanding::Settled(DispatchOutcome::Result {
            result_json: json!({"answer_delivery": "delivered", "confirmation": "send_status"})
                .to_string(),
        }))
    }
}
