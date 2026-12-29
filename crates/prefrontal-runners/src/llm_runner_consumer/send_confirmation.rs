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

pub(super) fn final_unknown_effect() -> DispatchOutcome {
    DispatchOutcome::Terminal {
        error_code: Some(SEND_OUTCOME_UNKNOWN.into()),
        error_json: None,
    }
}

impl LlmRunnerRunState {
    pub(super) fn mark_final_unknown(&mut self, effect_id: &str, send_id: &str) {
        let folded = self
            .folded_sends
            .iter()
            .filter(|(_, carrier)| *carrier == effect_id)
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        for id in folded
            .into_iter()
            .chain([effect_id.to_owned(), send_id.to_owned()])
        {
            self.final_unknown_send_ids.insert(id.clone());
            self.unknown_send_ids.insert(id.clone());
            self.forget_queued_send(&id);
            self.pending_steers.remove(&id);
            self.pending_answer_ids.retain(|pending| pending != &id);
        }
    }
}

impl LlmRunnerEffectExecutor {
    /// Re-send a worker's recorded `session.send` verbatim: same send id, same request bytes.
    /// For an auth-paused run this can resume it under the same id. A graceful-restart
    /// pause can instead acknowledge the same send while still waiting for boot recovery.
    /// Only the current run's admitting request may be replayed, never a joined steer.
    pub async fn resend_recorded_send(
        &self,
        session: &str,
        recorded: &RecordedSend,
    ) -> Result<(), String> {
        let initial_task = self.task_for_session(session).map_err(|e| e.to_string())?;
        let state_lock = self.run_state_lock(&initial_task.background_task_id).await;
        let _state_guard = state_lock.lock().await;
        let task = self.task_for_session(session).map_err(|e| e.to_string())?;
        let project_root = recorded
            .project_root
            .clone()
            .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
        if !recorded.request.get("plan").is_some_and(Value::is_object) {
            if let Some(reason) = mason_plan_wake_refusal(
                &task,
                self.store
                    .work_item_for_execution(&task.background_task_id)
                    .ok()
                    .flatten()
                    .as_deref(),
            ) {
                return Err(reason);
            }
        }
        let mut state = parse_run_state(&task);
        if state.unknown_send_ids.contains(&recorded.send_id) {
            return Err(
                "outcome_unknown: Broca cannot confirm delivery; the send must not be repeated"
                    .into(),
            );
        }
        let run_id = state
            .current_run_id()
            .ok_or("the task has no current Broca run")?;
        if state.send_for_run(&project_root, session, run_id) != Some(recorded) {
            return Err(
                "the current run's admitting send changed; not repeating another run".to_string(),
            );
        }
        // A recorded first send repeats its plan byte for byte; the plan model rule holds for
        // it as for the original.
        crate::fetch_plan::admission::check_send(&recorded.request).map_err(|mismatch| {
            format!(
                "{}: {mismatch:?}",
                crate::fetch_plan::admission::PLAN_MODEL_MISMATCH
            )
        })?;
        let scope = self
            .frozen_send_scope(recorded.scope.as_ref(), state.scoped_sends, &task)
            .await
            .map_err(|reason| format!("{}: {reason}", crate::scope_owner::SEND_SCOPE_NOT_SYNCED))?;
        let bytes = self
            .consumer
            .send_call(
                &project_root,
                session,
                scope.as_ref(),
                OP_SESSION_SEND,
                recorded.request.as_ref().clone(),
            )
            .await;
        let bytes = match bytes {
            Ok(bytes) => bytes,
            Err(CallError::Module(body)) if body.code == SEND_OUTCOME_UNKNOWN => {
                let effect_id = state.effect_for_admission(&recorded.send_id).to_owned();
                self.settle_final_unknown_effect(&task, &effect_id, &recorded.send_id, &mut state)
                    .map_err(|error| error.to_string())?;
                return Err(format!("{}: {}", body.code, body.message));
            }
            Err(CallError::Module(body)) => {
                if let Some(reason) =
                    record_session_open_refusal(&mut state, &body.code, body.detail.as_ref())
                {
                    self.update_run_state(&task.background_task_id, state)
                        .map_err(|e| e.to_string())?;
                    return Err(reason);
                }
                return Err(format!("{}: {}", body.code, body.message));
            }
            Err(other) => return Err(other.to_string()),
        };
        let response: LlmRunnerSendResponse = self
            .consumer
            .decode_live_reply(OP_SESSION_SEND, &bytes)
            .await
            .map_err(|e| e.to_string())?;
        self.note_session_readable(session);
        if recorded.request.get("plan").is_some_and(Value::is_object) {
            self.record_plan_baseline(
                &mut state,
                &recorded.request["plan"],
                &bytes,
                &project_root,
                session,
                scope.as_ref(),
            )
            .await?;
        }
        // Broca accepted the send, so an earlier refusal no longer describes the worker.
        state.last_send_refusal = None;
        state.permanent_open_refusal = None;
        state.run_paused_failure = None;
        // The recorded request carries the original `delivery`, so the resend repeats it.
        // Replaying an admitting send is not a new submission: a queued later send
        // must not become the auth recovery anchor.
        state.record_resend_response(
            &recorded.send_id,
            SendDelivery::of_request(&recorded.request),
            response,
        );
        self.update_run_state(&task.background_task_id, state)
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(super) fn settle_final_unknown_effect(
        &self,
        task: &ManagerTaskRecord,
        effect_id: &str,
        send_id: &str,
        state: &mut LlmRunnerRunState,
    ) -> Result<DispatchOutcome, DispatchError> {
        state.mark_final_unknown(effect_id, send_id);
        self.update_run_state(&task.background_task_id, state.clone())?;
        self.end_catalog_hold(
            &task.background_task_id,
            effect_id,
            Some(SEND_OUTCOME_UNKNOWN),
        )?;
        self.drop_kept_send(task, effect_id)?;
        Ok(final_unknown_effect())
    }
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
        if state.final_unknown_send_ids.contains(&recorded.send_id) {
            return Ok(SendStanding::Settled(final_unknown_effect()));
        }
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
            Err(error) if error.is_final_send_unknown() => {
                return self
                    .settle_final_unknown_effect(task, effect_id, &recorded.send_id, state)
                    .map(SendStanding::Settled);
            }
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
