use super::*;
use crate::effect_dispatch::DispatchError;
use prefrontal_core::effects::{store::EffectStore, types::IntentOutcome};

pub(super) fn unnamed_pause(reply: &Value) -> bool {
    reply["state"] == "paused" && reply["run_id"].as_str().is_none_or(str::is_empty)
}

fn admission_result(run_id: &str) -> String {
    json!({"tool_permission_steer_admitted": true, "run_id": run_id}).to_string()
}

impl LlmRunnerRunState {
    pub(super) fn permission_follow_up_reply(
        &mut self,
        effect_id: &str,
        send_id: &str,
        response: LlmRunnerSendResponse,
    ) -> Option<String> {
        let run_id = response.run_id().filter(|id| !id.is_empty());
        let Some(run_id) = run_id else {
            if response.queued() {
                self.record_send_reply(send_id, SendDelivery::Queue, response);
            }
            return None;
        };
        // The current pointer can already name this run after an earlier receipt.
        // Only the original send's admission can distinguish it from another turn.
        let admitted = self.run_sends.get(run_id);
        let current = self.current_run_id() == Some(run_id);
        if !admitted.map_or(!current, |send| send.send_id == send_id) {
            return None;
        }
        let result = admission_result(run_id);
        self.permission_steer_admissions
            .insert(effect_id.to_owned(), run_id.to_owned());
        if admitted.is_none() || current {
            self.record_send_reply(send_id, SendDelivery::Queue, response);
        }
        self.complete_folded_send(effect_id);
        self.forget_queued_send(send_id);
        self.forget_queued_send(effect_id);
        self.unknown_send_ids.remove(send_id);
        self.unknown_send_ids.remove(effect_id);
        self.pending_steers.remove(effect_id);
        Some(result)
    }

    pub(super) fn saved_permission_follow_up(&self, effect_id: &str) -> Option<DispatchOutcome> {
        self.permission_steer_admissions
            .get(effect_id)
            .map(|run_id| DispatchOutcome::Result {
                result_json: admission_result(run_id),
            })
    }
}

impl LlmRunnerEffectExecutor {
    // Read before replaying a recorded permission instruction. A runner that
    // knows the send must prove it owns a run before the card can be released.
    pub(super) async fn recover_permission_follow_up(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        state: &mut LlmRunnerRunState,
    ) -> Result<Option<DispatchOutcome>, DispatchError> {
        let Some(send) = state
            .pending_steers
            .get(effect_id)
            .filter(|pending| SendDelivery::of_request(&pending.request) == SendDelivery::Queue)
            .and_then(|pending| pending.request["send_id"].as_str())
            .and_then(|id| state.send_by_id(id))
            .cloned()
        else {
            return Ok(None);
        };
        let root = send
            .project_root
            .as_ref()
            .cloned()
            .unwrap_or_else(|| task_project_root(&self.default_project_root, task));
        let receipt = crate::bus::broca_run_events::read_as(
            "permission_follow_up",
            self.consumer.read_send_status_once(
                &root,
                session,
                send.scope.as_ref().or(state.session_send_scope.as_ref()),
                &send.send_id,
            ),
        )
        .await;
        let outcome = match receipt {
            Ok(None | Some(LlmRunnerSendFollow::UnknownSend)) => return Ok(None),
            Ok(Some(LlmRunnerSendFollow::Reply(reply))) => {
                self.note_session_readable(session);
                if matches!(reply.response, LlmRunnerSendResponse::NotDelivered { .. })
                    || matches!(&reply.response, LlmRunnerSendResponse::Finished { reason, .. }
                        if reason == "error" && reply.delivered.is_none())
                {
                    // The original refusal and failed-admission paths settle this reply.
                    return Ok(None);
                }
                if reply.response.run_id().is_none() {
                    return Ok(Some(DispatchOutcome::OutcomeUnknown));
                }
                if let Some(result_json) =
                    state.permission_follow_up_reply(effect_id, &send.send_id, reply.response)
                {
                    self.update_run_state(&task.background_task_id, state.clone())?;
                    DispatchOutcome::Result { result_json }
                } else {
                    DispatchOutcome::OutcomeUnknown
                }
            }
            Ok(Some(LlmRunnerSendFollow::TimedOut)) | Err(_) => DispatchOutcome::OutcomeUnknown,
        };
        Ok(Some(outcome))
    }

    pub(super) fn queued_permission_effect(
        &self,
        send_id: &str,
        state: &LlmRunnerRunState,
    ) -> Result<Option<String>, DispatchError> {
        let Some((effect_id, _)) = state.pending_steers.iter().find(|(_, pending)| {
            pending.request["send_id"] == send_id
                && SendDelivery::of_request(&pending.request) == SendDelivery::Queue
        }) else {
            return Ok(None);
        };
        Ok(self
            .store
            .get_intent(effect_id)
            .map_err(|error| DispatchError::Store(error.to_string()))?
            .and_then(|intent| serde_json::from_str::<Value>(&intent.payload_json).ok())
            .filter(|payload| payload.get("tool_permission_steer_id").is_some())
            .map(|_| effect_id.clone()))
    }

    pub(super) fn settle_queued_permission_follow_up(
        &self,
        task: &ManagerTaskRecord,
        session: &str,
        effect_id: &str,
        state: &LlmRunnerRunState,
        result_json: String,
    ) -> Result<(), DispatchError> {
        self.update_run_state(&task.background_task_id, state.clone())?;
        self.store
            .record_owned_send_receipt(session, effect_id, false)
            .map_err(|error| DispatchError::Store(error.to_string()))?;
        crate::reconcile_driver::settle_open_intent(
            self.store.as_ref(),
            effect_id,
            IntentOutcome::Completed { result_json },
            now_ms(),
        )
        .map_err(|error| DispatchError::Store(error.to_string()))?;
        Ok(())
    }
}
