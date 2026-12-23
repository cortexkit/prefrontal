//! An observed admission refusal is proof that the send owns no future run.

use super::*;

pub(super) fn obsolete_worker_message() -> DispatchOutcome {
    DispatchOutcome::Terminal {
        error_code: Some("obsolete_worker_message".into()),
        error_json: Some(json!({"message":"This message was dropped: the worker had already finished, and core released its result without another turn."}).to_string()),
    }
}

impl LlmRunnerEffectExecutor {
    pub(super) fn unsynced_scope_refusal(
        &self,
        task_id: &str,
        effect_id: &str,
        mut state: LlmRunnerRunState,
        detail: String,
    ) -> Result<DispatchOutcome, crate::effect_dispatch::DispatchError> {
        use crate::scope_owner::SEND_SCOPE_NOT_SYNCED;
        use crate::task_lifecycle::work_launch_items::INITIAL_PROMPT_RECONCILE_DEADLINE_MS;

        let reason = format!("{SEND_SCOPE_NOT_SYNCED}: {detail}");
        if let Some(refusal) = state
            .last_send_refusal
            .as_ref()
            .filter(|refusal| refusal.send_id == effect_id && refusal.reason == reason)
        {
            // Some callers re-arm a NotSent intent under the same id. Keep the first
            // refusal's clock so re-arming cannot reset the scope wait for this send.
            if now_ms().saturating_sub(refusal.at) >= INITIAL_PROMPT_RECONCILE_DEADLINE_MS {
                return Ok(DispatchOutcome::Terminal {
                    error_code: Some(SEND_SCOPE_NOT_SYNCED.into()),
                    error_json: Some(json!({"message": reason}).to_string()),
                });
            }
            return Ok(DispatchOutcome::NotSent);
        }

        // The scope wait can outlive the worker. Do not write a refusal to a run
        // that finished during the wait.
        let task = self
            .store
            .get_task(task_id)
            .map_err(|error| crate::effect_dispatch::DispatchError::Store(error.to_string()))?;
        if task.is_none_or(|task| task.finalized_at.is_some()) {
            return Ok(obsolete_worker_message());
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: send {effect_id} for task {task_id} not sent: {reason}"
        );
        record_send_refusal(&mut state, effect_id, reason);
        self.update_run_state(task_id, state)?;
        Ok(DispatchOutcome::NotSent)
    }
}

impl LlmRunnerRunState {
    pub fn admission_refused(&self, send_id: &str) -> bool {
        let original = self
            .pending_steers
            .iter()
            .find(|(id, pending)| id.as_str() == send_id || pending.request["send_id"] == send_id)
            .map(|(id, _)| id.as_str())
            .unwrap_or(send_id);
        self.last_send_refusal.as_ref().is_some_and(|refusal|
            refusal.send_id == send_id || refusal.send_id == original)
            // A later refusal cannot erase earlier admission or uncertainty.
            && !self.unknown_send_ids.contains(send_id)
            && !self.unknown_send_ids.contains(original)
            && !self.send_submissions.contains_key(send_id)
            && !self.send_submissions.contains_key(original)
            && !self.completed_steers.iter().any(|id| id == send_id || id == original)
            && !self.run_sends.values().any(|send| send.send_id == send_id || send.send_id == original)
    }

    pub fn prune_refused_admissions(&mut self) -> bool {
        let refused = self
            .queued_send_ids
            .iter()
            .filter(|id| self.admission_refused(id))
            .map(|id| {
                let original = self
                    .pending_steers
                    .iter()
                    .find(|(original, pending)| {
                        original.as_str() == id.as_str()
                            || pending.request["send_id"] == id.as_str()
                    })
                    .map(|(original, _)| original.clone())
                    .unwrap_or_else(|| id.clone());
                (id.clone(), original)
            })
            .collect::<Vec<_>>();
        for (wire, original) in &refused {
            self.forget_queued_send(wire);
            self.forget_queued_send(original);
            self.pending_steers.remove(original);
            self.pending_answer_ids.retain(|id| id != original);
        }
        !refused.is_empty()
    }

    pub(super) fn unrefused_submission(&self, submission: &str) -> bool {
        if let Some((send, _)) = self
            .send_submissions
            .iter()
            .find(|(_, id)| id.as_str() == submission)
        {
            !self.admission_refused(send)
        } else {
            // Older rows paired a lone send and submission without a map.
            !(self.queued_send_ids.len() == 1 && self.admission_refused(&self.queued_send_ids[0]))
        }
    }
}
