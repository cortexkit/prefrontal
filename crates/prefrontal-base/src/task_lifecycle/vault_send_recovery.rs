use super::*;
use crate::llm_runner_consumer::{
    refusal_rule::vault_admission_error, refused_send::read_slot_prompt, LlmRunnerLineageRunState,
    LlmRunnerStatusSnapshot, LlmRunnerSubscriptionEvent, SpendingWait,
};

impl WorkService {
    pub(crate) async fn follow_vault_error_status(
        &self,
        session: &str,
        status: &LlmRunnerStatusSnapshot,
    ) -> bool {
        if status.state != Some(LlmRunnerLineageRunState::Error)
            || status.step.is_some()
            || !status.error.as_ref().is_some_and(|error| {
                vault_admission_error(error, status.usage.as_ref())
                    || (SpendingWait::from_run_error(error).is_some()
                        && status
                            .usage
                            .as_ref()
                            .and_then(|usage| usage["steps"].as_u64())
                            == Some(0))
            })
        {
            return false;
        }
        if let Ok(reading) = self.worker_reads.by_session(&self.ctx.store, session) {
            let Some(reading) = reading else {
                return false;
            };
            if status.run_id.as_deref().is_some_and(|run| {
                reading.state.active_run_id.as_deref() == Some(run)
                    || reading.state.run_sends.contains_key(run)
            }) {
                return false;
            }
            // With no message left to send, nothing would ever start another
            // run, so the error has to end this worker as any other would.
            if reading.state.queued_send_ids.is_empty()
                && read_slot_prompt(&reading.task).is_none_or(|kept| kept.refused_sends.is_empty())
            {
                return false;
            }
        }
        self.follow_after_vault_error(session).await;
        true
    }

    async fn follow_after_vault_error(&self, session: &str) {
        if let Ok(consumer) = self.llm_runner_consumer_for_session(session).await {
            let _ = self
                .llm_runner_effect_executor(consumer)
                .follow_queued_sends_after_vault_error(session)
                .await;
        }
    }

    pub(super) async fn defer_unclassified_send_end(
        &self,
        session: &str,
        event: &LlmRunnerSubscriptionEvent,
    ) -> bool {
        let Some(run) = event.run_id.as_deref().filter(|_| {
            event
                .run_outcome
                .as_ref()
                .is_some_and(|outcome| outcome.state == LlmRunnerLineageRunState::Error)
        }) else {
            return false;
        };
        let Ok(Some(reading)) = self.worker_reads.by_session(&self.ctx.store, session) else {
            return false;
        };
        if crate::llm_runner_consumer::refused_send::vault_replacement_kept_for_run(
            &reading.task,
            run,
        ) {
            return true;
        }
        if reading.state.queued_send_ids.is_empty()
            || reading.state.run_sends.contains_key(run)
            || reading.state.status_run_id() == Some(run)
        {
            return false;
        }
        // A subscription end event only says "error". Read the named run before deciding
        // that it was the queued send's model turn. Do not hold the state lock
        // during the read; the ordinary poll can settle an inconclusive event.
        let Ok(consumer) = self.llm_runner_consumer_for_session(session).await else {
            return true;
        };
        let root = task_project_root(&self.ctx.project_root, &reading.task);
        let scope = reading.state.session_send_scope.as_ref().map(|scope| {
            subc_client_rs::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: PREFRONTAL_MODULE_ID.to_owned(),
                },
                scope.scope_ref.clone(),
                Some(scope.scope_epoch),
            )
        });
        let Ok(result) = consumer
            .run_result_in(&root, session, run, scope.as_ref())
            .await
        else {
            return true;
        };
        if result.run_id != run || result.state != LlmRunnerLineageRunState::Error {
            return true;
        }
        let Some(error) = result.error.as_ref().filter(|error| error.is_object()) else {
            return true;
        };
        if (vault_admission_error(error, result.usage.as_ref())
            || (SpendingWait::from_run_error(error).is_some()
                && result
                    .usage
                    .as_ref()
                    .and_then(|usage| usage["steps"].as_u64())
                    == Some(0)))
            && result.finish_member.is_none()
        {
            self.follow_after_vault_error(session).await;
            return true;
        }
        false
    }
}
