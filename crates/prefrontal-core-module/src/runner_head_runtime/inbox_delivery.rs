use super::*;
use prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding;
use prefrontal_core_store::AlfonsoCoreStore;

impl RuntimeRunnerHeadSender {
    pub(super) async fn queue_control(
        &self,
        agent: &str,
        method: &str,
        request: Value,
    ) -> Result<Option<Value>, ErrorBody> {
        let binding = self
            .0
            .store
            .runner_head_route(agent)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .ok_or_else(|| {
                refuse(
                    "runner_head_not_adopted",
                    "this agent has no adopted runner session, so its queued sends cannot be checked",
                )
            })?;
        if method == cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS {
            Self::require_inbox_send_scope(&self.0.store, &binding, &request)?;
        }
        self.0
            .runner_head_queue_control(&binding, method, request)
            .await
    }

    pub(super) fn require_inbox_send_scope(
        store: &AlfonsoCoreStore,
        binding: &RunnerHeadSubscriptionBinding,
        request: &Value,
    ) -> Result<(), ErrorBody> {
        let Some(send_id) = request["send_id"].as_str() else {
            return Ok(());
        };
        let Some(attempt) = store
            .inbox_send_metadata(send_id.strip_suffix("-text").unwrap_or(send_id))
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
        else {
            return Ok(());
        };
        let current_epoch = store
            .get_agent_row(&binding.agent_id)
            .map_err(|error| refuse("runner_head_store", error.to_string()))?
            .and_then(|agent| agent.residence)
            .map(|residence| residence.epoch);
        Self::require_attempt_scope(
            binding,
            &attempt.target,
            &attempt.address,
            attempt.residence_epoch,
            current_epoch,
        )
    }

    pub(super) fn require_attempt_scope(
        binding: &RunnerHeadSubscriptionBinding,
        target: &prefrontal_core_store::inbox::InboxTarget,
        address: &Value,
        epoch: i64,
        current_epoch: Option<i64>,
    ) -> Result<(), ErrorBody> {
        use prefrontal_core_store::inbox::InboxTarget;
        if current_epoch == Some(epoch)
            && matches!(target, InboxTarget::Head(agent) if agent == &binding.agent_id)
            && address["session"] == binding.native_session
            && address["runner_module"] == binding.runner_module
            && address["harness"] == binding.harness
            && address["project_root"] == binding.project_root
        {
            return Ok(());
        }
        Err(refuse("runner_head_residence_changed", "this send was made on the agent's previous runner session, so its current session can't report on it"))
    }
}

#[cfg(test)]
mod tests;

impl ManagerRuntime {
    /// Read delivery evidence on the exact session that is calling the head tool.
    pub async fn runner_head_ask_read(
        &self,
        binding: &RunnerHeadSubscriptionBinding,
        method: &str,
        request: Value,
    ) -> Result<Option<Value>, ErrorBody> {
        use cortexkit_role_llm_runner::ops::{RUN_TOOL_CALLS, SESSION_SEND_STATUS};
        if !matches!(method, RUN_TOOL_CALLS | SESSION_SEND_STATUS) {
            return Ok(None);
        }
        crate::bus::broca_run_events::read_as(
            "head_delivery",
            self.runner_head_queue_control(binding, method, request),
        )
        .await
    }

    pub(super) async fn runner_head_queue_control(
        &self,
        binding: &RunnerHeadSubscriptionBinding,
        method: &str,
        request: Value,
    ) -> Result<Option<Value>, ErrorBody> {
        use crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN;
        let first = if method == cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS {
            self.store
                .runner_head_binding(&binding.agent_id)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .filter(|first| {
                    first.native_session == binding.native_session
                        && first.runner_module == binding.runner_module
                })
        } else {
            None
        };
        let send_id = request["send_id"].as_str().map(str::to_owned);
        if let (Some(first), Some(send_id)) = (&first, &send_id) {
            if self
                .store
                .typed_runner_head_first_send(first)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?
                .is_some_and(|saved| saved.final_unknown_send_id.as_ref() == Some(send_id))
            {
                return Err(refuse(SEND_OUTCOME_UNKNOWN, ""));
            }
        }
        let (mut port, _) = self
            .runner_head_port(
                &binding.agent_id,
                &binding.harness,
                &binding.native_session,
                Path::new(&binding.project_root),
                &binding.runner_module,
            )
            .await?;
        let describe = check_runner_head_describe(&binding.runner_module, port.describe().await)?;
        use cortexkit_role_llm_runner::ops::{RUN_RESULT, RUN_STATUS, RUN_TOOL_CALLS};
        let advertised = match method {
            RUN_RESULT | RUN_STATUS => true,
            RUN_TOOL_CALLS => declares_group(
                &describe,
                cortexkit_role_llm_runner::capabilities::RUN_TOOL_CALLS,
            ),
            _ => queue_control_advertised(&describe, method),
        };
        if !advertised {
            return Ok(None);
        }
        let reply = port.call(method, request).await.map(Some);
        if reply
            .as_ref()
            .is_err_and(|error| error.code == SEND_OUTCOME_UNKNOWN)
        {
            if let (Some(first), Some(send_id)) = (&first, &send_id) {
                self.store
                    .end_unknown_runner_head_first_send(first, send_id)
                    .map_err(|error| refuse("runner_head_store", error.to_string()))?;
            }
        }
        reply
    }
}
