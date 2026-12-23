use super::*;
use crate::effect_dispatch::DispatchError;
use crate::routing_cooldown::{PoolCallError, RouteSelectInput};
use crate::routing_wire::RunnerModel;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::manager::substrate::WorkerSubstrate;
use std::ops::ControlFlow;

impl LlmRunnerEffectExecutor {
    // Both eager recovery and the due-intent sweep can reach the executor.
    // Neither may resend before the persisted retry time. A re-probe keeps its
    // hold until the send is ready to go out, when its delivery age starts.
    pub(super) fn prompt_routing_wait(
        &self,
        effect_id: &str,
    ) -> Result<ControlFlow<DispatchOutcome, Option<i64>>, DispatchError> {
        let Some((epoch, scheduled, wait)) = self
            .store
            .get_intent(effect_id)
            .ok()
            .flatten()
            .and_then(|i| {
                crate::routing_wait::RoutingWait::from_error_json(i.error_json.as_deref())
                    .map(|wait| (i.intent_epoch, i.next_reconcile_at, wait))
            })
        else {
            return Ok(ControlFlow::Continue(None));
        };
        let now = self.account_retry_now_ms();
        if now >= wait.deadline {
            return Ok(ControlFlow::Break(DispatchOutcome::Terminal {
                error_code: Some(wait.reason.clone()),
                error_json: Some(wait.expired_json()),
            }));
        }
        if !wait.recheck_due(scheduled, now) {
            return Ok(ControlFlow::Break(DispatchOutcome::OutcomeUnknown));
        }
        if effect_id.starts_with("account-reprobe-") {
            return Ok(ControlFlow::Continue(Some(epoch)));
        }
        self.store
            .release_routing_effect_hold(effect_id, epoch, now)
            .map_err(|e| DispatchError::Store(e.to_string()))?;
        Ok(ControlFlow::Continue(None))
    }

    /// A routed method resumes under its decision without a core-held account.
    /// Older runners retain their auth pin and get only the public account-level
    /// limit read; core does not repeat selection to judge model eligibility.
    pub(super) async fn revalidate_worker_account(
        &self,
        task: &ManagerTaskRecord,
        model: &Value,
        send_id: &str,
    ) -> Result<ManagerTaskRecord, PoolLeaseFailure> {
        let Some(target) = model.get("runner") else {
            return Ok(task.clone());
        };
        let runner: RunnerModel = serde_json::from_value(target.clone())
            .map_err(|error| PoolLeaseFailure::Unavailable(error.to_string()))?;
        let Some(auth) = &runner.auth else {
            return Ok(task.clone());
        };
        if self.consumer.routes_account_method(&auth.method).await {
            return Ok(task.clone());
        }
        let Some(credential) = runner.pinned_credential_id() else {
            return Ok(task.clone());
        };
        let Some(recorder) = &self.routing_recorder else {
            return Ok(task.clone());
        };
        let recorder = crate::routing_cooldown::task_recorder(recorder, task);
        let routing = task
            .routing_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or_else(|| json!({}));
        let pin = format!("{}/{}", runner.provider, runner.model);
        let input = RouteSelectInput {
            tier_consumer: None,
            project_root: routing["project_root"].as_str().map(str::to_owned),
            service_tier: None,
            target_agent: routing["targetAgent"].as_str().unwrap_or("mason").into(),
            consumer: routing["consumer"].as_str().map(str::to_owned),
            executor: Some(WorkerSubstrate::Broca),
            workload: None,
            completion: None,
            pin: None,
            pin_origin: None,
            pin_fallback: None,
            requirements: json!({"iq":30,"eq":0}),
            available_models: Vec::new(),
            substrate: Some(WorkerSubstrate::Broca),
            exclude_route_keys: Vec::new(),
            required_capabilities: None,
            subscription_keys: Vec::new(),
            prefer_prompt_cache: false,
            task_id: Some(task.background_task_id.clone()),
            task_ref: None,
            parent_session_id: task.parent_session_id.clone(),
            send_id: Some(send_id.into()),
            concurrency_slots: None,
        };
        recorder
            .revalidate_worker_account(input, &pin, &credential)
            .await
            .map_err(|error| match error {
                PoolCallError::Refused {
                    code,
                    message,
                    detail,
                } => PoolLeaseFailure::Refused {
                    code,
                    message,
                    detail,
                },
                PoolCallError::Unavailable(message) => PoolLeaseFailure::Unavailable(message),
            })?;
        Ok(task.clone())
    }
}
