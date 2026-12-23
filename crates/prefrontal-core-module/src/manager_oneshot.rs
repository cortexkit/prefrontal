use super::{wake_author, LlmOneshotOutcome, LlmOneshotParams, ManagerOpError, ManagerRuntime};
use serde_json::{json, Value};

impl ManagerRuntime {
    pub(super) async fn wake_author_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let prose = params
            .get("prose")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let (plan, _) = self.author_wake_plan(&prose, &params).await?;
        let plan_value = serde_json::to_value(&plan).map_err(|error| {
            ManagerOpError::invalid(format!("wake.author: encode plan: {error}"))
        })?;
        Ok(json!({
            "plan": plan_value,
            "promptVersion": wake_author::WAKE_AUTHOR_PROMPT_VERSION,
        }))
    }

    #[cfg(test)]
    pub async fn llm_oneshot<F>(&self, params: LlmOneshotParams, cancelled: F) -> LlmOneshotOutcome
    where
        F: std::future::Future<Output = ()>,
    {
        self.llm_oneshot_from_caller(params, cancelled, None).await
    }

    pub async fn llm_oneshot_from_caller<F>(
        &self,
        params: LlmOneshotParams,
        cancelled: F,
        caller_project_id: Option<&str>,
    ) -> LlmOneshotOutcome
    where
        F: std::future::Future<Output = ()>,
    {
        self.work
            .llm_runner_consumer_runtime_llm_oneshot(params, cancelled, None, caller_project_id)
            .await
    }

    pub(super) async fn llm_oneshot_for_decision<F>(
        &self,
        params: LlmOneshotParams,
        cancelled: F,
        decision: &str,
        caller_project_id: Option<&str>,
    ) -> LlmOneshotOutcome
    where
        F: std::future::Future<Output = ()>,
    {
        self.work
            .llm_runner_consumer_runtime_llm_oneshot(
                params,
                cancelled,
                Some(decision),
                caller_project_id,
            )
            .await
    }
}
