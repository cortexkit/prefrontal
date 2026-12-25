use super::ManagerRuntime;
use crate::llm_runner_consumer::oneshot::{LlmOneshotOutcome, LlmOneshotParams};

impl ManagerRuntime {
    #[cfg(any(test, feature = "test-support"))]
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
            .llm_runner_consumer_runtime_llm_oneshot(params, cancelled, caller_project_id)
            .await
    }
}
