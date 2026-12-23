use super::{
    ManagerRuntime, RunnerHeadBinding, RunnerHeadObservationPort, RunnerHeadSender,
    ScopedRunnerHeadObservationPort,
};
use crate::llm_runner_consumer::{DrainedSubscription, LlmRunnerRunResult};
use async_trait::async_trait;
use cortexkit_role_llm_runner::read::HeadMeta;
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::ErrorBody;

#[async_trait]
pub trait CanaryRunner: Send + Sync {
    async fn subscribe(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<DrainedSubscription, ErrorBody>;
    async fn head(&self, binding: &RunnerHeadBinding) -> Result<HeadMeta, String>;
    async fn send(&self, binding: &RunnerHeadBinding, request: Value) -> Result<Value, ErrorBody>;
    async fn send_status(
        &self,
        binding: &RunnerHeadBinding,
        send_id: &str,
    ) -> Result<Option<Value>, ErrorBody>;
    async fn result(
        &self,
        binding: &RunnerHeadBinding,
        run: &str,
    ) -> Result<LlmRunnerRunResult, ErrorBody>;
}

pub(super) struct ScopedCanaryRunner {
    runtime: Arc<ManagerRuntime>,
    observer: ScopedRunnerHeadObservationPort,
}

impl ScopedCanaryRunner {
    pub(super) fn new(runtime: Arc<ManagerRuntime>, binding: RunnerHeadBinding) -> Self {
        Self {
            observer: ScopedRunnerHeadObservationPort {
                runtime: Arc::downgrade(&runtime),
                binding,
                describe_cache: Default::default(),
            },
            runtime,
        }
    }
}

#[async_trait]
impl CanaryRunner for ScopedCanaryRunner {
    async fn subscribe(&self, _: &RunnerHeadBinding) -> Result<DrainedSubscription, ErrorBody> {
        self.observer.subscribe(json!("live")).await
    }

    async fn head(&self, _: &RunnerHeadBinding) -> Result<HeadMeta, String> {
        self.observer.head().await.map(|reading| reading.meta)
    }

    async fn send(&self, binding: &RunnerHeadBinding, request: Value) -> Result<Value, ErrorBody> {
        self.runtime
            .runner_head_send(&binding.agent_id, request)
            .await
    }

    async fn send_status(
        &self,
        binding: &RunnerHeadBinding,
        send_id: &str,
    ) -> Result<Option<Value>, ErrorBody> {
        super::super::RuntimeRunnerHeadSender(self.runtime.clone())
            .queued_status(&binding.agent_id, send_id)
            .await
    }

    async fn result(
        &self,
        _: &RunnerHeadBinding,
        run: &str,
    ) -> Result<LlmRunnerRunResult, ErrorBody> {
        self.observer.result(run).await
    }
}
