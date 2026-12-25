use super::*;
use cortexkit_role_llm_runner::read::HeadMeta;
use prefrontal_core::held_memory::HeldBytes;
use prefrontal_core_store::runner_head::RunnerHeadTurnPosition;

pub(super) struct HeadReading {
    pub(super) meta: HeadMeta,
    pub(super) position: Option<RunnerHeadTurnPosition>,
}

impl HeadReading {
    pub(super) fn decode(value: Value) -> Result<Self, String> {
        // Modern runners can put the incarnation on the head or its position.
        let position = value
            .get("head")
            .and_then(Value::as_object)
            .and_then(|head| {
                let incarnation = head
                    .get("incarnation")
                    .and_then(Value::as_str)
                    .or_else(|| value.get("incarnation").and_then(Value::as_str))?;
                super::turn_failures::wal_position(head, incarnation)
            });
        let meta = serde_json::from_value(value).map_err(|error| error.to_string())?;
        Ok(Self { meta, position })
    }
}

#[async_trait]
pub(super) trait RunnerHeadObservationPort: RunnerHeadPort {
    /// Only this library's own tests call it.
    #[cfg(any(test, feature = "test-support"))]
    #[cfg_attr(not(test), allow(dead_code))]
    async fn describe(&self) -> Result<Value, String>;
    async fn head(&self) -> Result<HeadReading, String>;
    async fn subscribe(
        &self,
        from: Value,
    ) -> Result<crate::llm_runner_consumer::DrainedSubscription, ErrorBody>;
    async fn result(
        &self,
        run_id: &str,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerRunResult, ErrorBody>;

    async fn result_with_awaits(
        &self,
        run_id: &str,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerRunResultWithAwaits, ErrorBody> {
        Ok(crate::llm_runner_consumer::LlmRunnerRunResultWithAwaits {
            result: self.result(run_id).await?,
            awaits: None,
        })
    }

    async fn catalog_send_status(&self, send: &str) -> Result<Option<Value>, ErrorBody> {
        self.call(
            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
            json!({"send_id":send}),
        )
        .await
        .map(Some)
    }
}

#[derive(Clone)]
pub(super) struct ScopedRunnerHeadObservationPort {
    pub(super) runtime: std::sync::Weak<ManagerRuntime>,
    pub(super) binding: prefrontal_core_store::runner_head::RunnerHeadBinding,
    pub(super) describe_cache: std::sync::Arc<RunnerHeadDescribeCache>,
}

#[derive(Default)]
pub(super) struct RunnerHeadDescribeCache(tokio::sync::Mutex<Option<Value>>);

impl prefrontal_core::held_memory::HoldsMemory for RunnerHeadDescribeCache {
    fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("runner_head.describes", &self.0, |describe, meter| {
            (usize::from(describe.is_some()), describe.held_bytes(meter))
        });
    }
}

impl RunnerHeadDescribeCache {
    /// A cache that its subscription keeps for as long as the stream lives.
    pub(super) fn tracked() -> std::sync::Arc<Self> {
        let cache = std::sync::Arc::new(Self::default());
        prefrontal_core::held_memory::track(&cache);
        cache
    }

    /// Only this library's own tests call it.
    #[cfg(any(test, feature = "test-support"))]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) async fn get_or_try_init(
        &self,
        describe: impl std::future::Future<Output = Result<Value, String>>,
    ) -> Result<Value, String> {
        self.get_or_try_init_typed(describe).await
    }

    pub(super) async fn get_or_try_init_typed<E>(
        &self,
        describe: impl std::future::Future<Output = Result<Value, E>>,
    ) -> Result<Value, E> {
        let mut cached = self.0.lock().await;
        if let Some(value) = cached.as_ref() {
            return Ok(value.clone());
        }
        let value = describe.await?;
        *cached = Some(value.clone());
        Ok(value)
    }

    pub(super) async fn clear(&self) {
        *self.0.lock().await = None;
    }
}

impl ScopedRunnerHeadObservationPort {
    async fn port(&self) -> Result<SubcRunnerHeadPort, ErrorBody> {
        self.runtime
            .upgrade()
            .ok_or_else(|| refuse("runner_head_not_sent", "core stopped"))?
            .runner_head_port(
                &self.binding.agent_id,
                &self.binding.harness,
                &self.binding.native_session,
                Path::new(&self.binding.project_root),
                &self.binding.runner_module,
            )
            .await
            .map(|(port, _)| port)
    }

    /// A port on a connection of its own, for a subscription that holds the
    /// connection for the stream's life.
    async fn port_dedicated(&self) -> Result<SubcRunnerHeadPort, ErrorBody> {
        self.runtime
            .upgrade()
            .ok_or_else(|| refuse("runner_head_not_sent", "core stopped"))?
            .runner_head_port_dedicated(
                &self.binding.agent_id,
                &self.binding.harness,
                &self.binding.native_session,
                Path::new(&self.binding.project_root),
                &self.binding.runner_module,
            )
            .await
            .map(|(port, _)| port)
    }
}

#[async_trait]
impl RunnerHeadPort for ScopedRunnerHeadObservationPort {
    fn plan_accepted(&self) {
        if let Some(runtime) = self.runtime.upgrade() {
            runtime
                .subscription_hub()
                .runner_head_read_access(
                    &self.binding.agent_id,
                    &self.binding.runner_module,
                    &self.binding.harness,
                    &self.binding.native_session,
                    &self.binding.project_root,
                )
                .plan_accepted();
        }
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.port().await?.call(method, params).await
    }
}

#[async_trait]
impl RunnerHeadObservationPort for ScopedRunnerHeadObservationPort {
    async fn catalog_send_status(&self, send: &str) -> Result<Option<Value>, ErrorBody> {
        let runtime = self
            .runtime
            .upgrade()
            .ok_or_else(|| refuse("runner_head_not_sent", "core stopped"))?;
        crate::inbox::runner_head::RunnerHeadSender::queued_status(
            &RuntimeRunnerHeadSender(runtime),
            &self.binding.agent_id,
            send,
        )
        .await
    }

    async fn head(&self) -> Result<HeadReading, String> {
        let value = self
            .port()
            .await
            .map_err(|e| e.message)?
            .call(cortexkit_role_llm_runner::ops::SESSION_HEAD, json!({}))
            .await
            .map_err(|e| e.message)?;
        HeadReading::decode(value)
    }

    #[cfg(any(test, feature = "test-support"))]
    async fn describe(&self) -> Result<Value, String> {
        self.describe_cache
            .get_or_try_init(async {
                self.port()
                    .await
                    .map_err(|e| e.message)?
                    .call("role.describe", json!({}))
                    .await
                    .map_err(|e| e.message)
            })
            .await
    }

    async fn subscribe(
        &self,
        from: Value,
    ) -> Result<crate::llm_runner_consumer::DrainedSubscription, ErrorBody> {
        let owner = self.clone();
        crate::llm_runner_consumer::broca_stream_runtime()
            .spawn(async move { owner.subscribe_on_stream_runtime(from).await })
            .await
            .map_err(|error| refuse("runner_head_not_sent", error.to_string()))?
    }

    async fn result(
        &self,
        run_id: &str,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerRunResult, ErrorBody> {
        Ok(self.result_with_awaits(run_id).await?.result)
    }

    async fn result_with_awaits(
        &self,
        run_id: &str,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerRunResultWithAwaits, ErrorBody> {
        let value = self
            .port()
            .await?
            .call("run.result", json!({"run_id": run_id}))
            .await?;
        let awaits = value
            .get("awaits")
            .and_then(|value| serde_json::from_value(value.clone()).ok());
        let result = serde_json::from_value(value)
            .map_err(|e| ErrorBody::new("runner_head_reply_invalid", e.to_string()))?;
        Ok(crate::llm_runner_consumer::LlmRunnerRunResultWithAwaits { result, awaits })
    }
}

impl ScopedRunnerHeadObservationPort {
    async fn subscribe_on_stream_runtime(
        &self,
        from: Value,
    ) -> Result<crate::llm_runner_consumer::DrainedSubscription, ErrorBody> {
        let port = self.port_dedicated().await?;
        // A reopened stream may belong to a restarted runner with different capability groups.
        self.describe_cache.clear().await;
        let describe = self
            .describe_cache
            .get_or_try_init_typed(async { port.call("role.describe", json!({})).await })
            .await?;
        for group in [
            cortexkit_role_llm_runner::capabilities::LIVE_EVENTS,
            cortexkit_role_llm_runner::capabilities::RUN_OPS,
        ] {
            if !declares_group(&describe, group) {
                // A runner gains a capability group only when it restarts on a
                // new build, so asking again within seconds can't succeed. The
                // subscription hub retries a closed stream after at most three
                // seconds, which would describe this runner every few seconds
                // for as long as the head lives. Wait here instead, so a
                // runner without the group is asked once per interval.
                tokio::time::sleep(RUNNER_CAPABILITY_RECHECK).await;
                return Err(refuse(
                    "runner_head_not_sent",
                    format!("runner head observation requires {group}"),
                ));
            }
        }
        port.subscribe(from).await
    }
}

/// How long to wait before describing a runner again when it lacks a group
/// that following a head's runs needs.
const RUNNER_CAPABILITY_RECHECK: std::time::Duration = std::time::Duration::from_secs(600);

#[derive(Debug)]
pub(super) enum BaselineTrigger {
    RunStart,
    RunEnd,
    RefreshFailure,
}

/// Read the committed baseline without blocking the subscription's activity intake.
pub(super) fn spawn_baseline_reconcile(
    runtime: &std::sync::Weak<ManagerRuntime>,
    binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    port: &Arc<dyn RunnerHeadObservationPort>,
    trigger: BaselineTrigger,
) -> tokio::task::JoinHandle<()> {
    let (runtime, binding, port) = (runtime.clone(), binding.clone(), Arc::clone(port));
    tokio::spawn(async move {
        // Keep only a weak reference while waiting for the head lock, so core
        // can release the SQLite writer lease when it shuts down.
        // An in-flight baseline read holds the store until its bounded call returns.
        let _guard = crate::runner_head_refresh::head_lock(&binding.agent_id).await;
        let Some(runtime) = runtime.upgrade() else {
            return;
        };
        use crate::runner_head_refresh::{observe_pending_baseline, recover_failed_relaunch};
        let result = match trigger {
            // A refresh can apply at the first model step or between steps, before
            // the run finishes or pauses. Only the baseline says what applied.
            BaselineTrigger::RunStart | BaselineTrigger::RunEnd => {
                let observed =
                    prefrontal_core_store::runner_head_typed::BaselineObservationBinding::from(
                        &binding,
                    );
                observe_pending_baseline(&runtime.store, &observed, port.as_ref()).await
            }
            // A failed refresh can leave the applied generation unchanged.
            BaselineTrigger::RefreshFailure => {
                recover_failed_relaunch(
                    &runtime.store,
                    &binding,
                    port.as_ref(),
                    crate::clock::now_ms(),
                )
                .await
            }
        };
        if let Err(error) = result {
            tracing::debug!(agent_id = %binding.agent_id, ?trigger, code = %error.code,
                "runner baseline reconciliation did not complete");
        }
    })
}
