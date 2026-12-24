use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use serde_json::{json, Value};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::core_context::CoreContext;
use crate::llm_runner_consumer::{LlmRunnerConsumerError, LlmRunnerEffectExecutor};

/// Owns inbox recovery state, delivery adapters, and wake and delivery coordination.
pub struct InboxService {
    ctx: Arc<CoreContext>,
    inbox_activity_recovery: Arc<crate::inbox::activity::ActivityRecovery>,
    runner_inbox_wakes: Arc<crate::inbox::runner_wake::RunnerInboxWakes>,
    /// Set once inbox startup recovery has committed, before any delivery.
    inbox_recovered: Arc<AtomicBool>,
    /// Serializes recovery with legacy adoption, and keeps event-driven wakes
    /// from retrying a failed startup write on every event.
    last_boot_recovery_failure: Mutex<Option<tokio::time::Instant>>,
    /// When inbox startup recovery ran, or `i64::MIN` before it has. Runner
    /// sends that reached `sending` earlier belong to a previous process.
    inbox_recovered_at_ms: Arc<std::sync::atomic::AtomicI64>,
    awaited_work_module_watch: std::sync::OnceLock<crate::awaited_work::module_gone::ModuleWatch>,
    runner_queue_state: Arc<crate::inbox::runner_head::RunnerHeadQueueState>,
    /// The inbox's Broca worker adapter. It keeps the attempts it follows in
    /// memory, so one instance lives as long as the runtime.
    inbox_broca: Arc<std::sync::OnceLock<Arc<crate::inbox::broca::BrocaWorkerAdapter>>>,
    /// The executor for the current Broca connection. A scheduler pass installs or
    /// refreshes it when a worker has inbox items to deliver.
    inbox_broca_wire: Arc<RuntimeBrocaWire>,
    broca_ask_delivery_locks: DeliveryLocks,
    /// Per-provider recipient quiet clocks for low-urgency peer-message delivery. The key includes
    /// provider_id because two live providers can share a directory but only one may own a session.
    peer_quiet_since: Arc<Mutex<HashMap<(String, String), PeerQuietEntry>>>,
}

impl InboxService {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        self.inbox_activity_recovery.held_memory(report);
        self.runner_queue_state.held_memory(report);
        if let Some(broca) = self.inbox_broca.get() {
            broca.held_memory(report);
        }
        report.collection("inbox.peer_quiet", &self.peer_quiet_since);
    }
}

impl InboxService {
    pub fn new(ctx: Arc<CoreContext>) -> Self {
        Self {
            ctx,
            inbox_activity_recovery: Default::default(),
            runner_inbox_wakes: Default::default(),
            inbox_recovered: Arc::new(AtomicBool::new(false)),
            last_boot_recovery_failure: Mutex::default(),
            inbox_recovered_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(i64::MIN)),
            awaited_work_module_watch: Default::default(),
            runner_queue_state: Arc::default(),
            inbox_broca: Arc::default(),
            inbox_broca_wire: Arc::default(),
            broca_ask_delivery_locks: DeliveryLocks::default(),
            peer_quiet_since: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn recover_on_boot(
        &self,
        from_runner_wake: bool,
        adopt_legacy: impl FnOnce() -> Result<i64, String>,
    ) -> bool {
        if self.is_recovered() {
            return true;
        }
        let mut last_failure = self.last_boot_recovery_failure.lock().unwrap();
        if self.is_recovered() {
            return true;
        }
        // The inbox owner already backs off failed passes. The runner listener
        // bypasses that owner, so gate its retries on the same error interval.
        if from_runner_wake
            && last_failure.is_some_and(|at| {
                at.elapsed().as_millis() < crate::background_owner::PASS_ERROR_RETRY_MS as u128
            })
        {
            return false;
        }
        let recovery = adopt_legacy().and_then(|at| {
            crate::inbox::recovery::recover_on_boot(self.ctx.store.as_ref(), at)
                .map(|report| (at, report))
                .map_err(|error| format!("boot recovery failed; scheduler stays off: {error}"))
        });
        match recovery {
            Ok((recovered_at, report)) => {
                if !report.sending.is_empty() {
                    eprintln!(
                        "[inbox] {} attempt(s) were sending at restart; their adapters follow them up",
                        report.sending.len()
                    );
                }
                self.inbox_broca_adapter().recover(&report);
                self.inbox_recovered_at_ms
                    .store(recovered_at, Ordering::Release);
                self.inbox_recovered.store(true, Ordering::Release);
                if let Err(error) = self.ctx.store.background_pass_changed(
                    prefrontal_core_store::background_pass::PassOwner::Inbox,
                ) {
                    eprintln!("[inbox] boot recovery checkpoint failed: {error}");
                }
                true
            }
            Err(error) => {
                if last_failure.is_none() {
                    eprintln!("[inbox] {error}");
                }
                *last_failure = Some(tokio::time::Instant::now());
                false
            }
        }
    }

    pub fn is_recovered(&self) -> bool {
        self.inbox_recovered.load(Ordering::Acquire)
    }

    /// Start external module reconciliation once per inbox service, off the boot path.
    pub fn start_awaited_work_module_watch(&self) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            self.awaited_work_module_watch.get_or_init(|| {
                crate::awaited_work::module_gone::ModuleWatch::start(&runtime, &self.ctx)
            });
        }
    }

    pub fn prepare_worker_work(
        &self,
        now: i64,
    ) -> Result<bool, prefrontal_core_store::CoreStoreError> {
        crate::awaited_work::delivery::admit_pending(&self.ctx.store, now).inspect_err(
            |error| {
                tracing::error!(%error, "awaited-work notice admission failed");
            },
        )?;
        self.ctx.store.inbox_has_worker_work()
    }

    pub fn recovery_cutoff_ms(&self) -> Option<i64> {
        Some(self.inbox_recovered_at_ms.load(Ordering::Acquire)).filter(|at| *at != i64::MIN)
    }

    pub fn inbox_broca_adapter(&self) -> Arc<crate::inbox::broca::BrocaWorkerAdapter> {
        Arc::clone(self.inbox_broca.get_or_init(|| {
            let wire: Arc<dyn crate::inbox::broca::BrocaWire> = self.inbox_broca_wire.clone();
            crate::inbox::broca::BrocaWorkerAdapter::with_display(
                Arc::clone(&self.ctx.store),
                wire,
                self.ctx.connection_file.clone(),
                Arc::clone(&self.ctx.catalog_consumer),
            )
        }))
    }

    /// Hold worker deliveries while the runner's model catalog is withdrawn.
    pub fn set_catalog_policy(
        &self,
        policy: Arc<crate::llm_runner_consumer::catalog_policy::CatalogPolicy>,
    ) {
        self.inbox_broca_adapter().set_catalog_policy(policy);
    }

    pub fn set_broca_executor(&self, executor: Arc<LlmRunnerEffectExecutor>) {
        self.inbox_broca_wire.set(executor);
    }

    pub fn forget_broca_worker_activity(&self, session: &str) {
        if let Some(adapter) = self.inbox_broca.get() {
            adapter.forget_worker_activity(session);
        }
    }

    pub fn broca_wire(&self) -> Arc<dyn crate::inbox::broca::BrocaWire> {
        self.inbox_broca_wire.clone()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn inbox_worker_capabilities_for_tests(&self) -> Value {
        crate::inbox::broca::BrocaWire::capabilities(self.inbox_broca_wire.as_ref())
    }

    pub fn kick_runner_head_inbox(&self, agent_id: &str) {
        self.runner_inbox_wakes.kick(agent_id);
    }

    pub fn runner_inbox_listener(&self) -> crate::inbox::runner_wake::RunnerInboxListener {
        crate::inbox::runner_wake::RunnerInboxListener::new(
            Arc::clone(&self.ctx.store),
            Arc::clone(&self.runner_inbox_wakes),
        )
    }

    pub fn runner_queue_state(&self) -> Arc<crate::inbox::runner_head::RunnerHeadQueueState> {
        Arc::clone(&self.runner_queue_state)
    }

    pub fn runner_head_inbox_boundary(&self, agent_id: &str) {
        if self.runner_queue_state.mark_due(agent_id) {
            if let Err(error) = self
                .ctx
                .store
                .background_pass_changed(prefrontal_core_store::background_pass::PassOwner::Inbox)
            {
                tracing::warn!(%error, "could not wake inbox owner for a runner receipt");
            }
        }
        self.kick_runner_head_inbox(agent_id);
    }

    pub fn activity_recovery(&self) -> &crate::inbox::activity::ActivityRecovery {
        &self.inbox_activity_recovery
    }

    /// Hold through recording/waiting or message dispatch. Dropping the caller's
    /// future releases the gate, including on route cancellation and timeout.
    pub fn try_lock_broca_ask_delivery(&self, request_id: &str) -> Option<OwnedMutexGuard<()>> {
        self.broca_ask_delivery_locks.try_lock(request_id)
    }

    /// A repeated held call waits for the first admission to commit or fail before
    /// replying that the ask is held. The reply must reflect committed state.
    pub async fn lock_broca_ask_delivery(&self, request_id: &str) -> OwnedMutexGuard<()> {
        self.broca_ask_delivery_locks
            .lock_for(request_id)
            .lock_owned()
            .await
    }

    pub fn prune_peer_quiet_entries(&self, now: i64) {
        self.peer_quiet_since
            .lock()
            .expect("peer quiet map poisoned")
            .retain(|_, entry| now.saturating_sub(entry.observed_at_ms) <= QUIET_ENTRY_TTL_MS);
    }

    pub fn prune_inbox_maintenance(&self, now: i64) {
        self.prune_peer_quiet_entries(now);
        if let Err(error) = self.ctx.store.prune_inbox_alarms() {
            tracing::warn!(%error, "could not prune the inbox alarm history");
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn peer_quiet_since_for_tests(&self) -> &Mutex<HashMap<(String, String), PeerQuietEntry>> {
        &self.peer_quiet_since
    }
}

/// Bound the runtime's in-memory quiet-session map.
pub const QUIET_ENTRY_TTL_MS: i64 = 60 * 60_000;

#[derive(Clone, Copy)]
pub struct PeerQuietEntry {
    pub observed_at_ms: i64,
}
prefrontal_core::held_bytes!(none: PeerQuietEntry);

#[derive(Clone, Default)]
struct DeliveryLocks(Arc<Mutex<HashMap<String, Weak<AsyncMutex<()>>>>>);

impl DeliveryLocks {
    fn lock_for(&self, request_id: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self.0.lock().expect("Broca ask delivery locks poisoned");
        locks.retain(|_, lock| lock.strong_count() > 0);
        let lock = locks
            .get(request_id)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let lock = Arc::new(AsyncMutex::new(()));
                locks.insert(request_id.to_string(), Arc::downgrade(&lock));
                lock
            });
        lock
    }

    fn try_lock(&self, request_id: &str) -> Option<OwnedMutexGuard<()>> {
        self.lock_for(request_id).try_lock_owned().ok()
    }
}

/// The inbox's Broca wire: the llm-runner consumer's worker executor for the
/// current Broca connection. The scheduler pass connects and installs the
/// executor before it delivers to workers; while none is installed, nothing
/// is claimed for a running worker (no inbox groups are eligible for steering) and a
/// send or follow-up fails as a transport error, which leaves its attempt in
/// flight for the next poll.
#[derive(Default)]
struct RuntimeBrocaWire(
    Mutex<
        HashMap<prefrontal_core::manager::substrate::WorkerPlacement, Arc<LlmRunnerEffectExecutor>>,
    >,
);

impl RuntimeBrocaWire {
    fn set(&self, executor: Arc<LlmRunnerEffectExecutor>) {
        let placement = executor.placement();
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(placement, executor);
    }

    fn current(&self) -> Option<Arc<LlmRunnerEffectExecutor>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .next()
            .cloned()
    }

    fn for_task(&self, task_id: &str) -> Result<Arc<LlmRunnerEffectExecutor>, String> {
        let any = self.current().ok_or(BROCA_NOT_CONNECTED)?;
        let placement = any.task_placement(task_id)?;
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&placement)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "no connection to runner {} on harness {}",
                    placement.module, placement.harness
                )
            })
    }
}

const BROCA_NOT_CONNECTED: &str = "Broca is not connected";

#[async_trait::async_trait]
impl crate::inbox::broca::BrocaWire for RuntimeBrocaWire {
    fn request(
        &self,
        task_id: &str,
        session: &str,
        send_id: &str,
        prompt: &str,
        delivery: crate::llm_runner_consumer::SendDelivery,
    ) -> Result<Value, String> {
        let executor = self.for_task(task_id)?;
        crate::inbox::broca::BrocaWire::request(
            executor.as_ref(),
            task_id,
            session,
            send_id,
            prompt,
            delivery,
        )
    }

    fn capabilities(&self) -> Value {
        self.current().map_or_else(
            || json!({}),
            |executor| crate::inbox::broca::BrocaWire::capabilities(executor.as_ref()),
        )
    }

    fn capabilities_for(&self, task_id: &str) -> Value {
        self.for_task(task_id).map_or_else(
            |_| json!({}),
            |executor| crate::inbox::broca::BrocaWire::capabilities(executor.as_ref()),
        )
    }

    async fn send(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerSendReply, LlmRunnerConsumerError> {
        let executor = self
            .for_task(task_id)
            .map_err(LlmRunnerConsumerError::Message)?;
        crate::inbox::broca::BrocaWire::send(executor.as_ref(), task_id, request).await
    }

    async fn follow(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerSendFollow, LlmRunnerConsumerError> {
        let executor = self
            .for_task(task_id)
            .map_err(LlmRunnerConsumerError::Message)?;
        crate::inbox::broca::BrocaWire::follow(executor.as_ref(), task_id, request).await
    }

    async fn follow_status(
        &self,
        task_id: &str,
        session: &str,
        request: &Value,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerSendFollow, LlmRunnerConsumerError> {
        let executor = self
            .for_task(task_id)
            .map_err(LlmRunnerConsumerError::Message)?;
        executor
            .inbox_follow_status(task_id, session, request)
            .await
    }

    async fn read_status(
        &self,
        task_id: &str,
        session: &str,
        request: &Value,
        sending: bool,
    ) -> Result<Option<crate::llm_runner_consumer::LlmRunnerSendFollow>, LlmRunnerConsumerError>
    {
        let executor = self
            .for_task(task_id)
            .map_err(LlmRunnerConsumerError::Message)?;
        executor
            .inbox_read_status(task_id, session, request, sending)
            .await
    }
}
