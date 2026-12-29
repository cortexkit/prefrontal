use super::work_ports::*;
use super::*;
use crate::session_notice::permission_gate::PermissionReminderGate;
use crate::worktree_runtime::WorktreeReadinessMode;
use subc_protocol::scope::ScopeStamp;

impl ManagerRuntime {
    /// One reclaim tick, for the tests of the binary.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn reclaim_worktrees_for_test(&self, now: i64) {
        self.worktree_runtime_reclaim_with_project_io(now).await;
    }

    pub fn work_context(&self) -> WorkCx<'_> {
        WorkCx {
            work: &self.work,
            ports: self,
        }
    }

    pub fn owned_work_context(self: &Arc<Self>) -> OwnedWorkCx {
        OwnedWorkCx {
            ports: self.owned_work_ports(),
        }
    }

    pub fn owned_work_ports(self: &Arc<Self>) -> Arc<dyn WorkPorts> {
        self.clone()
    }

    pub async fn ensure_worktree_ready_detail(
        &self,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> Option<String> {
        self.checkouts
            .ensure_worktree_ready_detail(self, task, mode)
            .await
    }

    pub async fn ensure_worktree_ready_detail_held(
        &self,
        task: &ManagerTaskRecord,
        guard: &WorktreeOpGuard,
        mode: WorktreeReadinessMode,
    ) -> Option<String> {
        self.checkouts
            .ensure_worktree_ready_detail_held(self, task, guard, mode)
            .await
    }
}

#[async_trait::async_trait]
impl WorktreePort for ManagerRuntime {
    async fn ensure_worktree_ready(
        &self,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> bool {
        self.checkouts.ensure_worktree_ready(self, task, mode).await
    }

    async fn ensure_worktree_ready_detail(
        &self,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> Option<String> {
        ManagerRuntime::ensure_worktree_ready_detail(self, task, mode).await
    }

    async fn ensure_worktree_ready_detail_held(
        &self,
        task: &ManagerTaskRecord,
        guard: &WorktreeOpGuard,
        mode: WorktreeReadinessMode,
    ) -> Option<String> {
        ManagerRuntime::ensure_worktree_ready_detail_held(self, task, guard, mode).await
    }

    async fn materialize_pending_worktree(
        &self,
        task_id: &str,
    ) -> Result<WorktreeMaterialization, WorktreeMaterializeError> {
        ManagerRuntime::materialize_pending_worktree(self, task_id).await
    }

    fn schedule_finalized_cancel_worktree_cleanup(
        &self,
        task_id: &str,
        known_abort_intent_ids: Option<&[String]>,
    ) -> bool {
        ManagerRuntime::schedule_finalized_cancel_worktree_cleanup(
            self,
            task_id,
            known_abort_intent_ids,
        )
    }

    fn schedule_terminal_worktree_cache_purge(&self, task_id: &str) {
        self.checkouts
            .schedule_terminal_worktree_cache_purge(task_id);
    }

    fn schedule_worktree_removal(
        &self,
        task_id: &str,
        wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64,
        delete_branch: bool,
        reason: &'static str,
    ) {
        ManagerRuntime::schedule_worktree_removal(
            self,
            task_id,
            wt,
            expected_worktree_version,
            delete_branch,
            reason,
        )
    }

    fn forget_worktree_preparation(&self, task_id: &str) {
        self.checkouts.slots().preparation_forget(task_id)
    }

    fn note_worktree_preparation_ready(&self, task_id: &str, now: i64) {
        self.checkouts.slots().preparation_ready(task_id, now)
    }

    fn note_worktree_preparation_started(&self, task_id: &str, now: i64) {
        self.checkouts.slots().preparation_started(task_id, now)
    }

    async fn wait_for_worktree_op(
        &self,
        task_id: &str,
        deadline: Instant,
    ) -> Result<WorktreeOpGuard, String> {
        self.wait_for_named_worktree_op(task_id, deadline, "prompt revival")
            .await
            .inspect_err(|reason| {
                eprintln!("[{PREFRONTAL_MODULE_ID}] prompt worktree wait expired: {reason}")
            })
    }

    async fn wait_for_named_worktree_op(
        &self,
        task_id: &str,
        deadline: Instant,
        operation: &'static str,
    ) -> Result<WorktreeOpGuard, String> {
        self.checkouts
            .slots()
            .wait(task_id, deadline, operation)
            .await
    }

    async fn wait_for_delivery_read(
        &self,
        task_id: &str,
        deadline: Instant,
    ) -> Result<WorktreeOpGuard, String> {
        self.checkouts
            .slots()
            .wait_to_read(task_id, deadline, "delivery read")
            .await
    }

    fn worktree_op_busy_reason(&self, task_id: &str) -> String {
        self.checkouts.slots().busy_reason(task_id)
    }

    fn worktree_op_in_flight(&self, task_id: &str) -> bool {
        self.checkouts.slots().in_flight(task_id)
    }

    fn worktree_preparation(&self, task_id: &str) -> Option<WorktreePreparation> {
        self.checkouts.slots().preparation_of(task_id)
    }

    fn claim_named_worktree_op_slot(
        &self,
        task_id: &str,
        reason: &'static str,
    ) -> Option<WorktreeOpGuard> {
        self.checkouts.slots().claim(task_id, reason)
    }
}

#[async_trait::async_trait]
impl EffectPort for ManagerRuntime {
    async fn dispatch_effect(
        &self,
        provider_id: &str,
        input: EffectDispatchInput,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        ManagerRuntime::dispatch_effect(self, provider_id, input).await
    }

    async fn dispatch_effect_explicit(
        &self,
        provider_id: &str,
        input: EffectDispatchInput,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        ManagerRuntime::dispatch_effect_explicit(self, provider_id, input).await
    }

    async fn dispatch_recorded_intent_by_owner(&self, intent: &EffectIntent) {
        ManagerRuntime::dispatch_recorded_intent_by_owner(self, intent).await
    }

    async fn dispatch_recorded_substrate_intent(&self, intent: &EffectIntent) {
        ManagerRuntime::dispatch_recorded_substrate_intent(self, intent).await
    }

    fn mark_completed_delivery_backfill_due(&self, task_id: &str) {
        ManagerRuntime::mark_completed_delivery_backfill_due(self, task_id)
    }

    fn observe_harness_canonical(&self, event: &CanonicalEvent) {
        ManagerRuntime::observe_harness_canonical(self, event)
    }

    async fn prompt_op(self: Arc<Self>, params: Value) -> Result<Value, ManagerOpError> {
        ManagerRuntime::prompt_op(&self, params).await
    }

    fn reconcile_substrate_intent<'a>(
        &'a self,
        intent: &'a EffectIntent,
        now: i64,
        backoff: &'a ReconcileBackoff,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        ManagerRuntime::reconcile_substrate_intent(self, intent, now, backoff)
    }

    fn work_surface_op(&self, method: &str, params: Value) -> Result<Value, ManagerOpError> {
        ManagerRuntime::work_surface_op(self, method, params)
    }

    fn ensure_task_lifecycle_subscription(&self, session_id: &str) {
        let hub = &self.core_ctx.subscription_hub;
        if hub.has_task_lifecycle_subscription(session_id) {
            return;
        }
        hub.ensure_task_lifecycle_subscription(session_id, Arc::new(self.clone()));
        let work = Arc::clone(&self.work);
        let session = session_id.to_owned();
        tokio::spawn(async move {
            if let Err(error) = work.resume_refresh_proof(&session).await {
                tracing::warn!(session_id = %session, error = %error.message, "the proof of a worker's refreshed plan couldn't be looked for again");
            }
        });
    }

    fn clone_work_ports(&self) -> Arc<dyn WorkPorts> {
        Arc::new(self.clone())
    }

    fn launch_reply_budget_ms(&self) -> u64 {
        #[cfg(any(test, feature = "test-support"))]
        {
            let override_ms = self
                .launch_reply_budget_ms
                .load(std::sync::atomic::Ordering::Relaxed);
            if override_ms > 0 {
                return override_ms;
            }
        }
        LAUNCH_REPLY_BUDGET_MS
    }

    fn unbound_launch_timeout_ms(&self) -> &std::sync::atomic::AtomicI64 {
        &self.unbound_launch_timeout_ms
    }

    #[cfg(any(test, feature = "test-support"))]
    fn llm_runner_resend_log(
        &self,
    ) -> &Mutex<Option<Vec<crate::llm_runner_consumer::RecordedSend>>> {
        &self.llm_runner_resend_log
    }
}

#[async_trait::async_trait]
impl PromptContextPort for ManagerRuntime {
    fn work_show_reader(&self) -> Result<(Arc<WorkService>, Arc<dyn WorkPorts>), ManagerOpError> {
        self.task_lifecycle_show_reader().map(|reader| {
            (
                Arc::clone(&reader.work),
                Arc::new(reader) as Arc<dyn WorkPorts>,
            )
        })
    }

    async fn read_work_transcript(&self, params: Value) -> Result<Value, ManagerOpError> {
        ManagerRuntime::read_work_transcript(self, params).await
    }

    fn apply_project_core_config(&self, root: &Path) {
        ManagerRuntime::apply_project_core_config(self, root)
    }

    fn apply_worker_prompt_context(
        &self,
        effect_type: &str,
        payload: &mut Value,
    ) -> Result<(), crate::effect_dispatch::DispatchError> {
        ManagerRuntime::apply_worker_prompt_context(self, effect_type, payload)
    }

    fn classify_prompt_target(
        &self,
        session_id: &str,
        durable_task: Option<&ManagerTaskRecord>,
    ) -> Result<(bool, &'static str), ManagerOpError> {
        ManagerRuntime::classify_prompt_target(self, session_id, durable_task)
    }

    fn launch_hold_since(&self) -> Option<String> {
        ManagerRuntime::launch_hold_since(self)
    }

    fn log_prompt_target_classification_skip(
        &self,
        producer: &str,
        session_id: &str,
        error: &ManagerOpError,
    ) {
        ManagerRuntime::log_prompt_target_classification_skip(self, producer, session_id, error)
    }

    fn projects_consumer(&self) -> Arc<dyn ProjectsConsumer> {
        ManagerRuntime::projects_consumer(self)
    }

    fn resolve_role_material_for_dispatch(
        &self,
        role: &str,
        workload: &str,
        provider: &str,
        model_id: &str,
        variant: Option<&str>,
        tools: &[&str],
        project_root: &Path,
        correlation: &str,
        iq: u8,
        eq: u8,
    ) -> Result<crate::persona::role::RoleMaterial, ManagerOpError> {
        ManagerRuntime::resolve_role_material_for_dispatch(
            self,
            role,
            workload,
            provider,
            model_id,
            variant,
            tools,
            project_root,
            correlation,
            iq,
            eq,
        )
    }

    fn bootstrap_running_candidacy(&self, session_id: &str) {
        ManagerRuntime::bootstrap_running_candidacy(self, session_id)
    }

    fn resolve_harness_session(&self, session_id: &str) -> PinnedHarnessSession {
        ManagerRuntime::resolve_harness_session(self, session_id)
    }
}

#[async_trait::async_trait]
impl RunnerStatusPort for ManagerRuntime {
    fn forget_broca_step(&self, task_id: &str) {
        self.broca_run_steps
            .lock()
            .expect("Broca run-step cache poisoned")
            .remove(task_id);
        self.broca_model_content_persisted_at
            .lock()
            .expect("Broca model-content persistence cache poisoned")
            .remove(task_id);
    }

    fn forget_broca_status(&self, session_id: &str) {
        self.broca_run_status
            .lock()
            .expect("Broca status cache poisoned")
            .remove(session_id);
    }
    fn broca_step_for_task(
        &self,
        task_id: &str,
        run_id: Option<&str>,
    ) -> Option<crate::llm_runner_consumer::LlmRunnerStepStatus> {
        ManagerRuntime::broca_step_for_task(self, task_id, run_id)
    }

    fn cached_broca_status(
        &self,
        task: &ManagerTaskRecord,
        run: &crate::llm_runner_consumer::LlmRunnerRunState,
        session_id: &str,
        now: i64,
    ) -> Option<LlmRunnerStatusSnapshot> {
        self.cached_broca_status_for_run(task, run, session_id, now)
    }

    fn remember_broca_status(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) {
        ManagerRuntime::remember_broca_status(self, task, snapshot, now)
    }

    fn remember_broca_step(
        &self,
        task_id: &str,
        run_id: Option<&str>,
        state: Option<crate::llm_runner_consumer::LlmRunnerLineageRunState>,
        step: Option<crate::llm_runner_consumer::LlmRunnerStepStatus>,
    ) {
        ManagerRuntime::remember_broca_step(self, task_id, run_id, state, step)
    }

    fn drop_candidacy(&self, session_id: &str) {
        ManagerRuntime::drop_candidacy(self, session_id)
    }
}

#[async_trait::async_trait]
impl NoticePort for ManagerRuntime {
    fn ask_delivery_snapshot(
        &self,
        candidate: &AskRequest,
    ) -> Result<
        Option<(AskRequest, Option<prefrontal_core::ask::form::AskForm>)>,
        prefrontal_core::ask::store::AskStoreError,
    > {
        ManagerRuntime::ask_delivery_snapshot(self, candidate)
    }

    fn notify_display_projection_change(&self, session_id: &str) {
        ManagerRuntime::notify_display_projection_change(self, session_id)
    }

    async fn answer_tool_permission(
        &self,
        stamp: Option<&ScopeStamp>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        ManagerRuntime::answer_tool_permission(self, stamp, params).await
    }

    fn permission_ask_reminder_gate(
        &self,
        ask: &prefrontal_core::ask::types::AskRequest,
    ) -> PermissionReminderGate {
        ManagerRuntime::permission_ask_reminder_gate(self, ask)
    }

    fn withdraw_terminal_tool_permissions(
        &self,
        task_id: &str,
        terminal_at: Option<i64>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        ManagerRuntime::withdraw_terminal_tool_permissions(self, task_id, terminal_at)
    }

    fn try_lock_broca_ask_delivery(
        &self,
        request_id: &str,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.inbox.try_lock_broca_ask_delivery(request_id)
    }

    fn session_liveness_emitter(&self) -> Arc<SessionLivenessEmitter> {
        ManagerRuntime::session_liveness_emitter(self)
    }
}

#[async_trait::async_trait]
impl CampaignPort for ManagerRuntime {
    fn consult_is_paused(&self, id: &str) -> bool {
        self.campaign.consult_is_paused(self, id)
    }

    fn task_campaign(&self, id: &str) -> Result<Option<String>, ManagerOpError> {
        self.campaign.task_campaign(self, id)
    }

    fn account_for_interrupted_core_calls(
        &self,
        session: &str,
        calls: &[String],
        core_tool: &dyn Fn(&str) -> Option<String>,
    ) -> (Vec<String>, Vec<String>) {
        ManagerRuntime::account_for_interrupted_core_calls(self, session, calls, core_tool)
    }

    async fn spec_settle_outside_graph(
        &self,
        params: &Value,
        context: &prefrontal_core::work_graph::types::WorkSettlementContext,
        idempotency_key: String,
        expected_state_version: i64,
        unscored: bool,
    ) -> Result<Value, ManagerOpError> {
        self.campaign
            .spec_settle_outside_graph(
                self,
                params,
                context,
                idempotency_key,
                expected_state_version,
                unscored,
            )
            .await
    }

    async fn check_background_completion(
        &self,
        task: &ManagerTaskRecord,
        report: Option<String>,
    ) -> ContractCheck {
        ManagerRuntime::check_background_completion(self, task, report).await
    }

    fn scope_kill_intents(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<Vec<FinalizationIntentSpec>, ManagerOpError> {
        ManagerRuntime::scope_kill_intents(self, task)
    }

    async fn stop_cancelled_scope(
        self: Arc<Self>,
        task_id: &str,
        reply_budget_ms: u64,
    ) -> Result<bool, ManagerOpError> {
        ManagerRuntime::stop_cancelled_scope(&self, task_id, reply_budget_ms).await
    }

    fn pending_consult_clarification_task_view(
        &self,
        consult_id: &str,
    ) -> Result<Option<Value>, ManagerOpError> {
        self.campaign
            .pending_consult_clarification_task_view(self, consult_id)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn run_cancellation_observation_before_cas_hook(&self, id: &str) {
        run_cancellation_observation_before_cas_hook(self, id)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn run_settlement_after_claim_hook(&self, id: &str) {
        run_settlement_after_claim_hook(self, id)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn run_terminal_cascade_between_drain_and_clear_hook(&self) {
        run_terminal_cascade_between_drain_and_clear_hook(self)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn run_cancel_after_live_read_hook(&self, id: &str) {
        run_cancel_after_live_read_hook(self, id)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn run_settlement_before_claim_hook(&self, item: &str) {
        let hook = SETTLEMENT_BEFORE_CLAIM.with(|slot| slot.borrow_mut().take());
        if let Some(hook) = hook {
            hook(self, item);
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    // Lets a test insert a child after the cancel pass and before the conditional
    // clear, so the outbox is proven not to drop while a live child still exists.
    static TERMINAL_CASCADE_BETWEEN_DRAIN_AND_CLEAR: std::cell::Cell<Option<fn(&ManagerRuntime)>> =
        std::cell::Cell::new(None);
}

#[cfg(any(test, feature = "test-support"))]
pub fn set_terminal_cascade_between_drain_and_clear(hook: Option<fn(&ManagerRuntime)>) {
    TERMINAL_CASCADE_BETWEEN_DRAIN_AND_CLEAR.with(|cell| cell.set(hook));
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    // Lets a test land a worker's own completion after cancel read the task as live and
    // before cancel's terminal compare-and-set: the race a completing worker can win.
    static CANCEL_AFTER_LIVE_READ: std::cell::Cell<Option<fn(&ManagerRuntime, &str)>> =
        std::cell::Cell::new(None);
}

#[cfg(any(test, feature = "test-support"))]
pub fn set_cancel_after_live_read(hook: Option<fn(&ManagerRuntime, &str)>) {
    CANCEL_AFTER_LIVE_READ.with(|cell| cell.set(hook));
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    // Lets a test move the task's row version after the cancellation observation re-read
    // the terminal row and before its compare-and-set: a concurrent writer racing cancel.
    static CANCELLATION_OBSERVATION_BEFORE_CAS: std::cell::Cell<Option<fn(&ManagerRuntime, &str)>> =
        std::cell::Cell::new(None);
}

#[cfg(any(test, feature = "test-support"))]
pub fn set_cancellation_observation_before_cas(hook: Option<fn(&ManagerRuntime, &str)>) {
    CANCELLATION_OBSERVATION_BEFORE_CAS.with(|cell| cell.set(hook));
}

#[cfg(any(test, feature = "test-support"))]
fn run_cancellation_observation_before_cas_hook(runtime: &ManagerRuntime, task_id: &str) {
    CANCELLATION_OBSERVATION_BEFORE_CAS.with(|cell| {
        if let Some(hook) = cell.get() {
            hook(runtime, task_id);
        }
    });
}

#[cfg(any(test, feature = "test-support"))]
fn run_cancel_after_live_read_hook(runtime: &ManagerRuntime, task_id: &str) {
    CANCEL_AFTER_LIVE_READ.with(|cell| {
        if let Some(hook) = cell.get() {
            hook(runtime, task_id);
        }
    });
}

#[cfg(any(test, feature = "test-support"))]
fn run_terminal_cascade_between_drain_and_clear_hook(runtime: &ManagerRuntime) {
    TERMINAL_CASCADE_BETWEEN_DRAIN_AND_CLEAR.with(|cell| {
        if let Some(hook) = cell.get() {
            hook(runtime);
        }
    });
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub static SETTLEMENT_BEFORE_CLAIM: std::cell::RefCell<Option<Box<dyn FnOnce(&ManagerRuntime, &str)>>> = std::cell::RefCell::new(None);
    pub static SETTLEMENT_AFTER_CLAIM: std::cell::RefCell<Option<Box<dyn FnOnce(&ManagerRuntime, &str)>>> = std::cell::RefCell::new(None);
}

#[cfg(any(test, feature = "test-support"))]
fn run_settlement_after_claim_hook(runtime: &ManagerRuntime, item: &str) {
    let hook = SETTLEMENT_AFTER_CLAIM.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook(runtime, item);
    }
}
