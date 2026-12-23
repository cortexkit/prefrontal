use crate::attachments::PinnedHarnessSession;
use crate::projects_consumer::SessionLivenessEmitter;
use crate::worker_liveness::service_items::WorkerLivenessConfig;
use std::sync::Mutex;

use std::{future::Future, path::Path, sync::Arc, time::Instant};

use async_trait::async_trait;
use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::effects::{dispatch::DispatchOutcome, types::EffectIntent, ReconcileBackoff};
use prefrontal_core::manager::{
    canonical::CanonicalEvent,
    task_record::{FinalizationIntentSpec, ManagerTaskRecord},
};
use serde_json::Value;
use subc_protocol::scope::ScopeStamp;

use crate::effect_dispatch::EffectDispatchInput;
use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
use crate::op_error::ManagerOpError;
use crate::projects_consumer::ProjectsConsumer;
use crate::session_notice::permission_gate::PermissionReminderGate;

use crate::task_lifecycle::work_prompt_items::ContractCheck;
use crate::task_lifecycle::work_service::WorkService;
use crate::worktree_runtime::service_items::WorktreeOpGuard;
use crate::worktree_runtime::service_items::WorktreePreparation;
use crate::worktree_runtime::service_items::{WorktreeMaterialization, WorktreeMaterializeError};
use crate::worktree_runtime::WorktreeReadinessMode;

/// Pairs work state with the caller's runtime dependencies. A runtime view lends
/// its own ports so that work uses the same store and config as the caller.
pub struct WorkCx<'a> {
    pub work: &'a WorkService,
    pub ports: &'a dyn WorkPorts,
}

/// An owned set of ports for work that may outlive its caller.
pub struct OwnedWorkCx {
    pub ports: Arc<dyn WorkPorts>,
}

pub trait WorkPorts:
    WorktreePort + EffectPort + PromptContextPort + RunnerStatusPort + NoticePort + CampaignPort
{
}
impl<
        T: WorktreePort
            + EffectPort
            + PromptContextPort
            + RunnerStatusPort
            + NoticePort
            + CampaignPort,
    > WorkPorts for T
{
}

#[async_trait]
pub trait WorktreePort: Send + Sync {
    async fn ensure_worktree_ready(
        &self,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> bool;
    async fn ensure_worktree_ready_detail(
        &self,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> Option<String>;
    async fn ensure_worktree_ready_detail_held(
        &self,
        task: &ManagerTaskRecord,
        guard: &WorktreeOpGuard,
        mode: WorktreeReadinessMode,
    ) -> Option<String>;
    async fn materialize_pending_worktree(
        &self,
        task_id: &str,
    ) -> Result<WorktreeMaterialization, WorktreeMaterializeError>;
    fn schedule_finalized_cancel_worktree_cleanup(
        &self,
        task_id: &str,
        known_abort_intent_ids: Option<&[String]>,
    ) -> bool;
    fn schedule_terminal_worktree_cache_purge(&self, task_id: &str);
    fn schedule_worktree_removal(
        &self,
        task_id: &str,
        wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64,
        delete_branch: bool,
        reason: &'static str,
    );
    fn forget_worktree_preparation(&self, task_id: &str);
    fn note_worktree_preparation_ready(&self, task_id: &str, now: i64);
    fn note_worktree_preparation_started(&self, task_id: &str, now: i64);
    async fn wait_for_worktree_op(
        &self,
        task_id: &str,
        deadline: Instant,
    ) -> Result<WorktreeOpGuard, String>;
    async fn wait_for_named_worktree_op(
        &self,
        task_id: &str,
        deadline: Instant,
        operation: &'static str,
    ) -> Result<WorktreeOpGuard, String> {
        crate::worktree_runtime::service_items::wait_for_worktree_slot(
            deadline,
            || self.claim_named_worktree_op_slot(task_id, operation),
            || self.worktree_op_busy_reason(task_id),
        )
        .await
    }
    fn worktree_op_busy_reason(&self, task_id: &str) -> String;
    fn worktree_op_in_flight(&self, task_id: &str) -> bool;
    fn worktree_preparation(&self, task_id: &str) -> Option<WorktreePreparation>;
    fn claim_named_worktree_op_slot(
        &self,
        task_id: &str,
        reason: &'static str,
    ) -> Option<WorktreeOpGuard>;
}

#[async_trait]
pub trait EffectPort: Send + Sync {
    async fn dispatch_effect(
        &self,
        provider_id: &str,
        input: EffectDispatchInput,
    ) -> Result<DispatchOutcome, ManagerOpError>;
    async fn dispatch_effect_explicit(
        &self,
        provider_id: &str,
        input: EffectDispatchInput,
    ) -> Result<DispatchOutcome, ManagerOpError>;
    async fn dispatch_recorded_intent_by_owner(&self, intent: &EffectIntent);
    async fn dispatch_recorded_substrate_intent(&self, intent: &EffectIntent);
    /// Re-arm completed-delivery backfill for `task_id`, whose new result can lack a
    /// tagged delivery.
    fn mark_completed_delivery_backfill_due(&self, task_id: &str);
    fn observe_harness_canonical(&self, event: &CanonicalEvent);
    async fn prompt_op(self: Arc<Self>, params: Value) -> Result<Value, ManagerOpError>;
    fn reconcile_substrate_intent<'a>(
        &'a self,
        intent: &'a EffectIntent,
        now: i64,
        backoff: &'a ReconcileBackoff,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

    fn work_surface_op(&self, method: &str, params: Value) -> Result<Value, ManagerOpError>;

    fn ensure_task_lifecycle_subscription(&self, session_id: &str);
    fn clone_work_ports(&self) -> Arc<dyn WorkPorts>;
    fn launch_reply_budget_ms(&self) -> u64;
    fn unbound_launch_timeout_ms(&self) -> &std::sync::atomic::AtomicI64;
    #[cfg(any(test, feature = "test-support"))]
    fn llm_runner_resend_log(
        &self,
    ) -> &Mutex<Option<Vec<crate::llm_runner_consumer::RecordedSend>>>;
}

#[async_trait]
pub trait PromptContextPort: Send + Sync {
    fn work_show_reader(&self) -> Result<(Arc<WorkService>, Arc<dyn WorkPorts>), ManagerOpError>;
    async fn read_work_transcript(&self, params: Value) -> Result<Value, ManagerOpError>;

    fn apply_project_core_config(&self, root: &Path);
    fn apply_worker_prompt_context(
        &self,
        effect_type: &str,
        payload: &mut Value,
    ) -> Result<(), crate::effect_dispatch::DispatchError>;
    fn classify_prompt_target(
        &self,
        session_id: &str,
        durable_task: Option<&ManagerTaskRecord>,
    ) -> Result<(bool, &'static str), ManagerOpError>;
    fn launch_hold_since(&self) -> Option<String>;
    fn log_prompt_target_classification_skip(
        &self,
        producer: &str,
        session_id: &str,
        error: &ManagerOpError,
    );
    fn projects_consumer(&self) -> Arc<dyn ProjectsConsumer>;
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
    ) -> Result<crate::persona::role::RoleMaterial, ManagerOpError>;
    fn bootstrap_running_candidacy(&self, session_id: &str);

    fn resolve_harness_session(&self, session_id: &str) -> PinnedHarnessSession;
}

#[async_trait]
pub trait RunnerStatusPort: Send + Sync {
    fn forget_broca_status(&self, session_id: &str);
    fn forget_broca_step(&self, task_id: &str);
    fn broca_step_for_task(
        &self,
        task_id: &str,
        run_id: Option<&str>,
    ) -> Option<crate::llm_runner_consumer::LlmRunnerStepStatus>;
    fn cached_broca_status(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
        now: i64,
    ) -> Option<LlmRunnerStatusSnapshot>;
    fn remember_broca_status(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    );
    fn remember_broca_step(
        &self,
        task_id: &str,
        run_id: Option<&str>,
        state: Option<crate::llm_runner_consumer::LlmRunnerLineageRunState>,
        step: Option<crate::llm_runner_consumer::LlmRunnerStepStatus>,
    );

    fn drop_candidacy(&self, session_id: &str);

    fn worker_liveness_config(&self) -> &Mutex<WorkerLivenessConfig>;
}

#[async_trait]
pub trait NoticePort: Send + Sync {
    fn ask_delivery_snapshot(
        &self,
        candidate: &AskRequest,
    ) -> Result<
        Option<(AskRequest, Option<prefrontal_core::ask::form::AskForm>)>,
        prefrontal_core::ask::store::AskStoreError,
    >;
    fn notify_display_projection_change(&self, session_id: &str);
    async fn answer_tool_permission(
        &self,
        stamp: Option<&ScopeStamp>,
        params: Value,
    ) -> Result<Value, ManagerOpError>;
    fn permission_ask_reminder_gate(
        &self,
        ask: &prefrontal_core::ask::types::AskRequest,
    ) -> PermissionReminderGate;
    fn withdraw_terminal_tool_permissions(
        &self,
        task_id: &str,
    ) -> Option<tokio::task::JoinHandle<()>>;
    fn try_lock_broca_ask_delivery(
        &self,
        request_id: &str,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>>;

    fn session_liveness_emitter(&self) -> Arc<SessionLivenessEmitter>;
}

#[async_trait]
pub trait CampaignPort: Send + Sync {
    fn consult_is_paused(&self, id: &str) -> bool;
    fn task_campaign(&self, id: &str) -> Result<Option<String>, ManagerOpError>;
    fn account_for_interrupted_core_calls(
        &self,
        session: &str,
        calls: &[String],
        core_tool: &dyn Fn(&str) -> Option<String>,
    ) -> (Vec<String>, Vec<String>);
    async fn spec_settle_outside_graph(
        &self,
        params: &Value,
        context: &prefrontal_core::work_graph::types::WorkSettlementContext,
        idempotency_key: String,
        expected_state_version: i64,
        unscored: bool,
    ) -> Result<Value, ManagerOpError>;
    async fn check_background_completion(
        &self,
        task: &ManagerTaskRecord,
        report: Option<String>,
    ) -> ContractCheck;
    fn scope_kill_intents(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<Vec<FinalizationIntentSpec>, ManagerOpError>;
    async fn stop_cancelled_scope(
        self: Arc<Self>,
        task_id: &str,
        reply_budget_ms: u64,
    ) -> Result<bool, ManagerOpError>;

    fn kick_consult(&self, consult_id: String);
    fn pending_consult_clarification_task_view(
        &self,
        consult_id: &str,
    ) -> Result<Option<Value>, ManagerOpError>;

    #[cfg(any(test, feature = "test-support"))]
    fn run_cancellation_observation_before_cas_hook(&self, id: &str);
    #[cfg(any(test, feature = "test-support"))]
    fn run_settlement_after_claim_hook(&self, id: &str);
    #[cfg(any(test, feature = "test-support"))]
    fn run_terminal_cascade_between_drain_and_clear_hook(&self);
    #[cfg(any(test, feature = "test-support"))]
    fn run_cancel_after_live_read_hook(&self, id: &str);
    #[cfg(any(test, feature = "test-support"))]
    fn run_settlement_before_claim_hook(&self, item: &str);
}
