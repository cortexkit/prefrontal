use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use prefrontal_core::consult::types::ConsultSnapshot;
use prefrontal_core::consult::{ConsultRecord, EvidenceDraft, LlmAttemptRecord, ResolvedRequest};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

use crate::consult::repository_session_error::RepositorySessionPayloadError;
use prefrontal_base::aft_direct::AftDirectError;
use prefrontal_base::checkouts::slots::CheckoutSlots;
use prefrontal_base::llm_runner_consumer::LlmRunnerConsumer;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::persona::wire::WireError;
use prefrontal_base::persona::{role::RoleMaterial, ToolCatalog};
use prefrontal_base::projects_consumer::{ProjectStampOutcome, ProjectsConsumer};
use prefrontal_base::room_service::RoomService;
use prefrontal_base::schedule_driver_contract::{RecoveryClock, RecoveryRearmSite};
use prefrontal_base::task_lifecycle::work_ports::{OwnedWorkCx, WorkCx, WorkPorts};

pub type CampaignPass<'a> = Pin<Box<dyn Future<Output = Result<Option<i64>, String>> + Send + 'a>>;

pub struct PanelistMaterial {
    pub role: RoleMaterial,
    /// Direct declarations to compare against the tools in the seat's previous session.
    pub tools: Vec<Value>,
    /// Catalog grants keyed by tool name. The declaration names the provider.
    pub grants: BTreeMap<String, CatalogPanelistGrant>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct CatalogPanelistGrant {
    pub preset: Option<String>,
    pub capability: String,
}

#[async_trait::async_trait]
pub trait CampaignPorts: Send + Sync {
    /// Snapshots the caller's runtime view without retaining its `Arc` allocation.
    fn clone_campaign_ports(&self) -> Arc<dyn CampaignPorts>;
    fn store(&self) -> &Arc<AlfonsoCoreStore>;
    fn recovery_clock(&self) -> &Arc<dyn RecoveryClock>;
    fn rooms(&self) -> &RoomService;
    fn checkout_slots(&self) -> &CheckoutSlots;

    fn rearm_recovery(&self, site: RecoveryRearmSite);
    async fn run_cadence_pass(
        &self,
        pass: &'static str,
        run: CampaignPass<'_>,
    ) -> Option<Result<Option<i64>, String>>;
    fn require_live_tool_catalog(&self, substrate: &str) -> Result<ToolCatalog, ManagerOpError>;
    async fn panelist_material(
        &self,
        consult: &ConsultRecord,
        provider: &str,
        model_id: &str,
        variant: Option<&str>,
        submit_tool: bool,
        harness: &str,
    ) -> Result<PanelistMaterial, WireError>;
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
    ) -> Result<RoleMaterial, ManagerOpError>;
    fn resolve_role_material_for_dispatch_with_submit_tool(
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
        submit_tool: bool,
    ) -> Result<RoleMaterial, ManagerOpError>;
    fn projects_consumer(&self) -> Arc<dyn ProjectsConsumer>;
    async fn stamp_provider_identity(
        &self,
        origin_dir: &str,
    ) -> Result<ProjectStampOutcome, ManagerOpError>;
    /// Whether the service lists a module that isn't CortexKit's own and that the
    /// person allowed in their chats.
    async fn allows_modules_in_chats(&self) -> Result<bool, ManagerOpError>;
    async fn repository_session_payload(
        &self,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        frozen: &str,
    ) -> Result<String, RepositorySessionPayloadError>;
    async fn execute_deterministic_request(
        &self,
        snapshot: &ConsultSnapshot,
        request: &ResolvedRequest,
        root: &Path,
    ) -> Result<Vec<EvidenceDraft>, AftDirectError>;
    async fn launch(self: Arc<Self>, params: Value) -> Result<Value, ManagerOpError>;
    fn work_context(&self) -> WorkCx<'_>;
    fn owned_work_context(self: Arc<Self>) -> OwnedWorkCx;
    fn owned_work_ports(self: Arc<Self>) -> Arc<dyn WorkPorts>;
}
