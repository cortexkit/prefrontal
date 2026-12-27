use super::*;
#[cfg(any(test, feature = "test-support"))]
use crate::campaign::OwnedCampaignCx;
use crate::campaign::{CampaignPass, CampaignPorts, PanelistMaterial};
use crate::persona::{role::RoleMaterial, ToolCatalog};
use crate::task_lifecycle::work_ports::WorkPorts;
use prefrontal_base::checkouts::slots::CheckoutSlots;

mod panelist_role;

impl ManagerRuntime {
    pub fn campaign(&self) -> &CampaignService {
        &self.campaign
    }

    pub fn campaign_ports(&self) -> &dyn CampaignPorts {
        self
    }

    pub fn owned_campaign_ports(self: &Arc<Self>) -> Arc<dyn CampaignPorts> {
        self.clone()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn owned_campaign_context(self: &Arc<Self>) -> OwnedCampaignCx {
        OwnedCampaignCx {
            service: Arc::clone(&self.campaign),
            ports: self.owned_campaign_ports(),
        }
    }
}

#[async_trait::async_trait]
impl CampaignPorts for ManagerRuntime {
    fn clone_campaign_ports(&self) -> Arc<dyn CampaignPorts> {
        Arc::new(self.clone())
    }

    fn store(&self) -> &Arc<AlfonsoCoreStore> {
        &self.store
    }

    fn recovery_clock(&self) -> &Arc<dyn schedule_driver_contract::RecoveryClock> {
        &self.shared_ctx.clock
    }

    fn rooms(&self) -> &RoomService {
        &self.rooms
    }

    fn checkout_slots(&self) -> &CheckoutSlots {
        self.checkouts.slots()
    }

    fn rearm_recovery(&self, site: RecoveryRearmSite) {
        ManagerRuntime::rearm_recovery(self, site);
    }

    async fn run_cadence_pass(
        &self,
        pass: &'static str,
        run: CampaignPass<'_>,
    ) -> Option<Result<Option<i64>, String>> {
        ManagerRuntime::run_cadence_pass(self, pass, run).await
    }

    fn require_live_tool_catalog(&self, substrate: &str) -> Result<ToolCatalog, ManagerOpError> {
        ManagerRuntime::require_live_tool_catalog(self, substrate)
    }

    async fn panelist_material(
        &self,
        consult: &prefrontal_core::consult::ConsultRecord,
        provider: &str,
        model_id: &str,
        variant: Option<&str>,
        submit_tool: bool,
        harness: &str,
    ) -> Result<PanelistMaterial, crate::persona::wire::WireError> {
        self.resolve_panelist_material(consult, provider, model_id, variant, submit_tool, harness)
            .await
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
    ) -> Result<RoleMaterial, ManagerOpError> {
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
    ) -> Result<RoleMaterial, ManagerOpError> {
        ManagerRuntime::resolve_role_material_for_dispatch_with_submit_tool(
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
            submit_tool,
        )
    }

    fn projects_consumer(&self) -> Arc<dyn ProjectsConsumer> {
        ManagerRuntime::projects_consumer(self)
    }

    async fn stamp_provider_identity(
        &self,
        origin_dir: &str,
    ) -> Result<ProjectStampOutcome, ManagerOpError> {
        ManagerRuntime::stamp_provider_identity(self, origin_dir).await
    }

    async fn allows_modules_in_chats(&self) -> Result<bool, ManagerOpError> {
        let allowed = crate::fetch_plan::module_hooks::policy::read_allowed(
            &self.store,
            &self.core_ctx.connection_file,
        );
        Ok(allowed.await?.is_some())
    }

    async fn repository_session_payload(
        &self,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        frozen: &str,
    ) -> Result<String, RepositorySessionPayloadError> {
        ManagerRuntime::repository_session_payload(self, root, consumer, attempt, frozen).await
    }

    async fn execute_deterministic_request(
        &self,
        snapshot: &ConsultSnapshot,
        request: &ResolvedRequest,
        root: &Path,
    ) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, AftDirectError> {
        ManagerRuntime::execute_deterministic_request(self, snapshot, request, root).await
    }

    async fn launch(self: Arc<Self>, params: Value) -> Result<Value, ManagerOpError> {
        ManagerRuntime::launch(&self, params).await
    }

    fn work_context(&self) -> WorkCx<'_> {
        ManagerRuntime::work_context(self)
    }

    fn owned_work_context(self: Arc<Self>) -> OwnedWorkCx {
        ManagerRuntime::owned_work_context(&self)
    }

    fn owned_work_ports(self: Arc<Self>) -> Arc<dyn WorkPorts> {
        ManagerRuntime::owned_work_ports(&self)
    }
}
