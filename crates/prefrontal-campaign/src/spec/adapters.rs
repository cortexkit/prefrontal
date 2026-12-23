use std::sync::Arc;

use prefrontal_core::consult::types::ConsultSnapshot;
use serde_json::Value;

use crate::campaign::{CampaignPorts, CampaignService, OwnedCampaignCx};
use crate::consult::runtime::AthenaConsultParams;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::schedule_driver_contract;

impl CampaignService {
    /// Assemble a terminal or owner-released parked campaign's stored round fold into
    /// a fresh draft, then hand it back to the ordinary Athena spec fire path.
    pub async fn spec_refire_command_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: AthenaConsultParams,
    ) -> Result<Value, ManagerOpError> {
        self.spec_runtime_spec_refire_command_seam(ports.clone(), params)
            .await
    }

    pub async fn spec_drive_clarify_seam(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.spec_runtime_spec_drive_clarify_seam(ports, snapshot)
            .await
    }

    pub async fn spec_drive_rounds_pending_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.spec_runtime_spec_drive_rounds_pending_seam(ports.clone(), snapshot)
            .await
    }

    pub async fn spec_drive_fanout_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.spec_runtime_spec_drive_fanout_seam(ports.clone(), snapshot)
            .await
    }

    pub async fn spec_drive_merge_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.spec_runtime_spec_drive_merge_seam(ports.clone(), snapshot)
            .await
    }

    pub async fn spec_drive_synthesize_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.spec_runtime_spec_drive_synthesize_seam(ports.clone(), snapshot)
            .await
    }

    pub async fn spec_drive_mint_pending_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.spec_runtime_spec_drive_mint_pending_seam(ports.clone(), snapshot)
            .await
    }

    pub async fn spec_drive_mint_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.spec_runtime_spec_drive_mint_seam(ports.clone(), snapshot)
            .await
    }

    pub async fn spec_drive_dispatch_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.spec_runtime_spec_drive_dispatch_seam(ports.clone(), snapshot)
            .await
    }

    /// Stable composition-root recovery port for tests and the cadence scheduler.
    /// The private Spec driver owns the bounded invocation contract.
    pub async fn run_spec_recovery(
        &self,
        ports: Arc<dyn CampaignPorts>,
    ) -> (schedule_driver_contract::RecoveryPassResult, usize) {
        use schedule_driver_contract::DomainDriver;

        let budget = schedule_driver_contract::RecoveryBudget::new(
            std::num::NonZeroUsize::new(8).expect("spec recovery budget is non-zero"),
        );
        let mut driver = self
            .spec
            .recovery_driver(Arc::new(OwnedCampaignCx::new(self, ports)));
        let result = driver.run_recovery_pass(budget).await;
        (result, driver.take_processed())
    }

    /// Process only spec-owned deferred dispatch and dead-graph rows. The two
    /// bounded subpasses share one work-item budget, so one cannot hide an
    /// unbounded inner loop behind the other.
    pub async fn run_spec_recovery_rows(
        &self,
        ports: Arc<dyn CampaignPorts>,
        budget: schedule_driver_contract::RecoveryBudget,
    ) -> usize {
        self.spec_runtime_run_spec_recovery_rows(ports.clone(), budget)
            .await
    }
}

impl CampaignService {
    /// `athena.spec_status`: the joined spec-campaign projection for the Swift
    /// app's workflow view. Read-only: plain store reads, no lease takes, no
    /// health-snapshot wiring. The wire shape is FROZEN in
    /// `.cortexkit/prefrontal/plans/spec-status-wire-fixtures-v1.json`; the rules
    /// recap: camelCase field names; `slices[]` in LADDER ORDER by slice ordinal
    /// (s1, s2, ... s10 after s9); `dispatch` is null until a manager_task row
    /// exists for the slice's dispatch intent; `scores` are null while running
    /// and come from the finalize evaluation row otherwise; `failureReason` is
    /// present ONLY for rejected|cancelled|error (sourced from finalize-reject
    /// notes first line, cancel reason, or task last_error); `updatedAtMs`
    /// (consult) = max(consult row update, newest slice update).
    pub fn spec_status_query_seam(
        &self,
        ports: &dyn CampaignPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.spec_runtime_spec_status_query_seam(ports, params)
    }
}
