use prefrontal_core::consult::ConsultSnapshot;
use prefrontal_core::work_graph::types::ENVIRONMENT_FAULT_REPROBE_MS;
use serde_json::Value;

use prefrontal_base::clock::now_ms;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::schedule_driver_contract::{self, RecoveryRearmSite};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

use super::{CampaignService, OwnedCampaignCx};

impl crate::spec::SpecCtx for CampaignService {
    fn spec_dispatch_reprobe_delay_ms(&self) -> i64 {
        ENVIRONMENT_FAULT_REPROBE_MS
    }
}

impl crate::spec::SpecCommandSeam for OwnedCampaignCx {
    async fn refire_spec_command(&self, params: Value) -> Result<Value, ManagerOpError> {
        let params = serde_json::from_value(params).map_err(|error| {
            ManagerOpError::invalid(format!("invalid athena.consult params: {error}"))
        })?;
        self.service
            .spec_refire_command_seam(self.ports.clone_campaign_ports(), params)
            .await
    }
}

impl crate::spec::SpecPipelineSeam for OwnedCampaignCx {
    async fn drive_spec_clarify(&self, snapshot: &ConsultSnapshot) -> Result<bool, ManagerOpError> {
        self.service
            .spec_drive_clarify_seam(self.ports.as_ref(), snapshot)
            .await
    }

    async fn drive_spec_rounds_pending(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.service
            .spec_drive_rounds_pending_seam(self.ports.clone(), snapshot)
            .await
    }

    async fn drive_spec_fanout(&self, snapshot: &ConsultSnapshot) -> Result<bool, ManagerOpError> {
        self.service
            .spec_drive_fanout_seam(self.ports.clone(), snapshot)
            .await
    }

    async fn drive_spec_merge(&self, snapshot: &ConsultSnapshot) -> Result<bool, ManagerOpError> {
        self.service
            .spec_drive_merge_seam(self.ports.clone(), snapshot)
            .await
    }

    async fn drive_spec_synthesize(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.service
            .spec_drive_synthesize_seam(self.ports.clone(), snapshot)
            .await
    }

    async fn drive_spec_mint_pending(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.service
            .spec_drive_mint_pending_seam(self.ports.clone(), snapshot)
            .await
    }

    async fn drive_spec_mint(&self, snapshot: &ConsultSnapshot) -> Result<bool, ManagerOpError> {
        self.service
            .spec_drive_mint_seam(self.ports.clone(), snapshot)
            .await
    }

    async fn drive_spec_dispatch(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.service
            .spec_drive_dispatch_seam(self.ports.clone_campaign_ports(), snapshot)
            .await
    }
}

impl crate::spec::SpecRecoverySeam for OwnedCampaignCx {
    fn spec_recovery_now_ms(&self) -> i64 {
        now_ms()
    }

    fn run_spec_recovery_rows(
        &self,
        budget: schedule_driver_contract::RecoveryBudget,
    ) -> impl std::future::Future<Output = usize> + Send {
        let service = self.service.clone();
        let ports = self.ports.clone_campaign_ports();
        async move { service.run_spec_recovery_rows(ports, budget).await }
    }
}

impl crate::consult::ConsultDriveSeam for OwnedCampaignCx {
    async fn run_consult_drive_seam(&self, consult_id: String) {
        self.service
            .drive_consult(self.ports.clone_campaign_ports(), &consult_id)
            .await;
    }

    fn rearm_consult_recovery_after_drive(&self) {
        self.ports
            .rearm_recovery(RecoveryRearmSite::ConsultKickDrive);
    }
}

impl crate::consult::ConsultRecoverySeam for OwnedCampaignCx {
    fn consult_recovery_next_action_ms(&self) -> Option<i64> {
        match self
            .service
            .consult_owner_next_action_at(self.ports.as_ref())
        {
            Ok(value) => value,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult next-action read failed, falling back to the backstop: {error}"
                );
                None
            }
        }
    }

    fn consult_recovery_now_ms(&self) -> i64 {
        self.ports.recovery_clock().now_ms()
    }

    async fn run_consult_recovery_seam(
        &self,
        budget: schedule_driver_contract::RecoveryBudget,
    ) -> usize {
        self.service
            .run_consult_recovery_rows(self.ports.clone_campaign_ports(), budget)
            .await
    }
}
