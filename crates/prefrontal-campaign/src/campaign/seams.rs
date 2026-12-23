use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::{ConsultSnapshot, FenceOutcome, WriteOnceOutcome};
use prefrontal_core::work_graph::types::ENVIRONMENT_FAULT_REPROBE_MS;
use serde_json::Value;

use crate::gather_evidence::{
    runtime::consult_gather_registry_context, validation::EvidenceRuntimeError,
    ConsultGatherRegistryContext,
};
use prefrontal_base::clock::now_ms;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::schedule_driver_contract::{self, RecoveryRearmSite};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

use super::{CampaignEvidenceCx, CampaignService, OwnedCampaignCx};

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

impl crate::gather_evidence::GatherEvidenceConsultSeam for CampaignEvidenceCx<'_> {
    fn consult_gather_attempt_id(&self, session_id: &str) -> Option<String> {
        self.service
            .consult_gathers
            .lock()
            .expect("consult gather map poisoned")
            .get(session_id)
            .cloned()
    }

    fn consult_gather_context(
        &self,
        attempt_id: &str,
    ) -> Result<ConsultGatherRegistryContext, EvidenceRuntimeError> {
        let attempt = self
            .ports
            .store()
            .get_llm_attempt(attempt_id)
            .map_err(|error| EvidenceRuntimeError::Invalid(error.to_string()))?
            .ok_or_else(|| EvidenceRuntimeError::NoActiveGather(attempt_id.to_string()))?;
        consult_gather_registry_context(&attempt)
    }

    fn reject_consult_evidence_canary(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        now: i64,
    ) -> Result<u32, EvidenceRuntimeError> {
        self.ports
            .store()
            .observe_evidence_tool_call(attempt_id, tool_call_key, now)
            .map_err(|error| EvidenceRuntimeError::Invalid(error.to_string()))?;
        let _ =
            self.ports
                .store()
                .settle_evidence_tool_call(attempt_id, tool_call_key, "failed", now);
        Ok(1)
    }
}

impl crate::gather_evidence::GatherEvidenceEffectsSeam for CampaignEvidenceCx<'_> {
    fn observe_evidence_tool_call(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        now: i64,
    ) -> Result<(), EvidenceRuntimeError> {
        self.ports
            .store()
            .observe_evidence_tool_call(attempt_id, tool_call_key, now)
            .map(|_| ())
            .map_err(|error| EvidenceRuntimeError::Invalid(error.to_string()))
    }

    fn append_evidence_staging(
        &self,
        attempt_id: &str,
        staging_key: &str,
        unit_json: &str,
        now: i64,
    ) -> Result<crate::gather_evidence::GatherEvidenceStagingAppend, EvidenceRuntimeError> {
        match self
            .ports
            .store()
            .append_evidence_staging(attempt_id, staging_key, unit_json, now)
            .map_err(|error| EvidenceRuntimeError::Invalid(error.to_string()))?
        {
            FenceOutcome::Applied(WriteOnceOutcome::Inserted(row))
            | FenceOutcome::Applied(WriteOnceOutcome::ExistingIdentical(row))
            | FenceOutcome::Applied(WriteOnceOutcome::ExistingMismatch(row)) => Ok(
                crate::gather_evidence::GatherEvidenceStagingAppend::Stored {
                    staging_seq: row.staging_seq,
                },
            ),
            FenceOutcome::Lost => Ok(crate::gather_evidence::GatherEvidenceStagingAppend::Lost),
        }
    }

    fn settle_evidence_tool_call(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        state: &str,
        now: i64,
    ) -> Result<(), EvidenceRuntimeError> {
        self.ports
            .store()
            .settle_evidence_tool_call(attempt_id, tool_call_key, state, now)
            .map(|_| ())
            .map_err(|error| EvidenceRuntimeError::Invalid(error.to_string()))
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

impl crate::gather_evidence::GatherEvidenceCtx for CampaignEvidenceCx<'_> {}
