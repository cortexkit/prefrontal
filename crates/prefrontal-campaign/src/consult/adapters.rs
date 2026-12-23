use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core::consult::evidence_record_to_unit;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{
    ConsultSnapshot, FenceOutcome, LlmAttemptRecord, WriteOnceOutcome,
};

use crate::campaign::{CampaignPorts, CampaignService};
use crate::consult::service_items::consult_attempt_session_bind;
use crate::gather_evidence::snippet::snippet_truncation;
use crate::gather_evidence::validation::{final_omission_draft, EvidenceRuntimeError};
use crate::gather_evidence::{prepare_consult_evidence_drafts, ConsultGatherRegistryContext};
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::schedule_driver_contract;
use prefrontal_core::evidence::types::{EvidenceUnitDraft, OmissionWhy};

use crate::gather_evidence::runtime::remaining_evidence_package_tokens;

impl CampaignService {
    pub fn stage_consult_evidence_draft(
        &self,
        ports: &dyn CampaignPorts,
        attempt_id: &str,
        tool_call_key: &str,
        context: &ConsultGatherRegistryContext,
        draft: EvidenceUnitDraft,
        now: i64,
    ) -> Result<String, EvidenceRuntimeError> {
        ports
            .store()
            .observe_evidence_tool_call(attempt_id, tool_call_key, now)
            .map_err(|error| EvidenceRuntimeError::Invalid(error.to_string()))?;
        let prepared = prepare_consult_evidence_drafts(context, draft);
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                let _ = ports.store().settle_evidence_tool_call(
                    attempt_id,
                    tool_call_key,
                    "failed",
                    now,
                );
                return Err(error);
            }
        };
        let truncation_omission = snippet_truncation(prepared.iter().map(|(draft, _)| draft))
            .map(|(path, start_line, end_line, marker)| {
                let mut omission = final_omission_draft(
                    context.git_head.as_deref().unwrap_or_default(),
                    format!("read snippet {path}:{start_line}-{end_line}"),
                    OmissionWhy::Budget,
                    marker,
                );
                if let Some(head) = context.git_head.as_deref() {
                    omission.fill_derived_fields(head);
                }
                serde_json::to_string(&omission).map_err(|error| error.to_string())
            })
            .transpose()
            .map_err(EvidenceRuntimeError::Invalid)?;
        let mut first_row = None;
        for (index, (_, unit_json)) in prepared.iter().enumerate() {
            let staging_key = if index == 0 {
                tool_call_key.to_string()
            } else {
                format!("{tool_call_key}:split-{index}")
            };
            let appended = ports
                .store()
                .append_evidence_staging(attempt_id, &staging_key, unit_json, now)
                .map_err(|error| EvidenceRuntimeError::Invalid(error.to_string()))?;
            match appended {
                FenceOutcome::Applied(WriteOnceOutcome::Inserted(row))
                | FenceOutcome::Applied(WriteOnceOutcome::ExistingIdentical(row))
                | FenceOutcome::Applied(WriteOnceOutcome::ExistingMismatch(row)) => {
                    if first_row.is_none() {
                        first_row = Some(row);
                    }
                }
                FenceOutcome::Lost => {
                    return Err(EvidenceRuntimeError::Invalid(
                        "consult gather no longer accepts evidence for this attempt".to_string(),
                    ));
                }
            }
        }
        let _ =
            ports
                .store()
                .settle_evidence_tool_call(attempt_id, tool_call_key, "completed", now);
        if let Some(omission_json) = truncation_omission {
            ports
                .store()
                .append_evidence_staging(
                    attempt_id,
                    &format!("{tool_call_key}:truncation"),
                    &omission_json,
                    now,
                )
                .map_err(|error| EvidenceRuntimeError::Invalid(error.to_string()))?;
        }
        let row = first_row.expect("prepared evidence always yields one staging row");
        Ok(format!("staging-{}", row.staging_seq))
    }

    pub async fn drive_consult(&self, ports: Arc<dyn CampaignPorts>, consult_id: &str) {
        self.consult_runtime_drive_consult(ports.clone(), consult_id)
            .await
    }

    pub async fn drive_consult_classify(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.consult_runtime_drive_consult_classify(ports.clone(), snapshot)
            .await
    }

    pub async fn drive_consult_fanout(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.consult_runtime_drive_consult_fanout(ports.clone(), snapshot)
            .await
    }

    pub fn remaining_consult_package_budget(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        evidence_root: &Path,
    ) -> Result<usize, ManagerOpError> {
        let Some(max_package_tokens) = self
            .frozen_panel_package_ceiling(ports, snapshot)?
            .map(|ceiling| ceiling.tokens)
        else {
            return Ok(usize::MAX);
        };
        self.remaining_consult_package_budget_at_ceiling(
            ports,
            snapshot,
            evidence_root,
            max_package_tokens,
        )
    }

    pub(crate) fn remaining_consult_package_budget_at_ceiling(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        evidence_root: &Path,
        max_package_tokens: usize,
    ) -> Result<usize, ManagerOpError> {
        let records = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(|error| ManagerOpError::store(error))?;
        let units = records
            .iter()
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ManagerOpError::corrupt)?;
        Ok(remaining_evidence_package_tokens(
            max_package_tokens,
            &snapshot.consult,
            &units,
            evidence_root,
        ))
    }

    pub async fn drive_consult_synthesize(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.consult_runtime_drive_consult_synthesize(ports.clone(), snapshot)
            .await
    }

    pub async fn canceling_orphan_has_live_run(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> Result<(bool, Option<i64>), String> {
        let Some(consult) = ports
            .store()
            .get_consult(&attempt.consult_id)
            .map_err(|error| format!("canceling consult read failed: {error}"))?
        else {
            return Ok((false, None));
        };
        // The scripted substrate the consult tests drive: the script's lineage
        // state stands in for the run index and the status read.
        #[cfg(any(test, feature = "test-support"))]
        if prefrontal_base::test_mode::active() {
            if let Some(script) = self
                .consult_probe_script
                .lock()
                .expect("consult probe script poisoned")
                .clone()
            {
                if script.read.lineage_state.last_run_id.is_none() {
                    return Ok((false, None));
                }
                return Ok(script.status.orphan_live_run_hold(now));
            }
        }
        let consumer = self
            .work
            .llm_runner_consumer_for_placement(&Self::consult_worker_placement(attempt))
            .await
            .map_err(|error| format!("canceling run consumer unavailable: {}", error.message))?;
        let root = consult_attempt_session_bind(attempt, &consult.caller_directory);
        // A missing receipt is recovered by send id; a session's newest run
        // may belong to another round and is not this attempt's liveness proof.
        let status = tokio::time::timeout(
            Duration::from_secs(10),
            self.consult_send_status(ports, &root, Some(consumer.as_ref()), None, attempt),
        )
        .await
        .map_err(|_| "canceling run status timed out".to_string())?
        .map_err(|error| format!("canceling run status failed: {error}"))?;
        Ok(status.orphan_live_run_hold(now))
    }

    /// Process due consult attempts and the cancellation grace sweep for terminal consult rows.
    pub async fn run_consult_recovery_rows(
        &self,
        ports: Arc<dyn CampaignPorts>,
        budget: schedule_driver_contract::RecoveryBudget,
    ) -> usize {
        self.consult_runtime_run_consult_recovery_rows(ports.clone(), budget)
            .await
    }

    pub async fn drive_due_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) {
        self.consult_runtime_drive_due_consult_attempt(ports.clone(), attempt, now)
            .await
    }

    pub async fn drive_canceling_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        self.consult_runtime_drive_canceling_consult_attempt(ports.clone(), attempt, now)
            .await
    }
}

impl CampaignService {
    pub fn consult_list_query_seam(
        &self,
        ports: &dyn CampaignPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.consult_runtime_consult_list_query_seam(ports, params)
    }

    pub fn consult_get_query_seam(
        &self,
        ports: &dyn CampaignPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.consult_runtime_consult_get_query_seam(ports, params)
    }
}

use serde_json::Value;
