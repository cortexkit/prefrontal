//! Gather/evidence command entry points.

use prefrontal_core::evidence::types::{EvidenceUnit, EvidenceUnitDraft, OmissionWhy};

use crate::gather_evidence::validation::{final_omission_draft, EvidenceRuntimeError};
use prefrontal_base::clock::now_ms;

use super::{
    prepare_consult_evidence_drafts, ConsultGatherRegistryContext, GatherEvidence,
    GatherEvidenceConsultSeam, GatherEvidenceEffectsSeam, GatherEvidenceStagingAppend,
};

impl GatherEvidence {
    pub fn open_for_session(
        &self,
        session_id: impl Into<String>,
        gather_id: impl Into<String>,
        git_head: Option<String>,
        allowed_source_tools: Option<std::collections::BTreeSet<String>>,
        gather_root: Option<std::path::PathBuf>,
    ) -> Result<(), EvidenceRuntimeError> {
        self.open_with_budget(
            session_id,
            gather_id,
            git_head,
            allowed_source_tools,
            gather_root,
            None,
        )
    }

    pub fn open_with_budget(
        &self,
        session_id: impl Into<String>,
        gather_id: impl Into<String>,
        git_head: Option<String>,
        allowed_source_tools: Option<std::collections::BTreeSet<String>>,
        gather_root: Option<std::path::PathBuf>,
        max_package_tokens: Option<usize>,
    ) -> Result<(), EvidenceRuntimeError> {
        self.open_active_gather(
            session_id,
            gather_id,
            git_head,
            allowed_source_tools,
            gather_root,
            max_package_tokens,
        )
    }

    pub fn close_for_session(&self, session_id: &str) -> Option<super::ClosedEvidenceGather> {
        self.close_active_gather(session_id)
    }

    pub fn reject_canary_for_tool_call<C>(
        &self,
        context: &C,
        session_id: &str,
        tool_call_key: Option<&str>,
    ) -> Result<u32, EvidenceRuntimeError>
    where
        C: GatherEvidenceConsultSeam,
    {
        if let Some(attempt_id) = context.consult_gather_attempt_id(session_id) {
            let tool_call_key = tool_call_key.ok_or_else(|| {
                EvidenceRuntimeError::Invalid(
                    "consult record_evidence canary requires the substrate tool-call id"
                        .to_string(),
                )
            })?;
            return context.reject_consult_evidence_canary(&attempt_id, tool_call_key, now_ms());
        }
        self.reject_active_gather_canary(session_id)
    }

    pub fn record_for_session(
        &self,
        session_id: &str,
        draft: EvidenceUnitDraft,
    ) -> Result<EvidenceUnit, EvidenceRuntimeError> {
        self.submit_active_evidence(session_id, draft)
    }

    pub fn record_for_tool_call<C>(
        &self,
        context: &C,
        session_id: &str,
        tool_call_key: Option<&str>,
        draft: EvidenceUnitDraft,
    ) -> Result<String, EvidenceRuntimeError>
    where
        C: GatherEvidenceConsultSeam + GatherEvidenceEffectsSeam,
    {
        let Some(attempt_id) = context.consult_gather_attempt_id(session_id) else {
            return self
                .record_for_session(session_id, draft)
                .map(|unit| unit.id);
        };
        let tool_call_key = tool_call_key.ok_or_else(|| {
            EvidenceRuntimeError::Invalid(
                "consult record_evidence requires the substrate tool-call id".to_string(),
            )
        })?;
        let registry_context = context.consult_gather_context(&attempt_id)?;
        self.stage_consult_evidence(
            context,
            &attempt_id,
            tool_call_key,
            &registry_context,
            draft,
            now_ms(),
        )
    }

    /// Preserve the durable consult evidence transition order while keeping its
    /// validation, split-key generation, and result selection inside this domain.
    pub fn stage_consult_evidence<C>(
        &self,
        context: &C,
        attempt_id: &str,
        tool_call_key: &str,
        registry_context: &ConsultGatherRegistryContext,
        draft: EvidenceUnitDraft,
        now: i64,
    ) -> Result<String, EvidenceRuntimeError>
    where
        C: GatherEvidenceEffectsSeam,
    {
        context.observe_evidence_tool_call(attempt_id, tool_call_key, now)?;
        let prepared = match prepare_consult_evidence_drafts(registry_context, draft) {
            Ok(prepared) => prepared,
            Err(error) => {
                let _ = context.settle_evidence_tool_call(attempt_id, tool_call_key, "failed", now);
                return Err(error);
            }
        };
        let truncation_omission = crate::gather_evidence::snippet::snippet_truncation(
            prepared.iter().map(|(draft, _)| draft),
        )
        .map(|(path, start_line, end_line, marker)| {
            let mut omission = final_omission_draft(
                registry_context.git_head.as_deref().unwrap_or_default(),
                format!("read snippet {path}:{start_line}-{end_line}"),
                OmissionWhy::Budget,
                marker,
            );
            if let Some(head) = registry_context.git_head.as_deref() {
                omission.fill_derived_fields(head);
            }
            serde_json::to_string(&omission).map_err(|error| error.to_string())
        })
        .transpose()
        .map_err(EvidenceRuntimeError::Invalid)?;

        let mut first_staging_seq = None;
        for (index, (_, unit_json)) in prepared.iter().enumerate() {
            let staging_key = if index == 0 {
                tool_call_key.to_string()
            } else {
                format!("{tool_call_key}:split-{index}")
            };
            match context.append_evidence_staging(attempt_id, &staging_key, unit_json, now)? {
                GatherEvidenceStagingAppend::Stored { staging_seq } => {
                    first_staging_seq.get_or_insert(staging_seq);
                }
                GatherEvidenceStagingAppend::Lost => {
                    return Err(EvidenceRuntimeError::Invalid(
                        "consult gather no longer accepts evidence for this attempt".to_string(),
                    ));
                }
            }
        }
        let _ = context.settle_evidence_tool_call(attempt_id, tool_call_key, "completed", now);
        if let Some(omission_json) = truncation_omission {
            let _ = context.append_evidence_staging(
                attempt_id,
                &format!("{tool_call_key}:truncation"),
                &omission_json,
                now,
            )?;
        }
        let staging_seq =
            first_staging_seq.expect("prepared evidence always yields one staging row");
        Ok(format!("staging-{staging_seq}"))
    }
}
