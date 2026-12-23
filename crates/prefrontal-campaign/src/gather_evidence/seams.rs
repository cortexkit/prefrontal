//! Narrow gather/evidence seams supplied by the composition root.
//!
//! The seams name only consult-binding lookup and durable evidence transitions.
//! They never return a manager, shared context, mutex, store facade, or effect
//! dispatcher.

use std::collections::BTreeSet;

use prefrontal_core::evidence::types::{EvidencePayload, EvidenceUnitDraft, OmissionWhy};

use crate::gather_evidence::snippet::{
    read_snippet_with_metadata, snippet_token_ceiling, snippet_truncation,
    split_resolved_pointed_snippet, stamp_resolved_snippet, verify_snippet_total_lines,
    SnippetRoot,
};
use crate::gather_evidence::validation::{
    final_omission_draft, validate_evidence_draft_with_context, EvidenceRuntimeError,
};

use super::{
    ConsultGatherRegistryContext, GatherEvidenceCtx, GatherEvidenceSubmissionContext,
    PreparedActiveEvidence,
};

/// One outcome from appending a durable consult evidence staging row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatherEvidenceStagingAppend {
    Stored { staging_seq: i64 },
    Lost,
}

/// Resolves the residual consult-attempt binding for a gather session.
///
/// The binding lock remains in residual core because the frozen consult-harvest
/// family owns its boot and harvest lifecycle. The gather/evidence component
/// receives only copied identifiers and decoded submission metadata.
pub trait GatherEvidenceConsultSeam: GatherEvidenceCtx + Send + Sync {
    fn consult_gather_attempt_id(&self, session_id: &str) -> Option<String>;

    fn consult_gather_context(
        &self,
        attempt_id: &str,
    ) -> Result<ConsultGatherRegistryContext, EvidenceRuntimeError>;

    fn reject_consult_evidence_canary(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        now: i64,
    ) -> Result<u32, EvidenceRuntimeError>;
}

/// Performs the durable transitions required by a consult-backed evidence submit.
///
/// Each transition stays independently named, preserving the existing observe,
/// append, and settle order without exposing a general consult store.
pub trait GatherEvidenceEffectsSeam: GatherEvidenceCtx + Send + Sync {
    fn observe_evidence_tool_call(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        now: i64,
    ) -> Result<(), EvidenceRuntimeError>;

    fn append_evidence_staging(
        &self,
        attempt_id: &str,
        staging_key: &str,
        unit_json: &str,
        now: i64,
    ) -> Result<GatherEvidenceStagingAppend, EvidenceRuntimeError>;

    fn settle_evidence_tool_call(
        &self,
        attempt_id: &str,
        tool_call_key: &str,
        state: &str,
        now: i64,
    ) -> Result<(), EvidenceRuntimeError>;
}

/// Resolves and validates an active-gather draft against its stamped source
/// constraints before the private evidence store appends it.
pub fn prepare_active_evidence(
    context: &GatherEvidenceSubmissionContext,
    draft: EvidenceUnitDraft,
) -> Result<PreparedActiveEvidence, EvidenceRuntimeError> {
    let drafts = prepare_evidence_drafts(
        context.git_head(),
        context.allowed_source_tools(),
        context.gather_root(),
        context.max_package_tokens(),
        draft,
    )?;
    let truncation_omission =
        snippet_truncation(&drafts).map(|(path, start_line, end_line, marker)| {
            let mut omission = final_omission_draft(
                context.git_head().unwrap_or_default(),
                format!("read snippet {path}:{start_line}-{end_line}"),
                OmissionWhy::Budget,
                marker,
            );
            if let Some(head) = context.git_head() {
                omission.fill_derived_fields(head);
            }
            omission
        });
    Ok(PreparedActiveEvidence::new(drafts, truncation_omission))
}

fn prepare_evidence_drafts(
    git_head: Option<&str>,
    allowed_source_tools: Option<&BTreeSet<String>>,
    gather_root: Option<&SnippetRoot>,
    max_package_tokens: Option<usize>,
    draft: EvidenceUnitDraft,
) -> Result<Vec<EvidenceUnitDraft>, EvidenceRuntimeError> {
    let drafts = if let EvidencePayload::Snippet(snippet) = &draft.payload {
        if snippet.text.trim().is_empty() {
            let root = gather_root.ok_or_else(|| {
                EvidenceRuntimeError::Invalid(
                    "snippet.text is empty and this gather has no root to read from; resend with the exact tool-returned bytes in text".to_string(),
                )
            })?;
            let resolved = read_snippet_with_metadata(
                root,
                &snippet.path,
                snippet.start_line,
                snippet.end_line,
                Some(snippet_token_ceiling(max_package_tokens.unwrap_or(usize::MAX), None) as u32),
            )?;
            let total_lines = resolved.total_lines;
            let mut resolved_draft = draft;
            stamp_resolved_snippet(&mut resolved_draft, resolved);
            split_resolved_pointed_snippet(resolved_draft, total_lines)
        } else {
            let mut draft = draft;
            if let Some(root) = gather_root {
                // A source-read failure must retain the model's supplied extent,
                // matching the established behavior for otherwise usable evidence.
                let _ = verify_snippet_total_lines(root, &mut draft);
            }
            vec![draft]
        }
    } else {
        vec![draft]
    };

    drafts
        .into_iter()
        .map(|mut draft| {
            if let Some(head) = git_head {
                draft.fill_derived_fields(head);
            }
            validate_evidence_draft_with_context(&draft, git_head, allowed_source_tools)?;
            Ok(draft)
        })
        .collect()
}
