pub use prefrontal_base::inbox::ask_classification::is_consult_owned_clarification_ask;
pub use prefrontal_base::llm_runner_consumer::service_items::{
    consult_attempt_session_bind, consult_gather_session_root, consult_route_identity,
};
use prefrontal_base::llm_runner_consumer::{LlmRunnerReadSnapshot, LlmRunnerStatusSnapshot};
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_core::consult::PackageCeilingEstimate;
use prefrontal_core::evidence::types::EvidenceUnitDraft;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type EvidenceIntakeJob =
    tokio::task::JoinHandle<Result<PreparedEvidenceSnapshot, ManagerOpError>>;

#[derive(Debug)]
pub struct PreparedEvidenceSnapshot {
    pub head_sha: String,
    pub revision: Option<String>,
    pub includes: Vec<FrozenEvidenceInclude>,
    pub named_paths: Vec<NamedPathCandidate>,
    pub draft_evidence_paths: Option<crate::spec::evidence_paths::DraftEvidencePaths>,
    pub comparison: Option<EvidenceUnitDraft>,
    pub package_ceiling_estimates: BTreeMap<String, PackageCeilingEstimate>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EvidenceIncludeRecord {
    pub path: String,
    pub sha256: String,
    #[serde(alias = "size")]
    pub bytes: u64,
    /// Full source identity; `sha256` and `bytes` describe only an attached excerpt when ranges were selected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed_bytes: Option<u64>,
    /// True for a file mentioned in the prompt that consult intake found small enough
    /// to send whole. Such a file is not an `evidence.include`, so it never counts
    /// toward the include ceiling checks that refuse a consult.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub prompt_named: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreign: Option<ForeignEvidenceSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<EvidenceSelection>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub image: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<String>,
}

impl EvidenceIncludeRecord {
    pub fn is_frozen(&self) -> bool {
        self.skip_reason.is_none() && !self.sha256.is_empty()
    }

    pub fn is_text(&self) -> bool {
        self.is_frozen() && !self.image
    }

    pub(crate) fn spec_start_skip_reason(&self) -> Option<&'static str> {
        match self.skip_reason.as_deref()? {
            "skipped (binary)" => Some("binary"),
            super::evidence_images::IMAGE_TOO_LARGE => Some("too large"),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EvidenceSelection {
    #[serde(default)]
    pub excerpt: bool,
    pub ranges: Vec<(u32, u32)>,
    pub total_lines: u32,
    pub blob_id: Option<String>,
    pub freeze: String,
    pub notes: Vec<String>,
    /// True when the bytes came from disk because the pinned commit does not
    /// track the file at all (an ignored or untracked file), as opposed to a
    /// tracked file frozen from its dirty working-tree bytes. Only the evidence
    /// manifest reads it, to name each file's source.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untracked: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ForeignEvidenceSource {
    pub repository: String,
    pub head_sha: String,
    pub original_path: String,
    pub freeze: String,
}

#[derive(Debug, Clone)]
pub struct FrozenEvidenceInclude {
    pub record: EvidenceIncludeRecord,
    pub bytes: Vec<u8>,
}

/// A file the prompt mentions, read at the pinned commit. `bytes` is kept only
/// until consult intake decides whether to include the whole file.
#[derive(Debug)]
pub struct NamedPathCandidate {
    pub named: crate::consult::named_paths::NamedPath,
    pub bytes: Vec<u8>,
}

/// Canned Broca transport outcomes so tests can drive the frozen consult probe arms
/// (send dispatch, run.status polling, transcript harvest) without a live engine.
/// When installed, the probe paths read these outcomes instead of connecting:
/// `send_acknowledged` decides the prepared-branch dispatch, `status` answers
/// run.status probes, and `read` answers session.read snapshots.
#[derive(Clone)]
pub struct ConsultProbeScript {
    pub send_acknowledged: bool,
    pub status: LlmRunnerStatusSnapshot,
    pub read: LlmRunnerReadSnapshot,
}
