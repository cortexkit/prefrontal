use prefrontal_core::evidence::{
    store::EvidenceStoreError,
    types::{EvidencePayload, EvidenceSource, EvidenceUnitDraft, OmissionEvidence, OmissionWhy},
};
use serde_json::json;
use std::collections::BTreeSet;

#[derive(Debug)]
pub enum EvidenceRuntimeError {
    NoActiveGather(String),
    Store(EvidenceStoreError),
    Invalid(String),
    OutsideFrozenExcerpt { path: String, start: u32, end: u32 },
    ExcludedPath(String),
}

impl std::fmt::Display for EvidenceRuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EvidenceRuntimeError::NoActiveGather(session_id) => write!(
                f,
                "no active gather for this session: {session_id}; start or register a gather before calling record_evidence"
            ),
            EvidenceRuntimeError::Store(error) => write!(f, "{error}"),
            EvidenceRuntimeError::Invalid(message) => write!(f, "{message}"),
            EvidenceRuntimeError::OutsideFrozenExcerpt { path, start, end } => {
                write!(f, "{path}:{start}-{end} isn't inside one frozen excerpt of that file. Cite lines within a single frozen range, or record an omission instead.")
            }
            EvidenceRuntimeError::ExcludedPath(path) => write!(f, "{path} is under a folder the specification excludes from evidence, so it wasn't recorded. Cite the same code under the paths the specification names instead."),
        }
    }
}

impl std::error::Error for EvidenceRuntimeError {}

impl EvidenceRuntimeError {
    /// The refusal code a tool reply carries for a unit the caller can fix.
    pub fn caller_code(&self) -> &'static str {
        match self {
            EvidenceRuntimeError::OutsideFrozenExcerpt { .. } => "outside_frozen_excerpt",
            EvidenceRuntimeError::ExcludedPath(_) => "excluded_evidence_path",
            _ => "invalid_request",
        }
    }
}

pub const RECORD_EVIDENCE_TEXT_FIELD_LIMIT: usize = 16 * 1024;

pub fn validate_evidence_draft_with_context(
    draft: &EvidenceUnitDraft,
    git_head: Option<&str>,
    allowed_source_tools: Option<&BTreeSet<String>>,
) -> Result<(), EvidenceRuntimeError> {
    if !draft.source.args.is_object() {
        return Err(EvidenceRuntimeError::Invalid(
            "record_evidence source.args must be a JSON object so the package can replay which tool arguments produced the evidence".to_string(),
        ));
    }
    if let Some(allowed) = allowed_source_tools {
        // Interpretation and omission units are gatherer-speech about the request/process,
        // not products of a tool call; models reasonably label their source user_request
        // or gather.context. Requiring a declared tool there rejected every weak-model run.
        let synthetic_source_ok = matches!(
            draft.payload,
            EvidencePayload::Interpretation(_) | EvidencePayload::Omission(_)
        ) && matches!(
            draft.source.tool.as_str(),
            "user_request" | "gather.context" | "gatherer"
        );
        // Accept both tool-name conventions: AFT's catalog is unprefixed (search,
        // outline, ...) but aft_-prefixed spellings circulate in prompts and examples.
        let normalized_tool = draft
            .source
            .tool
            .strip_prefix("aft_")
            .unwrap_or(draft.source.tool.as_str());
        if !synthetic_source_ok
            && !allowed.contains(draft.source.tool.as_str())
            && !allowed.contains(normalized_tool)
        {
            let expected = allowed.iter().cloned().collect::<Vec<_>>().join(", ");
            return Err(EvidenceRuntimeError::Invalid(format!(
                "record_evidence source.tool '{}' was not declared for this gather; use one of: {}",
                draft.source.tool, expected
            )));
        }
    }
    if let Some(expected) = git_head {
        if draft.gathered_at_git_head != expected {
            return Err(EvidenceRuntimeError::Invalid(format!(
                "record_evidence gatheredAtGitHead must equal the gather's stamped git head {expected}; got {}. Re-read git HEAD only if the gather was started for a different commit, then record evidence for the active gather head.",
                draft.gathered_at_git_head
            )));
        }
    }
    if let EvidencePayload::Snippet(snippet) = &draft.payload {
        if snippet.complete.is_none() {
            return Err(EvidenceRuntimeError::Invalid(
                "record_evidence snippet.complete must be true or false; without it the snippet extent cannot be verified"
                    .to_string(),
            ));
        }
    }
    validate_evidence_text_fields(&draft.payload)
}

fn validate_text_field_limit(field: &str, value: &str) -> Result<(), EvidenceRuntimeError> {
    if value.len() > RECORD_EVIDENCE_TEXT_FIELD_LIMIT {
        return Err(EvidenceRuntimeError::Invalid(format!(
            "record_evidence field {field} is {} bytes, exceeding the 16KiB per-field limit; record a tighter excerpt or summarize non-source text as an omission",
            value.len()
        )));
    }
    Ok(())
}

fn validate_evidence_text_fields(payload: &EvidencePayload) -> Result<(), EvidenceRuntimeError> {
    match payload {
        EvidencePayload::Include(_) => Ok(()),
        EvidencePayload::ImageInclude(_) => Err(EvidenceRuntimeError::Invalid(
            "image files enter evidence only through a spec campaign's evidence.include; submit text units here".into(),
        )),
        EvidencePayload::Snippet(unit) => validate_text_field_limit("text", &unit.text),
        EvidencePayload::Signature(unit) => validate_text_field_limit("text", &unit.text),
        EvidencePayload::GitFact(unit) => validate_text_field_limit("text", &unit.text),
        EvidencePayload::Omission(unit) => validate_text_field_limit("detail", &unit.detail),
        EvidencePayload::Interpretation(unit) => {
            validate_text_field_limit("requestAsUnderstood", &unit.request_as_understood)
        }
        EvidencePayload::Relation(_) | EvidencePayload::SearchTrace(_) => Ok(()),
    }
}

pub fn final_omission_draft(
    git_head: &str,
    what: String,
    why: OmissionWhy,
    detail: String,
) -> EvidenceUnitDraft {
    EvidenceUnitDraft {
        payload: EvidencePayload::Omission(OmissionEvidence { what, why, detail }),
        source: EvidenceSource {
            tool: "gather.context".to_string(),
            args: json!({}),
        },
        gathered_at_git_head: git_head.to_string(),
        supersedes: Vec::new(),
    }
}
