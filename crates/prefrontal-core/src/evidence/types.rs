//! Typed Evidence IR units for `gather_context` packages.
//!
//! Struct fields serialize as camelCase and enum values serialize as snake_case.

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const EVIDENCE_KIND_NAMES: &[&str] = &[
    "include",
    "snippet",
    "signature",
    "relation",
    "git_fact",
    "search_trace",
    "omission",
    "interpretation",
];

pub const REPLY_SNIPPET_ID_KEY: &str = "replySnippetId";
/// A split part's original reply pointer id, shared by every part.
pub const REPLY_SNIPPET_PART_OF_KEY: &str = "replySnippetPartOf";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvidenceSource {
    pub tool: String,
    pub args: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvidenceUnit {
    pub id: String,
    #[serde(flatten)]
    pub payload: EvidencePayload,
    pub source: EvidenceSource,
    #[serde(alias = "gathered_at_git_head")]
    pub gathered_at_git_head: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supersedes: Vec<String>,
}

impl EvidenceUnit {
    pub fn from_draft(id: impl Into<String>, draft: EvidenceUnitDraft) -> Self {
        Self {
            id: id.into(),
            payload: draft.payload,
            source: draft.source,
            gathered_at_git_head: draft.gathered_at_git_head,
            supersedes: draft.supersedes,
        }
    }

    pub fn kind(&self) -> &'static str {
        self.payload.kind()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvidenceUnitDraft {
    #[serde(flatten)]
    pub payload: EvidencePayload,
    pub source: EvidenceSource,
    /// Stamped by the module from the gather's own git head. Ignored on input: the
    /// module already knows the head it started the gather at, and forcing the model
    /// to echo it back was pure copy burden with a rejection failure mode.
    #[serde(default)]
    #[serde(alias = "gathered_at_git_head")]
    pub gathered_at_git_head: String,
    #[serde(default)]
    pub supersedes: Vec<String>,
}

impl EvidenceUnitDraft {
    /// Fill every mechanically-derivable field the model is not asked to supply:
    /// the gather's git head, the snippet content hash, and the snippet language.
    /// Model-supplied values for these are overwritten; they are fabricated by
    /// construction (a model cannot hash) or redundant (the module stamped the head).
    pub fn fill_derived_fields(&mut self, git_head: &str) {
        self.gathered_at_git_head = git_head.to_string();
        if let EvidencePayload::Snippet(snippet) = &mut self.payload {
            snippet.content_sha256 = sha256_hex(&snippet.text);
            if snippet.lang.trim().is_empty() {
                snippet.lang = lang_from_path(&snippet.path);
            }
        }
    }
}

fn sha256_hex(text: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    format!("{:x}", hasher.finalize())
}

fn lang_from_path(path: &str) -> String {
    let ext = std::path::Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");
    match ext {
        "rs" => "rust",
        "ts" | "mts" | "cts" => "typescript",
        "tsx" => "tsx",
        "js" | "mjs" | "cjs" => "javascript",
        "py" => "python",
        "go" => "go",
        "md" => "markdown",
        "json" | "jsonc" => "json",
        "toml" => "toml",
        "yaml" | "yml" => "yaml",
        "sh" | "bash" => "shell",
        "sql" => "sql",
        "swift" => "swift",
        "kt" => "kotlin",
        "java" => "java",
        "c" | "h" => "c",
        "cpp" | "cc" | "hpp" => "cpp",
        "" => "text",
        other => other,
    }
    .to_string()
}

impl EvidenceUnitDraft {
    pub fn kind(&self) -> &'static str {
        self.payload.kind()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EvidencePayload {
    Include(IncludeEvidence),
    ImageInclude(ImageIncludeEvidence),
    Snippet(SnippetEvidence),
    Signature(SignatureEvidence),
    Relation(RelationEvidence),
    GitFact(GitFactEvidence),
    SearchTrace(SearchTraceEvidence),
    Omission(OmissionEvidence),
    Interpretation(InterpretationEvidence),
}

impl EvidencePayload {
    pub fn kind(&self) -> &'static str {
        match self {
            EvidencePayload::Include(_) => "include",
            EvidencePayload::ImageInclude(_) => "image_include",
            EvidencePayload::Snippet(_) => "snippet",
            EvidencePayload::Signature(_) => "signature",
            EvidencePayload::Relation(_) => "relation",
            EvidencePayload::GitFact(_) => "git_fact",
            EvidencePayload::SearchTrace(_) => "search_trace",
            EvidencePayload::Omission(_) => "omission",
            EvidencePayload::Interpretation(_) => "interpretation",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncludeEvidence {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    pub text: String,
    /// A package assembler that cannot retain all bytes must make the cut explicit.
    #[serde(default, skip_serializing_if = "is_false")]
    pub truncated: bool,
    /// Number of source bytes present in `text`; absent means all declared bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed_bytes: Option<u64>,
}

/// A spec campaign attachment delivered as a file, not as evidence text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageIncludeEvidence {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    pub base64_bytes: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnippetEvidence {
    pub path: String,
    /// Module-computed from the path extension when omitted; models fabricate
    /// language labels under pressure and the value is mechanically derivable.
    #[serde(default)]
    pub lang: String,
    #[serde(alias = "start_line")]
    pub start_line: u32,
    #[serde(alias = "end_line")]
    pub end_line: u32,
    /// Module-computed sha256 of `text`. Ignored on input: a model cannot compute
    /// a hash, so any model-supplied value is fabricated by construction.
    #[serde(default)]
    #[serde(alias = "content_sha256")]
    pub content_sha256: String,
    /// Optional on input: when empty, the module reads path:startLine-endLine from the
    /// gather root itself. Pointing beats echoing: a model re-emitting file bytes
    /// through JSON is the most expensive and error-prone step in a weak model's loop,
    /// and module-read bytes are exact by construction.
    #[serde(default)]
    pub text: String,
    /// Module-computed total line count of the file at resolution time (0 = unknown,
    /// omitted from the wire). Rendered next to the window so a patch author can see
    /// that a windowed snippet is partial: a reader must not infer content or
    /// line positions in the unseen remainder from a range alone.
    #[serde(default)]
    #[serde(skip_serializing_if = "is_zero_u32")]
    pub file_total_lines: u32,
    /// Whether this unit contains the complete file. `None` preserves old stored
    /// units while making their extent explicitly unverified at render time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete: Option<bool>,
    /// True only when the module cut a requested range for a mechanical limit.
    #[serde(default, skip_serializing_if = "is_false")]
    pub truncated: bool,
    /// Requested source lines omitted by a mechanical cut.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub omitted_line_ranges: Vec<LineRange>,
    /// Module-computed sha256 of the whole file as read when `text` was taken
    /// from it. The cache manifest is checked against this at write time, so a
    /// file rewritten between the read and the manifest cannot certify the old
    /// text as current. Absent on older units and on model-supplied text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_sha256: Option<String>,
}

fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignatureEvidence {
    pub symbol: String,
    #[serde(alias = "symbol_kind")]
    pub symbol_kind: String,
    pub path: String,
    #[serde(alias = "start_line")]
    pub start_line: u32,
    #[serde(alias = "end_line")]
    pub end_line: u32,
    #[serde(default)]
    #[serde(alias = "container_chain")]
    pub container_chain: Vec<String>,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelationEdge {
    Calls,
    Imports,
    Defines,
    Reads,
    Writes,
}

impl RelationEdge {
    pub fn as_str(self) -> &'static str {
        match self {
            RelationEdge::Calls => "calls",
            RelationEdge::Imports => "imports",
            RelationEdge::Defines => "defines",
            RelationEdge::Reads => "reads",
            RelationEdge::Writes => "writes",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelationEndpoint {
    pub symbol: String,
    pub path: String,
    pub line: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelationEvidence {
    pub edge: RelationEdge,
    pub from: RelationEndpoint,
    pub to: RelationEndpoint,
    pub resolved: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitFactKind {
    Commit,
    Blame,
    Diff,
    Diffstat,
}

impl GitFactKind {
    pub fn as_str(self) -> &'static str {
        match self {
            GitFactKind::Commit => "commit",
            GitFactKind::Blame => "blame",
            GitFactKind::Diff => "diff",
            GitFactKind::Diffstat => "diffstat",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LineRange {
    #[serde(alias = "start_line")]
    pub start_line: u32,
    #[serde(alias = "end_line")]
    pub end_line: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitFactEvidence {
    pub fact: GitFactKind,
    #[serde(rename = "ref")]
    pub ref_: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line_range: Option<LineRange>,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchLane {
    Semantic,
    Lexical,
    Regex,
}

impl SearchLane {
    pub fn as_str(self) -> &'static str {
        match self {
            SearchLane::Semantic => "semantic",
            SearchLane::Lexical => "lexical",
            SearchLane::Regex => "regex",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchTraceEvidence {
    pub query: String,
    pub lane: SearchLane,
    #[serde(alias = "hit_count")]
    pub hit_count: u32,
    #[serde(default)]
    #[serde(alias = "kept_ids")]
    pub kept_ids: Vec<String>,
    #[serde(alias = "lane_status")]
    pub lane_status: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OmissionWhy {
    Budget,
    EmptyResult,
    SkippedCandidate,
    DepthLimit,
}

/// Decoder-owned enumeration source for contracts that describe `omission.why`.
pub const OMISSION_WHY_VARIANTS: &[OmissionWhy] = &[
    OmissionWhy::Budget,
    OmissionWhy::EmptyResult,
    OmissionWhy::SkippedCandidate,
    OmissionWhy::DepthLimit,
];

impl OmissionWhy {
    pub fn as_str(self) -> &'static str {
        match self {
            OmissionWhy::Budget => "budget",
            OmissionWhy::EmptyResult => "empty_result",
            OmissionWhy::SkippedCandidate => "skipped_candidate",
            OmissionWhy::DepthLimit => "depth_limit",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OmissionEvidence {
    pub what: String,
    pub why: OmissionWhy,
    pub detail: String,
}

/// `why` is written by a gathering model from prompt guidance, so an unknown
/// value is expected input, not corruption: a gatherer once wrote the planner's
/// refusal word `external_source_not_permitted` here, and the strict enum
/// refused the whole evidence package over one omission line. An unknown reason
/// reads as a skipped candidate and keeps the model's word in `detail`.
impl<'de> Deserialize<'de> for OmissionEvidence {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Raw {
            what: String,
            why: String,
            detail: String,
        }
        let raw = Raw::deserialize(deserializer)?;
        let (why, detail) = match OMISSION_WHY_VARIANTS
            .iter()
            .find(|variant| variant.as_str() == raw.why)
        {
            Some(variant) => (*variant, raw.detail),
            None => (
                OmissionWhy::SkippedCandidate,
                format!("reported as `{}`: {}", raw.why, raw.detail),
            ),
        };
        Ok(Self {
            what: raw.what,
            why,
            detail,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InterpretationEvidence {
    #[serde(alias = "request_as_understood")]
    pub request_as_understood: String,
    #[serde(default)]
    #[serde(alias = "scope_resolved")]
    pub scope_resolved: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_unknown_omission_reason_reads_as_a_skipped_candidate_keeping_the_word() {
        let known: OmissionEvidence = serde_json::from_value(json!({
            "what": "docs", "why": "budget", "detail": "ran out"
        }))
        .unwrap();
        assert_eq!(
            (known.why, known.detail.as_str()),
            (OmissionWhy::Budget, "ran out")
        );
        // A gatherer can write the planner's refusal word here. Preserve the
        // unknown word as a skipped candidate instead of rejecting the omission.
        let unknown: OmissionEvidence = serde_json::from_value(json!({
            "what": "upstream opencode source",
            "why": "external_source_not_permitted",
            "detail": "not in the pinned tree"
        }))
        .unwrap();
        assert_eq!(unknown.why, OmissionWhy::SkippedCandidate);
        assert_eq!(
            unknown.detail,
            "reported as `external_source_not_permitted`: not in the pinned tree"
        );
        // A missing field is still a decode error, not a silent default.
        assert!(
            serde_json::from_value::<OmissionEvidence>(json!({"what": "x", "detail": "y"}))
                .is_err()
        );
    }

    #[test]
    fn unit_wire_uses_snake_case_kind_and_camel_case_fields() {
        let unit: EvidenceUnitDraft = serde_json::from_value(json!({
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 1,
            "endLine": 2,
            "contentSha256": "abc",
            "text": "fn main() {}\n",
            "source": { "tool": "read", "args": { "filePath": "src/lib.rs" } },
            "gatheredAtGitHead": "abc123"
        }))
        .unwrap();

        assert_eq!(unit.kind(), "snippet");
        let encoded = serde_json::to_value(EvidenceUnit::from_draft("ev-1", unit)).unwrap();
        assert_eq!(encoded["id"], json!("ev-1"));
        assert_eq!(encoded["kind"], json!("snippet"));
        assert_eq!(encoded["startLine"], json!(1));
        assert_eq!(encoded["gatheredAtGitHead"], json!("abc123"));
    }
}
