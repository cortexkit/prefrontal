use serde::{Deserialize, Serialize};

use super::transitions::LifecyclePhase;

pub const CONSERVATIVE_REQUESTED_PLAN_JSON: &str = r#"{"schema":1,"class":"EVALUATE","evidence_mode":"independent","execution_mode":"vocabulary-restricted","panel_spec":{"size":3,"iq_floor":60,"diversity":"family","class":"EVALUATE"},"gather":true}"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsultKind {
    Verdict,
    Spec,
}

impl ConsultKind {
    pub fn token(self) -> &'static str {
        match self {
            Self::Verdict => "verdict",
            Self::Spec => "spec",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "verdict" => Self::Verdict,
            "spec" => Self::Spec,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsultPhase {
    Classify,
    Gather,
    Clarify,
    Plan,
    AwaitChildren,
    Approval,
    Acquire,
    Fanout,
    Discuss,
    Merge,
    Synthesize,
    MintPending,
    Mint,
    Dispatch,
    Close,
    Done,
    Failed,
    Superseded,
}

impl ConsultPhase {
    pub fn token(self) -> &'static str {
        match self {
            Self::Classify => "classify",
            Self::Gather => "gather",
            Self::Clarify => "clarify",
            Self::Plan => "plan",
            Self::AwaitChildren => "await_children",
            Self::Approval => "approval",
            Self::Acquire => "acquire",
            Self::Fanout => "fanout",
            Self::Discuss => "discuss",
            Self::Merge => "merge",
            Self::Synthesize => "synthesize",
            Self::MintPending => "mint_pending",
            Self::Mint => "mint",
            Self::Dispatch => "dispatch",
            Self::Close => "close",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Superseded => "superseded",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "classify" => Self::Classify,
            "gather" => Self::Gather,
            "clarify" => Self::Clarify,
            "plan" => Self::Plan,
            "await_children" => Self::AwaitChildren,
            "approval" => Self::Approval,
            "acquire" => Self::Acquire,
            "fanout" => Self::Fanout,
            "discuss" => Self::Discuss,
            "merge" => Self::Merge,
            "synthesize" => Self::Synthesize,
            "mint_pending" => Self::MintPending,
            "mint" => Self::Mint,
            "dispatch" => Self::Dispatch,
            "close" => Self::Close,
            "done" => Self::Done,
            "failed" => Self::Failed,
            "superseded" => Self::Superseded,
            _ => return None,
        })
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Failed | Self::Superseded)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmAttemptState {
    Prepared,
    Sent,
    Canceling,
    Replied,
    Failed,
    Superseded,
    Dead,
    /// The attempt's consult reached a terminal phase while the attempt was still
    /// `canceling`: settled by the parent-terminal reap instead of the grace probe.
    /// Distinct from `Dead` (grace expired without proof) so no scan that harvests
    /// or re-routes dead attempts ever picks these up.
    Canceled,
}

impl LlmAttemptState {
    pub fn token(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Sent => "sent",
            Self::Canceling => "canceling",
            Self::Replied => "replied",
            Self::Failed => "failed",
            Self::Superseded => "superseded",
            Self::Dead => "dead",
            Self::Canceled => "canceled",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "prepared" => Self::Prepared,
            "sent" => Self::Sent,
            "canceling" => Self::Canceling,
            "replied" => Self::Replied,
            "failed" => Self::Failed,
            "superseded" => Self::Superseded,
            "dead" => Self::Dead,
            "canceled" => Self::Canceled,
            _ => return None,
        })
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Replied | Self::Superseded | Self::Dead | Self::Canceled
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsultRole {
    Standalone,
    PartitionParent,
    PartitionChild,
}

impl ConsultRole {
    pub fn token(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::PartitionParent => "partition_parent",
            Self::PartitionChild => "partition_child",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "standalone" => Self::Standalone,
            "partition_parent" => Self::PartitionParent,
            "partition_child" => Self::PartitionChild,
            _ => return None,
        })
    }
}

/// Durable marker for a spec consult that validates a draft without minting work.
///
/// The marker is kept separate from `ConsultRecord` because the consult row is
/// owned by the store lifecycle migration. This record gives that migration a
/// stable core contract without requiring unrelated store implementations to
/// add a field before they can adopt the validation-only path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecValidationRecord {
    pub consult_id: String,
    pub validation_only: bool,
    pub requested_at: i64,
}

/// A released capacity probe, not a panel admitted for execution. The class
/// selects routing's policy; its measured width is independent of plan sizing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PackageCeilingEstimate {
    pub class: String,
    pub panel_width: usize,
    pub seated_members: usize,
    pub ceiling: Option<super::package_ceiling::PackageCeiling>,
    pub shortfall: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultRecord {
    pub consult_id: String,
    pub kind: ConsultKind,
    pub role: ConsultRole,
    pub parent_consult_id: Option<String>,
    pub partition_id: Option<u32>,
    pub partition_generation: Option<u32>,
    pub caller_kind: String,
    pub caller_session: Option<String>,
    pub caller_directory: String,
    pub prompt_json: String,
    pub panel_context: Option<String>,
    pub resolved_scope_json: String,
    pub roster_json: String,
    pub selection_mode: String,
    pub effective_config_json: Option<String>,
    pub available_models_json: String,
    pub exclude_route_keys_json: String,
    pub subscription_keys_json: String,
    pub caller_provider_id: String,
    pub caller_harness: Option<String>,
    pub phase: LifecyclePhase,
    pub phase_epoch: i64,
    pub round: i64,
    pub gather_done_at: Option<i64>,
    pub gatherer_failed: bool,
    pub evidence_head_sha: Option<String>,
    pub evidence_ref: Option<String>,
    pub evidence_includes_json: String,
    pub evidence_mixed_snapshot: Option<String>,
    pub fanout_started_at: Option<i64>,
    pub next_unit_seq: i64,
    pub created_at: i64,
    pub updated_at: i64,
    pub terminal_reason: Option<String>,
}
crate::held_bytes!(ConsultRecord {
    consult_id,
    parent_consult_id,
    caller_kind,
    caller_session,
    caller_directory,
    prompt_json,
    panel_context,
    resolved_scope_json,
    roster_json,
    selection_mode,
    effective_config_json,
    available_models_json,
    exclude_route_keys_json,
    subscription_keys_json,
    caller_provider_id,
    caller_harness,
    evidence_head_sha,
    evidence_ref,
    evidence_includes_json,
    evidence_mixed_snapshot,
    terminal_reason
});

/// The repository a consult's evidence is read from and, for a spec campaign, the
/// repository its slices are cut from, fenced in and settled in.
///
/// A spec campaign fired from one root of a multi-root project may name another
/// root of the same project in its draft front matter (`root:`); the fire admits
/// that root and records it as `{"root": ...}` in the consult's resolved scope.
/// Every other fire records its caller directory there, so for those consults the
/// answer is the caller directory as before. A scope that is not such an object
/// (partition children store a path list, test rows store `{}`) also falls back to
/// the caller directory.
pub fn consult_repository_root(caller_directory: &str, resolved_scope_json: &str) -> String {
    serde_json::from_str::<serde_json::Value>(resolved_scope_json)
        .ok()
        .and_then(|scope| {
            scope
                .get("root")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|root| !root.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| caller_directory.to_string())
}

impl ConsultRecord {
    /// See [`consult_repository_root`].
    pub fn repository_root(&self) -> String {
        consult_repository_root(&self.caller_directory, &self.resolved_scope_json)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecDraftSnapshot {
    pub draft_path: String,
    pub draft_digest: String,
    pub draft_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateConsultInput {
    pub consult_id: String,
    pub caller_kind: String,
    pub caller_session: Option<String>,
    pub caller_directory: String,
    pub prompt_json: String,
    pub panel_context: Option<String>,
    pub resolved_scope_json: String,
    pub roster_json: String,
    pub selection_mode: String,
    pub effective_config_json: Option<String>,
    pub available_models_json: String,
    pub exclude_route_keys_json: String,
    pub subscription_keys_json: String,
    pub caller_provider_id: String,
    pub evidence_head_sha: String,
    pub evidence_ref: Option<String>,
    pub evidence_includes_json: String,
    pub spec_draft_snapshot: Option<SpecDraftSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmAttemptRecord {
    pub attempt_id: String,
    pub consult_id: String,
    pub phase: ConsultPhase,
    pub round: i64,
    pub subject_key: String,
    pub attempt_n: i64,
    pub phase_epoch: i64,
    pub input_evidence_watermark: i64,
    pub send_payload_json: String,
    pub payload_digest: String,
    pub registry_context_json: Option<String>,
    /// Provider-reported run-total token usage, absent when Broca did not report it.
    pub usage_json: Option<String>,
    pub session_id: String,
    pub send_id: String,
    pub state: LlmAttemptState,
    pub next_action_at: i64,
    pub probe_attempts: i64,
    pub cancel_requested_at: Option<i64>,
    pub cancel_grace_at: Option<i64>,
    pub result_ref: Option<String>,
    /// Raw assistant text retained when a discussion reply fails its required grammar.
    pub rejected_text: Option<String>,
    pub error_json: Option<String>,
    /// Durable late-verdict recovery state: probing, recovered, no_verdict, or write_failed.
    pub late_recovery_status: Option<String>,
    pub created_at: i64,
    pub sent_at: Option<i64>,
    pub settled_at: Option<i64>,
}

/// Durable subject shared by the ordinary spec merger and its retry attempts.
/// The ruling application and mint-only generation legs use separate subjects
/// even when both were run in merge at round zero.
/// Historical `spec-aggregator-continuation-N` subjects are intentionally excluded.
pub const SPEC_AGGREGATOR_SUBJECT: &str = "spec-aggregator";

crate::held_bytes!(LlmAttemptRecord {
    attempt_id,
    consult_id,
    subject_key,
    send_payload_json,
    payload_digest,
    registry_context_json,
    usage_json,
    session_id,
    send_id,
    result_ref,
    rejected_text,
    error_json,
    late_recovery_status
});

/// A terminal consult attempt whose routing decision has not been settled yet.
///
/// The reporter needs only the attempt identity, the decision to settle, and the
/// terminal shape it must classify, so this row deliberately omits the frozen send
/// payload: the attempt table's largest column has no bearing on the outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreportedRouteOutcome {
    pub attempt_id: String,
    pub consult_id: String,
    /// The routing decision id stamped on the attempt when its route was selected.
    pub decision_id: String,
    pub state: LlmAttemptState,
    pub error_json: Option<String>,
    /// The route the attempt ran on, as frozen in its route metadata. A panel
    /// seat shares its panel's decision with the other seats, so routing needs
    /// this to tell which seat's model a provider reset belongs to.
    pub route_key: Option<String>,
    /// The reasoning variant a panel seat ran at, from its frozen member entry.
    pub seat_variant: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerdictFence {
    pub phase: ConsultPhase,
    pub round: i64,
    pub phase_epoch: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrepareLlmAttemptInput {
    pub attempt_id: String,
    pub consult_id: String,
    pub phase: ConsultPhase,
    pub round: i64,
    pub subject_key: String,
    pub attempt_n: i64,
    pub input_evidence_watermark: i64,
    pub send_payload_json: String,
    pub payload_digest: String,
    pub registry_context_json: Option<String>,
    pub session_id: String,
    pub send_id: String,
    pub next_action_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanelRoundInput {
    pub consult_id: String,
    pub round: i64,
    pub panel_json: String,
    pub runner_up_json: String,
    pub admission_snapshot_ref: String,
    pub shortfall_json: Option<String>,
    pub selection_meta_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeRoundInput {
    pub consult_id: String,
    pub round: i64,
    pub resolved_requests_json: String,
    pub budget_json: String,
    pub requests: Vec<RequestExecutionInput>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeRoundRecord {
    pub round: i64,
    pub resolved_requests_json: String,
    pub budget_json: String,
    pub input_evidence_watermark: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestExecutionInput {
    pub request_key: String,
    pub kind: RequestKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestKind {
    Deterministic,
    Interpretive,
}

impl RequestKind {
    pub fn token(self) -> &'static str {
        match self {
            Self::Deterministic => "deterministic",
            Self::Interpretive => "interpretive",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "deterministic" => Some(Self::Deterministic),
            "interpretive" => Some(Self::Interpretive),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestState {
    Pending,
    Executed,
    Failed,
}

impl RequestState {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "executed" => Some(Self::Executed),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestExecutionRecord {
    pub round: i64,
    pub request_key: String,
    pub kind: RequestKind,
    pub state: RequestState,
    pub input_evidence_watermark: i64,
    pub unit_ids_json: Option<String>,
    pub error_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedEvidenceRecord {
    pub attempt_id: String,
    pub staging_seq: i64,
    pub consult_id: String,
    pub unit_json: String,
    pub tool_call_key: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceRecord {
    pub consult_id: String,
    pub unit_id: String,
    pub unit_seq: i64,
    pub kind: String,
    pub unit_json: String,
    pub superseded_by: Option<String>,
    pub producer_key: String,
    pub source_fingerprint: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceDraft {
    pub kind: String,
    pub unit_json: String,
    pub source_fingerprint: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOnceOutcome<T> {
    Inserted(T),
    ExistingIdentical(T),
    ExistingMismatch(T),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FenceOutcome<T> {
    Applied(T),
    Lost,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsultCasOutcome {
    Applied { phase_epoch: i64 },
    Lost,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromotionOutcome {
    Published(Vec<String>),
    AlreadyPublished(Vec<String>),
    BudgetUnmeetable,
    Fenced,
    AmbiguousToolCalls,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeDisposition {
    ConfirmedTerminal,
    Active,
    Unknown,
    NoMatchingRun,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryPage {
    pub consults: Vec<ConsultRecord>,
    pub canceling_attempts: Vec<LlmAttemptRecord>,
    /// Prepared/sent attempts already past their `next_action_at`, listed across
    /// EVERY live consult. The consult listing pages through a rotating cursor, so
    /// when more consults are live than fit one page, a due attempt whose consult
    /// sits outside the current page waits for the rotation to reach it. This lane
    /// lists due attempts directly so one recovery tick can claim every one of them
    /// regardless of where its consult sits in the rotation.
    pub due_attempts: Vec<LlmAttemptRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanelRoundRecord {
    pub round: i64,
    pub panel_json: String,
    pub runner_up_json: String,
    pub admission_snapshot_ref: String,
    pub evidence_watermark: i64,
    pub shortfall_json: Option<String>,
    pub selection_meta_json: Option<String>,
}
crate::held_bytes!(PanelRoundRecord {
    panel_json,
    runner_up_json,
    admission_snapshot_ref,
    shortfall_json,
    selection_meta_json,
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberVerdictRecord {
    pub round: i64,
    pub member_key: String,
    pub attempt_id: String,
    pub verdict_json: String,
    pub based_on: i64,
    pub ingest_flags_json: String,
}
crate::held_bytes!(MemberVerdictRecord {
    member_key,
    attempt_id,
    verdict_json,
    ingest_flags_json
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotVerdictsRecord {
    pub slot: usize,
    pub verdicts: Vec<MemberVerdictRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SynthesisResultRecord {
    pub attempt_id: String,
    pub result_json: String,
    pub mechanical: bool,
}
crate::held_bytes!(SynthesisResultRecord {
    attempt_id,
    result_json
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultSnapshot {
    pub consult: ConsultRecord,
    pub plan_view: Option<super::plan_view::ConsultPlanView>,
    pub panel_round: Option<PanelRoundRecord>,
    pub attempts: Vec<LlmAttemptRecord>,
    pub member_verdicts: Vec<MemberVerdictRecord>,
    pub synthesis_result: Option<SynthesisResultRecord>,
}
crate::held_bytes!(ConsultSnapshot {
    consult,
    plan_view,
    panel_round,
    attempts,
    member_verdicts,
    synthesis_result,
});

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionPlanningDecisionRecord {
    pub consult_id: String,
    pub decision: super::splitter::PartitionPlanningDecision,
    pub digest: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionPromotionOutcome {
    Applied { phase_epoch: i64 },
    Lost,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionCreateOutcome<T> {
    Created(T),
    Existing(T),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePartitionChildInput {
    pub parent_consult_id: String,
    pub partition_id: u32,
    pub generation: u32,
    pub envelope: super::plan_view::SeededPlanEnvelope,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionChildRecord {
    pub consult: ConsultRecord,
    pub active: bool,
    pub fence_json: String,
    pub fence_digest: String,
    pub estimated_input_tokens: u64,
    pub envelope: super::plan_view::SeededPlanEnvelope,
    pub envelope_digest: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionAssessmentRecord {
    pub child_consult_id: String,
    pub parent_consult_id: String,
    pub partition_id: u32,
    pub generation: u32,
    pub assessment: super::assessment::PartitionAssessmentV1,
    pub digest: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalNotifyIntent {
    pub effect_id: String,
    pub target_session: Option<String>,
    pub owner_provider: String,
    pub intent_epoch: i64,
    pub transport: Option<String>,
    pub payload_json: String,
    pub next_reconcile_at: i64,
    pub reconcile_deadline: i64,
}

pub const CONSULT_CLASS_ALIASES: &[(&str, ConsultClass)] = &[
    ("AUDIT", ConsultClass::Audit),
    ("DESIGN_REVIEW", ConsultClass::DesignReview),
    ("EVALUATE", ConsultClass::Evaluate),
    ("PLAN", ConsultClass::Evaluate),
    ("DIAGNOSE", ConsultClass::Diagnose),
    ("EXPLAIN", ConsultClass::Explain),
    ("SPEC", ConsultClass::Spec),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ConsultClass {
    Audit,
    DesignReview,
    Evaluate,
    Diagnose,
    Explain,
    /// A specification campaign: rounds of member review folded by an
    /// aggregator into a slice plan. Its plans have always named this class;
    /// without a variant they decoded as Evaluate, so every per-class reader
    /// (gather package budget, list rendering) served the evaluate value.
    Spec,
}

impl ConsultClass {
    pub fn parse_alias(value: &str) -> Option<Self> {
        CONSULT_CLASS_ALIASES
            .iter()
            .find_map(|(alias, class)| (*alias == value).then_some(*class))
    }

    pub fn canonical_name(self) -> &'static str {
        match self {
            Self::Audit => "AUDIT",
            Self::DesignReview => "DESIGN_REVIEW",
            Self::Evaluate => "EVALUATE",
            Self::Diagnose => "DIAGNOSE",
            Self::Explain => "EXPLAIN",
            Self::Spec => "SPEC",
        }
    }

    pub fn disagreement_threshold(self) -> f64 {
        match self {
            Self::Audit | Self::Diagnose => 0.25,
            Self::DesignReview | Self::Spec => 0.35,
            Self::Evaluate | Self::Explain => 0.50,
        }
    }

    pub fn breadth_floor(self) -> usize {
        match self {
            Self::Audit => 3,
            Self::DesignReview | Self::Evaluate | Self::Spec => 2,
            Self::Diagnose | Self::Explain => 1,
        }
    }

    pub fn round_cap(self) -> u32 {
        match self {
            Self::Audit | Self::Diagnose | Self::DesignReview | Self::Spec => 3,
            Self::Evaluate | Self::Explain => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceRequestType {
    Read,
    ExpandAround,
    FollowSymbol,
    Zoom,
    Outline,
    Callgraph,
    Git,
    Search,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RequestPriority {
    Curiosity,
    Useful,
    Blocking,
}

impl RequestPriority {
    pub fn decay(self) -> Self {
        match self {
            Self::Blocking => Self::Useful,
            Self::Useful | Self::Curiosity => Self::Curiosity,
        }
    }
}

/// Inclusive, one-based diff hunk ordinals. `offset` skips lines in the first
/// hunk when its diff text must be split across multiple budget-limited results.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[schemars(transform = hunk_range_without_offset)]
pub struct DiffHunkRange {
    pub from: u32,
    pub to: u32,
    #[serde(default)]
    pub offset: usize,
}

fn hunk_range_without_offset(schema: &mut schemars::Schema) {
    let mut boundary_page = schema.clone();
    if let Some(properties) = boundary_page
        .get_mut("properties")
        .and_then(serde_json::Value::as_object_mut)
    {
        properties.remove("offset");
    }
    // A hunk-boundary request needs only from/to; split-hunk continuations also
    // carry an offset. Both forms must reject undeclared properties for strict providers.
    *schema = schemars::json_schema!({"anyOf": [schema.clone(), boundary_page]});
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
#[schemars(transform = git_address_without_hunk_page)]
pub enum EvidenceAddress {
    Read {
        path: String,
        start_line: u32,
        end_line: u32,
    },
    Symbol {
        path: String,
        symbol: String,
    },
    Search {
        lane: String,
        query: String,
        #[serde(default)]
        path_filter: Option<String>,
        #[serde(default)]
        offset: usize,
    },
    Git {
        fact: String,
        git_ref: String,
        path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hunks: Option<DiffHunkRange>,
    },
    Directory {
        path: String,
    },
}

// Strict output providers require every property in an object to be present.
// Keep the original Git address as a separate schema alternative so existing
// request examples remain submittable without adding a null `hunks` member.
fn git_address_without_hunk_page(schema: &mut schemars::Schema) {
    let Some(variants) = schema
        .get_mut("anyOf")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    let Some(mut legacy) = variants
        .iter()
        .find(|variant| variant["properties"].get("hunks").is_some())
        .cloned()
    else {
        return;
    };
    if let Some(properties) = legacy["properties"].as_object_mut() {
        properties.remove("hunks");
    }
    variants.push(legacy);
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct EvidenceRequest {
    #[serde(rename = "type")]
    pub request_type: EvidenceRequestType,
    #[serde(default)]
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<EvidenceAddress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub priority: RequestPriority,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_discriminant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RequestResolution {
    Interval {
        path: String,
        start_line: u32,
        end_line: u32,
    },
    Symbol {
        symbol: String,
        candidate_paths: Vec<String>,
    },
    Callgraph {
        op: String,
        symbol: String,
        depth: u32,
    },
    Git {
        fact: String,
        #[serde(rename = "ref")]
        git_ref: String,
        path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hunks: Option<DiffHunkRange>,
    },
    Search {
        lane: String,
        query: String,
        #[serde(default)]
        path_filter: Option<String>,
        #[serde(default)]
        offset: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LowerRequestInput {
    pub member_id: String,
    pub ordinal: u32,
    pub request: EvidenceRequest,
    pub resolution: RequestResolution,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestContribution {
    pub member_id: String,
    pub ordinal: u32,
    pub priority: RequestPriority,
    pub expected_discriminant: Option<String>,
    pub max_tokens: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResolvedRequestKind {
    Read {
        path: String,
        start_line: u32,
        end_line: u32,
    },
    Symbol {
        operation: EvidenceRequestType,
        symbol: String,
        path: String,
    },
    NeedsSearchResolution {
        operation: EvidenceRequestType,
        symbol: String,
        candidate_paths: Vec<String>,
    },
    Callgraph {
        op: String,
        symbol: String,
        depth: u32,
    },
    Git {
        fact: String,
        #[serde(rename = "ref")]
        git_ref: String,
        path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hunks: Option<DiffHunkRange>,
    },
    Search {
        lane: String,
        query: String,
        #[serde(default)]
        path_filter: Option<String>,
        #[serde(default)]
        offset: usize,
    },
}

impl ResolvedRequestKind {
    pub fn is_interpretive_at(&self, pinned: bool) -> bool {
        if pinned
            && matches!(self, Self::Search { lane, .. } if lane == "lexical" || lane == "regex")
        {
            false
        } else {
            self.is_interpretive()
        }
    }
    pub fn is_interpretive(&self) -> bool {
        matches!(
            self,
            Self::Search { .. } | Self::NeedsSearchResolution { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedRequest {
    pub key: String,
    pub kind: ResolvedRequestKind,
    pub contributions: Vec<RequestContribution>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestRejectionCode {
    InvalidResolution,
    InvalidInterval,
    OutsideRepository,
    OutsideScope,
    UnresolvableSymbol,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestRejection {
    pub member_id: String,
    pub ordinal: u32,
    pub code: RequestRejectionCode,
    pub digest_note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoweringContext {
    pub repository_root: String,
    pub resolved_scope: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoweringResult {
    pub requests: Vec<ResolvedRequest>,
    pub rejections: Vec<RequestRejection>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestCarry {
    pub request: ResolvedRequest,
    pub carry_count: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberBudgetAccounting {
    pub member_id: String,
    pub fair_share: usize,
    pub granted_keys: Vec<String>,
    pub starved_keys: Vec<String>,
    pub carried_keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArbitrationResult {
    pub granted: Vec<ResolvedRequest>,
    pub carries: Vec<RequestCarry>,
    pub dropped_after_two_carries: Vec<ResolvedRequest>,
    pub members: Vec<MemberBudgetAccounting>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum VerdictStatus {
    Final,
    ForcedFinal,
    NeedMoreContext,
    Abstain,
    /// Recovered from recorded claims after the seat stopped without a reply.
    Partial,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundDecision {
    Synthesize,
    EnterMerge,
    UnionRegatherThenForcedFinal,
    RefuseFurtherMerge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BasedOnToken {
    PackageRound(u32),
    Watermark(i64),
}

impl Serialize for BasedOnToken {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::PackageRound(round) => serializer.serialize_str(&format!("P{round}")),
            Self::Watermark(watermark) => serializer.serialize_i64(*watermark),
        }
    }
}

impl<'de> Deserialize<'de> for BasedOnToken {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor;

        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = BasedOnToken;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a package token like P2 or an integer watermark")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(BasedOnToken::Watermark(value))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                i64::try_from(value)
                    .map(BasedOnToken::Watermark)
                    .map_err(|_| E::custom("watermark exceeds i64"))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                let round = value
                    .strip_prefix('P')
                    .ok_or_else(|| E::custom("package token must start with P"))?
                    .parse::<u32>()
                    .map_err(|_| E::custom("package token round must be an integer"))?;
                Ok(BasedOnToken::PackageRound(round))
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ClaimStance {
    Support,
    Refine,
    Reject,
    Uncertain,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct VerdictClaim {
    pub id: String,
    pub statement: String,
    pub stance: ClaimStance,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_claim_id: Option<String>,
    pub confidence: f64,
    #[serde(default)]
    pub evidence_refs: Vec<String>,
    #[serde(default)]
    pub contra_evidence_refs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemberVerdict {
    pub member_id: String,
    pub round: u32,
    pub verdict_status: VerdictStatus,
    pub based_on: BasedOnToken,
    pub basis_watermark: i64,
    pub claims: Vec<VerdictClaim>,
    #[serde(default)]
    pub residual_gaps: Vec<String>,
    pub narrative: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceStatus {
    pub evidence_id: String,
    pub unit_seq: i64,
    pub superseded_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimBasisWeight {
    Full,
    DownWeighted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcessedClaim {
    pub member_id: String,
    pub round: u32,
    pub claim: VerdictClaim,
    pub ingest_rejected: bool,
    pub rejected_evidence_refs: Vec<String>,
    pub stale_basis: bool,
    pub stale_evidence_refs: Vec<String>,
    pub basis_weight: ClaimBasisWeight,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerdictIngestFlags {
    pub claim_id: String,
    pub rejected_evidence_refs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProcessedVerdict {
    pub member_id: String,
    pub round: u32,
    pub verdict_status: VerdictStatus,
    pub basis_watermark: i64,
    pub claims: Vec<ProcessedClaim>,
    pub ingest_flags: Vec<VerdictIngestFlags>,
    pub residual_gaps: Vec<String>,
    pub narrative: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StanceEdgeValidity {
    Valid,
    SameRoundCrossMember,
    UnknownTarget,
    RejectedSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StanceEdge {
    pub source_claim_id: String,
    pub source_member_id: String,
    pub target_claim_id: String,
    pub target_member_id: Option<String>,
    pub stance: ClaimStance,
    pub cross_member: bool,
    pub same_round_cross_member: bool,
    pub source_rejected: bool,
    pub source_basis_weight: ClaimBasisWeight,
    pub validity: StanceEdgeValidity,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvidenceOverlapCell {
    pub left_claim_id: String,
    pub left_member_id: String,
    pub right_claim_id: String,
    pub right_member_id: String,
    pub jaccard: f64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CitationHealth {
    pub claim_id: String,
    pub member_id: String,
    pub cites_nothing: bool,
    pub cites_rejected: bool,
    pub stale_basis: bool,
    pub only_rejected_or_stale: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnresolvedTarget {
    pub source_claim_id: String,
    pub source_member_id: String,
    pub target_claim_id: String,
    pub candidate_member_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgreementMatrix {
    pub stance_edges: Vec<StanceEdge>,
    pub evidence_overlap: Vec<EvidenceOverlapCell>,
    pub citation_health: Vec<CitationHealth>,
    pub unresolved_targets: Vec<UnresolvedTarget>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SynthesisSentinel {
    AgreementUnmeasurable,
    EvidenceInsufficient,
    PanelDisagreementTooHigh,
    GathererFailed,
    PanelBelowBreadth,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SynthesisAssessment {
    pub matrix: AgreementMatrix,
    pub sentinels: Vec<SynthesisSentinel>,
    pub disagreement_ratio: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsultFailure {
    MemberDied,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum PanelOfOneDecision {
    RePickRunnerUp,
    Ready {
        label: String,
        assessment: SynthesisAssessment,
    },
    Failed {
        failure: ConsultFailure,
    },
}
