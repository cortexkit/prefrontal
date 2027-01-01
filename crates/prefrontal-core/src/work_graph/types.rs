//! Work-graph data model (a subset of the beads model). Timestamps are epoch
//! milliseconds (`i64`): the store and the wire carry a plain integer, not a
//! date type.

use serde::{Deserialize, Serialize};

/// A work item plus its campaign-mint role (`e`, `s1`, `s1v`, `ec`, ...). A
/// narrow projection for read-only ops that need to group items by role without
/// widening the shared `WorkItemRecord` wire shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CampaignWorkItem {
    pub item: WorkItemRecord,
    pub campaign_id: Option<String>,
    pub campaign_revision: Option<i64>,
    pub campaign_role: Option<String>,
}

/// epic = container (not leaf-claimable); task/decision = claimable leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkItemType {
    Epic,
    Task,
    Decision,
}

impl WorkItemType {
    /// The DB/wire string (matches the TS literal union exactly).
    pub fn as_str(self) -> &'static str {
        match self {
            WorkItemType::Epic => "epic",
            WorkItemType::Task => "task",
            WorkItemType::Decision => "decision",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "epic" => Some(WorkItemType::Epic),
            "task" => Some(WorkItemType::Task),
            "decision" => Some(WorkItemType::Decision),
            _ => None,
        }
    }

    /// task/decision are claimable leaves; epic is a container (the `LEAF_TYPES`
    /// set in the TS source).
    pub fn is_leaf(self) -> bool {
        matches!(self, WorkItemType::Task | WorkItemType::Decision)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkItemStatus {
    Open,
    InProgress,
    Blocked,
    Done,
    Cancelled,
}

impl WorkItemStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            WorkItemStatus::Open => "open",
            WorkItemStatus::InProgress => "in_progress",
            WorkItemStatus::Blocked => "blocked",
            WorkItemStatus::Done => "done",
            WorkItemStatus::Cancelled => "cancelled",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "open" => Some(WorkItemStatus::Open),
            "in_progress" => Some(WorkItemStatus::InProgress),
            "blocked" => Some(WorkItemStatus::Blocked),
            "done" => Some(WorkItemStatus::Done),
            "cancelled" => Some(WorkItemStatus::Cancelled),
            _ => None,
        }
    }
}

/// blocks: `from` must be `done` before `to` is ready.
/// Indicates that work is delegated from a rollup or cascade primary to the hire/mason worker; unlike `Blocks`, this relationship records ownership only and does not prevent the target from becoming ready.
/// validates: review/approval handoff; gates accept later, not `ready` in v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WorkItemDepType {
    Blocks,
    DelegatedFrom,
    Validates,
}

impl WorkItemDepType {
    pub fn as_str(self) -> &'static str {
        match self {
            WorkItemDepType::Blocks => "blocks",
            WorkItemDepType::DelegatedFrom => "delegated-from",
            WorkItemDepType::Validates => "validates",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "blocks" => Some(WorkItemDepType::Blocks),
            "delegated-from" => Some(WorkItemDepType::DelegatedFrom),
            "validates" => Some(WorkItemDepType::Validates),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkItemRecord {
    pub id: String,
    #[serde(rename = "type")]
    pub item_type: WorkItemType,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub description: Option<String>,
    /// When the closed item's description, its worker's brief, was deleted. `None` without a
    /// description means that none was recorded.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub description_deleted_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub acceptance_criteria: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub file_fence: Option<Vec<String>>,
    pub status: WorkItemStatus,
    // The TS records use `parentID`/`fromID`/`toID` (capital ID), so rename
    // explicitly rather than take serde's camelCase `parentId`: keeps the wire
    // JSON byte-identical to the existing TS shape (parity extends to the wire).
    #[serde(rename = "parentID", skip_serializing_if = "Option::is_none", default)]
    pub parent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub assignee: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub claimed_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub claimed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub created_by: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub completed_at: Option<i64>,
    /// The newest sanctioned retry era for a strike-cancelled campaign slice.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub rearm_at: Option<i64>,
    #[serde(skip_serializing_if = "omit_cancellation_reason", default)]
    pub cancellation_reason: Option<String>,
    /// Original exact head choice for the latest standalone execution; retries inherit it.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub model_pin: Option<String>,
    /// Standalone launch defaults retained before any execution exists.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub run_defaults: Option<serde_json::Value>,
}

impl WorkItemRecord {
    pub fn cancelled_blocker_id(&self) -> Option<&str> {
        self.cancellation_reason
            .as_deref()?
            .strip_prefix("blocked_by_cancelled:")
    }
}

fn omit_cancellation_reason(reason: &Option<String>) -> bool {
    // A dependency marker is an internal restore key, not a description.
    reason
        .as_deref()
        .is_none_or(|reason| reason.starts_with("blocked_by_cancelled:"))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkItemDepRecord {
    pub id: String,
    #[serde(rename = "fromID")]
    pub from_id: String,
    #[serde(rename = "toID")]
    pub to_id: String,
    #[serde(rename = "type")]
    pub dep_type: WorkItemDepType,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateWorkItemInput {
    #[serde(rename = "type")]
    pub item_type: WorkItemType,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub acceptance_criteria: Option<String>,
    #[serde(rename = "parentID", skip_serializing_if = "Option::is_none", default)]
    pub parent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub assignee: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub created_by: Option<String>,
    /// Test/recovery override; minted when absent.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub id: Option<String>,
    /// Test/recovery override; defaults to now when absent.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub created_at: Option<i64>,
    /// Standalone launch fence: the paths the worker may change. Campaign
    /// slices keep the fence their mint wrote in the same column; `None`
    /// records no fence, exactly like an unfenced slice row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_fence: Option<Vec<String>>,
    /// Original standalone launch demand and checkout parameters for id-only retry.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub run_defaults: Option<serde_json::Value>,
    /// Project directory used to find an item before any worker execution exists.
    /// Core derives it from the route; request data must not grant visibility in another project.
    #[serde(skip)]
    pub origin_directory: Option<String>,
}

impl CreateWorkItemInput {
    /// Convenience constructor for the common case (the test-vectors use it).
    pub fn new(item_type: WorkItemType, title: impl Into<String>) -> Self {
        Self {
            item_type,
            title: title.into(),
            description: None,
            acceptance_criteria: None,
            parent_id: None,
            assignee: None,
            created_by: None,
            origin_directory: None,
            id: None,
            created_at: None,
            file_fence: None,
            run_defaults: None,
        }
    }
}

/// Result of an atomic claim: the claimed item, or why it could not be claimed.
// The `Ok` variant carries a full record while the rejection variants are unit:
// a size gap clippy flags. This value is returned ONCE per claim and never stored
// in bulk or on a hot path, so boxing would only add a happy-path allocation.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimResult {
    Ok(WorkItemRecord),
    NotFound,
    NotLeaf,
    Conflict,
}

/// Verification work materialized for a spec campaign.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum RigorLevel {
    R1,
    R2,
    R3,
}

impl RigorLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::R1 => "R1",
            Self::R2 => "R2",
            Self::R3 => "R3",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintSliceInput {
    pub title: String,
    pub acceptance_criteria: Vec<String>,
    #[serde(default)]
    pub dependencies: Vec<usize>,
    #[serde(default)]
    pub file_fence: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// A "blocks" edge a spec mint adds between two slices because their file
/// fences overlap, beyond the dependencies the plan itself named. Ordinals are
/// the 1-based slice positions used by `MintSliceInput::dependencies`; the
/// earlier slice blocks the later one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintFenceWait {
    pub earlier: usize,
    pub later: usize,
    pub shared_paths: Vec<String>,
}

/// A recorded fence wait between two work items. `dropped_at` is set once the
/// campaign owner removed the edge; the row stays so the edge is not re-added.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FenceWaitRecord {
    pub from_id: String,
    pub to_id: String,
    pub shared_paths: Vec<String>,
    pub created_at: i64,
    pub dropped_at: Option<i64>,
    pub dropped_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintGraphInput {
    pub campaign_id: String,
    pub revision: i64,
    pub rigor: RigorLevel,
    pub epic_title: String,
    pub spec_document_ref: String,
    pub slices: Vec<MintSliceInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintGraphResult {
    pub epic_id: String,
    pub item_ids: Vec<String>,
    pub payload_hash: String,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchIntentState {
    Pending,
    Launched,
    Settled,
    Failed,
}

/// Result of recording a rejection for a finalized campaign-delivery execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CampaignDeliveryRejectionOutcome {
    Reopened { item_id: String, next_ordinal: i64 },
    AlreadyReopened { item_id: String },
    SliceExhausted { item_id: String },
    NotCampaignDelivery,
}

impl DispatchIntentState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Launched => "launched",
            Self::Settled => "settled",
            Self::Failed => "failed",
        }
    }
}

pub const MAX_DISPATCH_ATTEMPTS: i64 = 3;

/// How long a slice halted by an environment fault waits before trying again.
///
/// An environment fault (a harness that cannot start at all) is repaired by
/// someone fixing the host, and no signal announces that. So the halt cannot be
/// permanent: it re-probes, paying one launch per interval while the fault
/// lasts, and resuming on its own once it does not. Twenty minutes is chosen so
/// a repair made while nobody is watching costs at most that much idle time,
/// while a fault lasting hours costs only a handful of launches.
pub const ENVIRONMENT_FAULT_REPROBE_MS: i64 = 20 * 60 * 1000;

/// The intent identity includes every dimension that distinguishes a retry. Task IDs
/// are derived from this complete value rather than from the work item alone.
pub fn dispatch_intent_id(item_id: &str, revision: i64, ordinal: i64) -> String {
    dispatch_intent_id_for_rearm(item_id, revision, ordinal, None)
}

/// Derive an intent identity for one slice attempt era. The initial era keeps the
/// historical spelling; a sanctioned re-arm adds its durable timestamp so a fresh
/// ordinal 1 cannot collide with the forensic row from the prior era.
pub fn dispatch_intent_id_for_rearm(
    item_id: &str,
    revision: i64,
    ordinal: i64,
    rearm_at: Option<i64>,
) -> String {
    match rearm_at {
        Some(rearm_at) => format!("dispatch-{item_id}-r{revision}-rearm{rearm_at}-a{ordinal}"),
        None => format!("dispatch-{item_id}-r{revision}-a{ordinal}"),
    }
}

pub fn dispatch_task_id(intent_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = format!("{:x}", Sha256::digest(intent_id.as_bytes()));
    format!("bg_dispatch_{}", &digest[..24])
}

/// Keep an idempotency key safe for Git commit trailers without changing keys
/// already written by older callers. Host-generated tool-call IDs can contain
/// characters Git trailers reject, so unsupported values use a stable digest.
pub fn trailer_safe_idempotency_key(raw: &str) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    if raw
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
    {
        return Some(raw.to_owned());
    }
    use sha2::{Digest, Sha256};
    Some(format!("sha256-{:x}", Sha256::digest(raw.as_bytes())))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkDispatchIntent {
    pub intent_id: String,
    pub item_id: String,
    pub campaign_id: String,
    /// These durable identity fields are stored internally but omitted from serialized
    /// dispatch-intent responses so retry identity data does not change the existing format.
    #[serde(skip)]
    pub campaign_revision: i64,
    #[serde(skip)]
    pub ordinal: i64,
    pub bg_task_id: String,
    pub launch_payload_json: String,
    pub state: DispatchIntentState,
    /// Retry diagnostics are read through the store's attempt/failure projections,
    /// not added to the existing `work.dispatch_intent` response shape.
    #[serde(skip)]
    pub failure_reason: Option<String>,
    pub created_at: i64,
    pub settled_at: Option<i64>,
    /// Set when a sanctioned slice re-arm retires this attempt era. The state
    /// remains failed so the original strike is still readable by intent id.
    #[serde(skip)]
    pub superseded_at: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RearmContinuation {
    pub continue_from: Option<String>,
    pub addendum: Option<String>,
}

/// Demand floor for spec-campaign slice workers. Slices are real implementation
/// work with adversarially-reviewed acceptance criteria, so they need a capable
/// coder, not the sidekick tier.
pub const SPEC_SLICE_WORKER_IQ: i64 = 70;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SliceWorkerDemand {
    pub model: Option<String>,
    pub iq: Option<i64>,
    pub eq: Option<i64>,
}

impl SliceWorkerDemand {
    pub fn is_empty(&self) -> bool {
        self.model.is_none() && self.iq.is_none() && self.eq.is_none()
    }

    pub fn with_overrides(self, overrides: Self) -> Self {
        Self {
            model: overrides.model.or(self.model),
            iq: overrides.iq.or(self.iq),
            eq: overrides.eq.or(self.eq),
        }
    }
}

pub const INVALID_MODEL_PIN_MESSAGE: &str =
    "model must be provider/model or provider/model:variant (reasoning tier).";

pub fn valid_model_pin(model: &str) -> bool {
    let Some((provider, rest)) = model.split_once('/') else {
        return false;
    };
    !provider.is_empty()
        && !provider.contains(char::is_whitespace)
        && !provider.contains(':')
        && !rest.is_empty()
        && !rest.contains(char::is_whitespace)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RearmSliceInput {
    pub item_id: String,
    pub idempotency_key: String,
    /// Re-arming requires the owning campaign's session identity.
    pub caller_session_id: Option<String>,
}

/// Durable facts returned for both the first re-arm and an idempotent replay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RearmSliceOutcome {
    pub operation_id: String,
    pub item_id: String,
    pub attempts_superseded: i64,
    pub epic_failure_cleared: bool,
    pub next_ordinal: i64,
    pub rearm_at: i64,
    #[serde(default)]
    pub restored_item_ids: Vec<String>,
    /// The failed execution the next dispatch must continue from, when this
    /// re-arm retired a poisoned session. Other re-arms leave this empty and
    /// their successors start fresh.
    #[serde(default)]
    pub continue_bg_task_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkEpicFailure {
    pub epic_id: String,
    pub campaign_id: String,
    pub item_id: String,
    pub campaign_revision: i64,
    pub attempt_ordinal: i64,
    pub failure_reason: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaimDispatchInput {
    pub item_id: String,
    pub revision: i64,
    pub launch_payload_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaimDispatchSuccessorInput {
    pub item_id: String,
    pub revision: i64,
    pub ordinal: i64,
    pub launch_payload_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchFailureOutcome {
    /// The failed attempt was recorded and the slice became eligible for its successor.
    Rearmed { next_ordinal: i64 },
    /// The third failed attempt was recorded and the slice was cancelled on the epic.
    Exhausted(WorkEpicFailure),
    /// A concurrent drive already handled this attempt.
    Lost,
    /// The row was already terminally settled or the task was not terminal-bad.
    Ignored,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StampMergedInput {
    /// `id` alias: plugin dists built before the stamp wire fix (8e4d3da0) send
    /// `id`/`mergedRef`, and dists only reload on a host restart, which lags
    /// module deploys by hours to days. Accepting both spellings module-side
    /// unbreaks every RUNNING session immediately (the side that refuses
    /// earlier deploys first; a stricter decode would strand them).
    #[serde(alias = "id")]
    pub item_id: String,
    #[serde(rename = "ref", alias = "mergedRef")]
    pub merged_ref: String,
}

/// Data used by the module to resolve the local repository and verify a reference
/// before the settlement result is durably recorded in the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkSettlementContext {
    pub item_id: String,
    /// A campaign slice must integrate its whole delivery so downstream slices can
    /// build on it, even when the campaign has no dedicated integration branch.
    pub campaign_id: Option<String>,
    pub status: WorkItemStatus,
    pub state_version: i64,
    pub repo_path: String,
    /// Captured execution provenance, retained by settlement for later restamps.
    pub execution_worktree_json: Option<String>,
    /// The campaign's integration branch when it runs on one; settlement verifies
    /// integration against this ref instead of the checked-out branch.
    pub integration_ref: Option<String>,
    pub execution_task_id: Option<String>,
    pub execution_generation: Option<i64>,
    pub stamp_item_id: Option<String>,
    pub existing_merged_ref: Option<String>,
    /// The delivery tip recorded beside `existing_merged_ref`. A restamp checks
    /// that the corrected ref contains this commit.
    pub existing_provenance_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RescoreWorkItemInput {
    pub scorer_agent_id: Option<String>,
    pub item_id: String,
    pub idempotency_key: String,
    pub score: i64,
    pub notes: String,
    pub caller_session_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkScoreCorrection {
    pub correction_id: i64,
    pub item_id: String,
    pub background_task_id: String,
    pub old_score: i64,
    pub new_score: i64,
    pub reason: String,
    pub corrected_by: String,
    pub corrected_at: i64,
}

/// Immutable identity for one reviewable execution candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateIdentityV1 {
    pub schema_version: u8,
    pub candidate_id: String,
    pub repo_identity: String,
    pub source_baseline_commit: String,
    pub source_baseline_tree: String,
    pub campaign_start_commit: String,
    pub campaign_start_tree: String,
    pub execution_generation: i64,
    pub head_commit: String,
    pub head_tree: String,
    pub prompt_spec_hash: String,
    pub acceptance_hash: String,
    pub file_fence_hash: String,
}

impl CandidateIdentityV1 {
    pub fn from_identity_fields(
        repo_identity: String,
        source_baseline_commit: String,
        source_baseline_tree: String,
        campaign_start_commit: String,
        campaign_start_tree: String,
        execution_generation: i64,
        head_commit: String,
        head_tree: String,
        prompt_spec_hash: String,
        acceptance_hash: String,
        file_fence_hash: String,
    ) -> Result<Self, crate::rfc8785::CanonicalizationError> {
        let fields = serde_json::json!({
            "schemaVersion": 1,
            "repoIdentity": repo_identity,
            "sourceBaselineCommit": source_baseline_commit,
            "sourceBaselineTree": source_baseline_tree,
            "campaignStartCommit": campaign_start_commit,
            "campaignStartTree": campaign_start_tree,
            "executionGeneration": execution_generation,
            "headCommit": head_commit,
            "headTree": head_tree,
            "promptSpecHash": prompt_spec_hash,
            "acceptanceHash": acceptance_hash,
            "fileFenceHash": file_fence_hash,
        });
        let canonical = crate::rfc8785::canonical_json(&fields)?;
        let candidate_id =
            crate::rfc8785::sha256_hex_utf8(&format!("ck-work-candidate-v1\\0{canonical}"));
        Ok(Self {
            schema_version: 1,
            candidate_id,
            repo_identity,
            source_baseline_commit,
            source_baseline_tree,
            campaign_start_commit,
            campaign_start_tree,
            execution_generation,
            head_commit,
            head_tree,
            prompt_spec_hash,
            acceptance_hash,
            file_fence_hash,
        })
    }
}

/// Links a verifier delivery to the exact candidate generation it validates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifierBindingV1 {
    pub schema_version: u8,
    pub candidate_id: String,
    pub validates_candidate_generation: i64,
}

/// The durable state returned for both a new settlement and an idempotent retry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SettleWorkItemOutcome {
    pub operation_id: String,
    pub outcome: String,
    pub phase: String,
    /// True when this delivery was accepted without an evaluator score.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unscored: bool,
    pub new_state_version: i64,
    pub resolved_merged_ref: String,
    pub provenance_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_by: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub owner_attested: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_receipt: Option<String>,
    pub affected_item_ids: Vec<String>,
    /// Members of the cancellation cascade restored by this outside settlement.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restored_item_ids: Vec<String>,
    /// False when the reviewer accepted the delivery without merging it anywhere
    /// (for example a plan or report that is kept outside git). The recorded
    /// merged ref is then the delivery tip itself, not a commit on any
    /// integration branch. Serialized only when false so every ordinary
    /// settlement reply keeps its existing shape. True with non-empty `left_out`
    /// or `merged_with_changes` records partial integration, not byte containment
    /// of the whole delivery.
    #[serde(
        default = "settlement_integrated_default",
        skip_serializing_if = "is_integrated"
    )]
    pub integrated: bool,
    /// The git ref that keeps a wholly or partially unintegrated delivery reachable after
    /// its worktree and task branch are reclaimed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_ref: Option<String>,
    /// Non-empty only for partial integration: exactly the delivery paths omitted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_out: Vec<String>,
    /// Delivery paths integrated with hand-merged content rather than identical bytes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merged_with_changes: Vec<String>,
}

fn settlement_integrated_default() -> bool {
    true
}

fn is_integrated(integrated: &bool) -> bool {
    *integrated
}

/// The verified values consumed when settlement is durably recorded in the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleWorkItemInput {
    pub scorer_agent_id: Option<String>,
    /// An item ID, or an execution ID when the reviewer explicitly selected a delivery.
    pub item_id: String,
    pub execution_generation: Option<i64>,
    pub idempotency_key: String,
    pub expected_state_version: i64,
    pub merged_ref: String,
    pub provenance_ref: String,
    /// Owner-authorized completion of a cancelled campaign slice outside its execution.
    pub outside_graph: bool,
    pub replaced_by: Option<String>,
    pub git_receipt: Option<String>,
    /// False records a delivery accepted without being merged; see
    /// `SettleWorkItemOutcome::integrated`.
    pub integrated: bool,
    /// The ref preserving a wholly or partially unintegrated delivery's commit.
    pub accepted_ref: Option<String>,
    /// Non-empty records partial integration while `merged_ref` anchors the merged portion.
    pub left_out: Vec<String>,
    /// Delivery paths hand-merged into different content on the integration side.
    pub merged_with_changes: Vec<String>,
    pub candidate_identity: CandidateIdentityV1,
    /// Holistic reviewer craft score, 0-100 (see TaskEvaluationRecord::work_quality).
    /// A settle normally accepts with a score; unscored acceptance deliberately omits it.
    pub work_quality: Option<i64>,
    /// Accept the merged delivery without creating a routing evaluation signal.
    pub unscored: bool,
    pub notes: Option<String>,
    pub evaluator_session_id: Option<String>,
    /// The owner attests that the linked execution's commits were reviewed and
    /// merged even though its worker never recorded a delivery declaration (for
    /// example, the declaration was lost in transit). The execution's run must
    /// already have finished. Settlement then ends the execution itself, records
    /// the settlement as owner-attested, and withdraws the execution's pending
    /// contract-stall asks, instead of refusing for the missing declaration.
    pub attested_without_declaration: bool,
}

/// One audited correction to a previously written merge stamp.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkStampCorrection {
    pub correction_id: i64,
    pub item_id: String,
    pub old_ref: String,
    /// Whether the prior stamp claimed integration. Absent on legacy payloads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_integrated: Option<bool>,
    pub new_ref: Option<String>,
    pub reason: String,
    pub restamped_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub corrected_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged_with_changes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_out: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_ref: Option<String>,
}

/// The verified values consumed by an audited merge-stamp correction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestampWorkItemInput {
    pub item_id: String,
    /// Set only after verifying a history rewrite against the repository's local branches.
    pub commit_map_sha256: Option<String>,
    pub idempotency_key: String,
    pub expected_state_version: i64,
    pub new_ref: Option<String>,
    pub reason: String,
    pub caller_session_id: Option<String>,
    pub merged_with_changes: Option<Vec<String>>,
    pub left_out: Option<Vec<String>>,
    pub accepted_ref: Option<String>,
}

/// The response returned for a stamp correction guarded by an expected state version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestampWorkItemOutcome {
    pub operation_id: String,
    pub outcome: String,
    pub phase: String,
    pub new_state_version: i64,
    pub resolved_merged_ref: Option<String>,
    pub affected_item_ids: Vec<String>,
    pub correction: WorkStampCorrection,
}
