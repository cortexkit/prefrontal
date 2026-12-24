use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests {
    use super::CampaignPhase;

    #[test]
    fn removed_experiment_phases_are_unknown_and_spec_phases_still_parse() {
        for token in [
            "plan",
            "approval",
            "acquire",
            "provision",
            "execute",
            "bank",
            "discuss",
            "teardown",
            "report",
        ] {
            assert_eq!(CampaignPhase::parse(token), None, "{token}");
            assert!(serde_json::from_str::<CampaignPhase>(&format!("\"{token}\"")).is_err());
        }
        for phase in [
            CampaignPhase::Classify,
            CampaignPhase::Gather,
            CampaignPhase::Clarify,
            CampaignPhase::Fanout,
            CampaignPhase::SpecRoundsPending,
            CampaignPhase::Merge,
            CampaignPhase::Synthesize,
            CampaignPhase::MintPending,
            CampaignPhase::Mint,
            CampaignPhase::Dispatch,
            CampaignPhase::Close,
            CampaignPhase::Done,
            CampaignPhase::Failed,
            CampaignPhase::Superseded,
        ] {
            assert_eq!(CampaignPhase::parse(phase.token()), Some(phase));
        }
        assert_eq!(crate::consult::ConsultKind::parse("campaign"), None);
    }
}

use crate::consult::LifecyclePhase;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CampaignPhase {
    Classify,
    Gather,
    Clarify,
    Fanout,
    SpecRoundsPending,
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

impl CampaignPhase {
    pub fn token(self) -> &'static str {
        match self {
            Self::Classify => "classify",
            Self::Gather => "gather",
            Self::Clarify => "clarify",
            Self::Fanout => "fanout",
            Self::SpecRoundsPending => "spec_rounds_pending",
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
            "fanout" => Self::Fanout,
            "spec_rounds_pending" => Self::SpecRoundsPending,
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
pub enum SpecHoldingReason {
    RoundsDeferredToLaterSlice,
    MintPending,
    EscalationParked,
}

impl SpecHoldingReason {
    pub fn token(self) -> &'static str {
        match self {
            Self::RoundsDeferredToLaterSlice => "rounds_deferred_to_later_slice",
            Self::MintPending => "mint_pending",
            Self::EscalationParked => "escalation_parked",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "rounds_deferred_to_later_slice" => Some(Self::RoundsDeferredToLaterSlice),
            "mint_pending" => Some(Self::MintPending),
            "escalation_parked" => Some(Self::EscalationParked),
            _ => None,
        }
    }
}

/// Durable ask markers for owner-fired spec recovery. Ask producers and refire
/// admission use these same identities: answering an ask does not repair a fold
/// or release its park; only a successful successor promotion does that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecRefireParkAsk {
    FindingDetail,
    MergeExhausted,
    RulingApplication,
    AggregatorCredit,
    SlicePlanAbsent,
    SlicePlanRejected,
    IntegrationRef,
    /// Round 0 seated fewer than two live panel members, and fewer than the
    /// roster asked for. The campaign stays parked before its first round until
    /// the owner answers "continue" (which opens the round and leaves the
    /// parking phases) or refires it.
    SeatingShortfall,
}

impl SpecRefireParkAsk {
    pub fn prefix(self) -> &'static str {
        match self {
            Self::FindingDetail => "spec-finding-detail-missing-",
            Self::MergeExhausted => "spec-merge-exhausted-",
            Self::RulingApplication => "spec-ruling-application-failed-",
            Self::AggregatorCredit => "spec-aggregator-credit-",
            Self::SlicePlanAbsent => "slice-plan-absent-",
            Self::SlicePlanRejected => "slice-plan-rejected-",
            Self::IntegrationRef => "spec-integration-ref-",
            Self::SeatingShortfall => "owner-loop-wall-",
        }
    }

    /// The ask id this park uses for `campaign_id`. A slice-plan rejection ask
    /// also embeds the names of the refusals that rejected the plan, so its id
    /// varies per rejection; `parks` matches it by pattern and this function
    /// does not build it.
    pub fn request_id(self, campaign_id: &str) -> String {
        match self {
            Self::SeatingShortfall => format!("{}{campaign_id}-seating", self.prefix()),
            _ => format!("{}{campaign_id}", self.prefix()),
        }
    }

    pub fn parks(self, phase: CampaignPhase, request_id: &str, campaign_id: &str) -> bool {
        self.matches_request(request_id, campaign_id)
            && match self {
                Self::FindingDetail => phase == CampaignPhase::Mint,
                Self::MergeExhausted => phase == CampaignPhase::Merge,
                Self::RulingApplication => {
                    matches!(phase, CampaignPhase::Fanout | CampaignPhase::Merge)
                }
                Self::AggregatorCredit => {
                    matches!(phase, CampaignPhase::Merge | CampaignPhase::Synthesize)
                }
                Self::SlicePlanAbsent => phase == CampaignPhase::Synthesize,
                Self::SlicePlanRejected => {
                    matches!(
                        phase,
                        CampaignPhase::Synthesize
                            | CampaignPhase::MintPending
                            | CampaignPhase::Mint
                    )
                }
                Self::IntegrationRef => phase == CampaignPhase::Mint,
                // Round 0 is seated from the phases before the first round.
                Self::SeatingShortfall => matches!(
                    phase,
                    CampaignPhase::Gather
                        | CampaignPhase::Clarify
                        | CampaignPhase::SpecRoundsPending
                ),
            }
    }

    pub fn matches_request(self, request_id: &str, campaign_id: &str) -> bool {
        match self {
            Self::SlicePlanRejected => request_id
                .strip_prefix(self.prefix())
                .and_then(|tail| tail.strip_suffix(&format!("-{campaign_id}")))
                .is_some_and(|classes| !classes.is_empty()),
            _ => request_id == self.request_id(campaign_id),
        }
    }

    pub const ALL: [Self; 8] = [
        Self::FindingDetail,
        Self::MergeExhausted,
        Self::RulingApplication,
        Self::AggregatorCredit,
        Self::SlicePlanAbsent,
        Self::SlicePlanRejected,
        Self::IntegrationRef,
        Self::SeatingShortfall,
    ];
}

impl From<CampaignPhase> for LifecyclePhase {
    fn from(value: CampaignPhase) -> Self {
        match value {
            CampaignPhase::Classify => Self::Classify,
            CampaignPhase::Gather => Self::Gather,
            CampaignPhase::Clarify => Self::Clarify,
            CampaignPhase::Fanout => Self::Fanout,
            CampaignPhase::SpecRoundsPending => Self::SpecRoundsPending,
            CampaignPhase::Merge => Self::Merge,
            CampaignPhase::Synthesize => Self::Synthesize,
            CampaignPhase::MintPending => Self::MintPending,
            CampaignPhase::Mint => Self::Mint,
            CampaignPhase::Dispatch => Self::Dispatch,
            CampaignPhase::Close => Self::Close,
            CampaignPhase::Done => Self::Done,
            CampaignPhase::Failed => Self::Failed,
            CampaignPhase::Superseded => Self::Superseded,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CampaignRecord {
    pub campaign_id: String,
    pub phase: CampaignPhase,
    pub phase_epoch: i64,
    pub spec_draft_path: Option<String>,
    pub spec_draft_digest: Option<String>,
    pub spec_complexity_estimate: Option<String>,
    pub spec_rigor_assessed: Option<String>,
    pub spec_rigor_user_ceiling: Option<String>,
    /// Optional live branch/ref used as the base for each spec slice at dispatch time.
    pub integration_ref: Option<String>,
    pub spec_rounds_used: i64,
    pub spec_round_cap: i64,
    /// The spec campaign whose folded document seeded this refire.
    pub refired_from: Option<String>,
    /// Owner decision that accepted an over-ceiling fold and makes this lineage unrefireable.
    pub spec_refire_block_reason: Option<String>,
    /// Source campaign whose evidence pack was reused after its pinned head matched.
    pub evidence_reused_from: Option<String>,
    pub spec_document_json: String,
    pub slice_plan_json: Option<String>,
    pub clarify_asks_used: i64,
    pub clarify_ask_cap: i64,
    pub clarifications_json: String,
    pub holding_reason: Option<SpecHoldingReason>,
    pub panel_policy_json: String,
    pub panel_context: Option<String>,
    pub frozen_base_sha: String,
    pub lease_owner_id: Option<String>,
    pub lease_generation: i64,
    pub lease_expires_at: Option<i64>,
    pub round_cursor: i64,
    pub evidence_watermark: Option<i64>,
    pub terminal_outcome: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}
crate::held_bytes!(CampaignRecord {
    campaign_id,
    spec_draft_path,
    spec_draft_digest,
    spec_complexity_estimate,
    spec_rigor_assessed,
    spec_rigor_user_ceiling,
    integration_ref,
    refired_from,
    spec_refire_block_reason,
    evidence_reused_from,
    spec_document_json,
    slice_plan_json,
    clarifications_json,
    panel_policy_json,
    panel_context,
    frozen_base_sha,
    lease_owner_id,
    terminal_outcome
});

impl CampaignRecord {
    /// True when the campaign is parked at an owner escalation. The store keeps
    /// such a campaign at phase `fanout` with the next round's panel pre-seated,
    /// so a later "continue" can resume it; the holding reason is what says the
    /// round is not running.
    pub fn is_escalation_parked(&self) -> bool {
        self.phase.is_escalation_parked(self.holding_reason)
    }

    /// The phase to show a reader. A campaign parked at escalation shows
    /// `escalation_parked`, never `fanout`: nothing is in flight.
    pub fn presented_phase_token(&self) -> &'static str {
        if self.is_escalation_parked() {
            SpecHoldingReason::EscalationParked.token()
        } else {
            self.phase.token()
        }
    }

    /// Spec rounds that actually ran. `round_cursor` of a parked campaign points
    /// at the pre-seated round that has not run, so it equals the number of
    /// rounds before it; parks written before the store stopped counting that
    /// pre-seated round read one high, and this caps them.
    pub fn spec_rounds_ran(&self) -> i64 {
        if self.is_escalation_parked() {
            self.spec_rounds_used.min(self.round_cursor.max(0))
        } else {
            self.spec_rounds_used
        }
    }
}

impl CampaignPhase {
    pub fn is_escalation_parked(self, holding_reason: Option<SpecHoldingReason>) -> bool {
        self == Self::Fanout && holding_reason == Some(SpecHoldingReason::EscalationParked)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromoteSpecClassificationInput {
    pub consult_id: String,
    pub expected_phase_epoch: i64,
    pub route_reason: String,
    pub draft_path: String,
    pub draft_digest: String,
    /// Complete immutable draft frame used as the round-zero folded document.
    /// Later round folds replace only their explicitly named sections.
    pub spec_document_json: String,
    pub complexity_estimate: String,
    pub rigor_assessed: String,
    pub rigor_user_ceiling: String,
    pub normalized_plan_json: String,
    /// Draft front-matter ref whose current commit becomes each slice's dispatch base.
    pub integration_ref: Option<String>,
    /// Draft front-matter `rounds_cap`, already clamped by the module to 4..=8.
    /// None keeps the schema default. Part of the reviewed document, so the cap
    /// is auditable from the draft rather than an out-of-band knob.
    pub rounds_cap: Option<i64>,
    /// Spec campaign whose accumulated round document seeded this draft.
    pub refired_from: Option<String>,
    /// Source campaign whose matching-head evidence pack should be copied at promotion.
    pub evidence_reused_from: Option<String>,
    /// Corrective owner notice to arm only when the superseded source has a
    /// successfully delivered park/resume reminder in its durable effect history.
    pub supersession_correction: Option<crate::consult::TerminalNotifyIntent>,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordClarificationAskInput {
    pub campaign_id: String,
    pub ask_id: String,
    pub question: String,
    pub context: String,
    pub parent_session_id: String,
    pub asked_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordClarificationAnswerInput {
    pub campaign_id: String,
    pub ask_id: String,
    pub answer: String,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordRouteDowngradeInput {
    pub consult_id: String,
    pub expected_phase_epoch: i64,
    pub reason: String,
    pub now: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationOutcome {
    Applied,
    ExistingIdentical,
    LostGeneration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CampaignFence {
    pub phase: CampaignPhase,
    pub round: i64,
    pub phase_epoch: i64,
    pub lease_generation: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkSpecRoundsInput {
    pub campaign_id: String,
    pub expected_generation: i64,
    pub expected_phase_epoch: i64,
    pub reason: SpecHoldingReason,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenSpecRoundInput {
    pub campaign_id: String,
    pub expected_generation: i64,
    pub expected_phase_epoch: i64,
    pub expected_phase: CampaignPhase,
    pub round: i64,
    pub panel: crate::consult::PanelRoundInput,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnterSpecMergeInput {
    pub campaign_id: String,
    pub expected_generation: i64,
    pub expected_phase_epoch: i64,
    pub round: i64,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnterSpecMintOnlyMergeInput {
    pub campaign_id: String,
    pub expected_generation: i64,
    pub expected_phase_epoch: i64,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleSpecMintOnlyAggregatorInput {
    pub campaign_id: String,
    pub expected_generation: i64,
    pub expected_phase_epoch: i64,
    pub aggregator_attempt_id: String,
    pub result_json: String,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordSpecRoundInput {
    pub campaign_id: String,
    pub expected_generation: i64,
    pub expected_phase_epoch: i64,
    pub round: i64,
    pub finding_counts_json: String,
    pub findings_json: String,
    pub accepted_sections_json: String,
    pub validation_json: String,
    pub aggregator_json: String,
    pub aggregator_attempt_id: String,
    pub document_json: String,
    pub next_phase: CampaignPhase,
    pub next_panel: Option<crate::consult::PanelRoundInput>,
    /// Owner-loop rounds treat the draft cap as a budget hint rather than a stop.
    pub ignore_round_cap: bool,
    /// Bank the next panel but hold it for the campaign owner's decision.
    pub owner_loop_escalated: bool,
    /// The terminal reason to record when `next_phase` is `Failed`. `None`
    /// keeps the round-cap reason `spec_round_failed`; a named reason (for
    /// example a fold refused because no gather succeeded) is what the
    /// campaign view and failure report show instead.
    pub failure_reason: Option<String>,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkSpecMintPendingInput {
    pub campaign_id: String,
    pub expected_generation: i64,
    pub expected_phase_epoch: i64,
    pub slice_plan_json: String,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecRoundRecord {
    pub campaign_id: String,
    pub round: i64,
    pub finding_counts_json: String,
    pub findings_json: String,
    pub accepted_sections_json: String,
    pub validation_json: String,
    pub aggregator_json: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordClarificationAssumptionInput {
    pub campaign_id: String,
    pub text: String,
    /// The clarification ask this assumption settles, when it settles one. The clarify
    /// drive's handled-set is keyed on ask_id, so an assumption recorded without it
    /// leaves the canceled ask permanently "unhandled" and the drive loops forever
    /// re-recording the identical assumption.
    pub ask_id: Option<String>,
    /// The gap text the ask carried, so the next-gap picker does not re-ask it.
    pub question: Option<String>,
    pub now: i64,
}

/// Pinned role material recorded for a campaign.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CampaignRolePinRecord {
    pub campaign_id: String,
    pub role_id: String,
    pub persona_kind: String,
    pub source_revision_hash: String,
    pub top_tier: String,
    pub context_hash: String,
    pub contract_hash: String,
    pub rendered_digest: String,
    pub bytes_utf8: String,
    pub pinned_at: i64,
    pub context_version: Option<String>,
    pub context_json: Option<String>,
    pub source_capture_json: Option<String>,
}

/// Immutable inputs retained beside a campaign pin so a newer decoder can
/// re-render the same authored source and frozen context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CampaignRolePinRetainedInputs {
    pub campaign_id: String,
    pub role_id: String,
    pub source_revision_hash: String,
    pub context_hash: String,
    pub context_version: String,
    pub context_json: String,
    pub source_capture_json: String,
}

/// Atomic replacement of a campaign pin's contract binding, without changing its role source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebindCampaignRolePinContractInput {
    pub campaign_id: String,
    pub role_id: String,
    pub source_revision_hash: String,
    pub context_hash: String,
    pub old_contract_hash: String,
    pub new_contract_hash: String,
    pub old_source_capture_json: String,
    pub new_source_capture_json: String,
    pub rendered_digest: String,
    pub bytes_utf8: String,
    pub reason: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CampaignRolePinContractEvent {
    pub event_id: String,
    pub campaign_id: String,
    pub role_id: String,
    pub source_revision_hash: String,
    pub context_hash: String,
    pub old_contract_hash: String,
    pub new_contract_hash: String,
    pub rendered_digest: String,
    pub reason: String,
    pub created_at: i64,
}
