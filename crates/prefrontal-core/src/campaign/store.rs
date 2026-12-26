use super::types::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CampaignStoreError(pub String);

impl std::fmt::Display for CampaignStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "campaign store: {}", self.0)
    }
}

impl std::error::Error for CampaignStoreError {}

pub type CampaignStoreResult<T> = Result<T, CampaignStoreError>;

pub trait CampaignStore: Send + Sync {
    fn get_campaign(&self, campaign_id: &str) -> CampaignStoreResult<Option<CampaignRecord>>;
    /// Return the live successor already spending this refire source, if one exists.
    fn live_spec_refire_successor(&self, source_id: &str) -> CampaignStoreResult<Option<String>>;
    fn stamp_spec_refire_blocked(
        &self,
        campaign_id: &str,
        reason: &str,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn promote_classification_to_spec(
        &self,
        input: &PromoteSpecClassificationInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn record_clarification_ask(
        &self,
        input: &RecordClarificationAskInput,
        ask_cap: i64,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn record_clarification_answer(
        &self,
        input: &RecordClarificationAnswerInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn record_clarification_assumption(
        &self,
        input: &RecordClarificationAssumptionInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn park_spec_rounds_pending(
        &self,
        input: &ParkSpecRoundsInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn open_spec_round(&self, input: &OpenSpecRoundInput) -> CampaignStoreResult<MutationOutcome>;
    fn enter_spec_merge(&self, input: &EnterSpecMergeInput)
        -> CampaignStoreResult<MutationOutcome>;
    fn enter_spec_mint_only_merge(
        &self,
        input: &EnterSpecMintOnlyMergeInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn settle_spec_mint_only_aggregator(
        &self,
        input: &SettleSpecMintOnlyAggregatorInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn record_spec_round(
        &self,
        input: &RecordSpecRoundInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn list_spec_rounds(&self, campaign_id: &str) -> CampaignStoreResult<Vec<SpecRoundRecord>>;
    fn park_spec_mint_pending(
        &self,
        input: &ParkSpecMintPendingInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn cancel_spec(
        &self,
        campaign_id: &str,
        expected_phase: CampaignPhase,
        expected_phase_epoch: i64,
        reason: &str,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome>;
    /// [`Self::cancel_spec`] that also files the owner's notice in the same
    /// transaction, so a campaign can't end without anybody being told.
    fn cancel_spec_with_notice(
        &self,
        campaign_id: &str,
        expected_phase: CampaignPhase,
        expected_phase_epoch: i64,
        reason: &str,
        notice: Option<&SpecFailureNotice>,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn record_campaign_route_downgrade(
        &self,
        input: &RecordRouteDowngradeInput,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn campaign_route_disposition_reason(
        &self,
        consult_id: &str,
    ) -> CampaignStoreResult<Option<String>>;
    fn acquire_campaign_lease(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        owner_id: &str,
        expires_at: i64,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn renew_campaign_lease(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        owner_id: &str,
        expires_at: i64,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn recover_campaign_lease(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        owner_id: &str,
        expires_at: i64,
        now: i64,
    ) -> CampaignStoreResult<Option<i64>>;
    fn transition_campaign(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        expected_phase: CampaignPhase,
        expected_phase_epoch: i64,
        next_phase: CampaignPhase,
        next_round: i64,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn mark_campaign_evidence_closed(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        watermark: i64,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome>;
    fn persist_campaign_role_pin(&self, pin: &CampaignRolePinRecord) -> CampaignStoreResult<()>;
    /// Replace a pin only if its source capture, revision, context, and contract still match.
    fn replace_campaign_role_pin(
        &self,
        previous: &CampaignRolePinRecord,
        pin: &CampaignRolePinRecord,
    ) -> CampaignStoreResult<bool>;
    fn retain_campaign_role_pin_inputs(
        &self,
        input: &CampaignRolePinRetainedInputs,
    ) -> CampaignStoreResult<()>;
    fn rebind_campaign_role_pin_contract(
        &self,
        input: &RebindCampaignRolePinContractInput,
    ) -> CampaignStoreResult<CampaignRolePinContractEvent>;
    fn list_campaign_role_pin_contract_events(
        &self,
        campaign_id: &str,
        role_id: &str,
    ) -> CampaignStoreResult<Vec<CampaignRolePinContractEvent>>;
    fn get_campaign_role_pin(
        &self,
        campaign_id: &str,
        role_id: &str,
    ) -> CampaignStoreResult<Option<CampaignRolePinRecord>>;
    fn list_campaign_role_pins(
        &self,
        campaign_id: &str,
    ) -> CampaignStoreResult<Vec<CampaignRolePinRecord>>;
    fn count_campaign_role_pins(
        &self,
        role_id: Option<&str>,
        campaign_id_prefix: Option<&str>,
    ) -> CampaignStoreResult<usize>;
}
