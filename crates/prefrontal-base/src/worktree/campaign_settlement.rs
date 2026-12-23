//! The check that a campaign slice's delivery is on the campaign's integration branch.

use super::settlement_ref::{resolve_merged_ref, MergedRefRead};
use super::{
    campaign_branch_tip, delivery_containment_tip, find_campaign_landing, is_ancestor,
    require_campaign_merge_at, CampaignLanding, GitEffectGuidance, PartialIntegrationPaths,
    Refusal,
};

pub(crate) struct CampaignSettlementInput<'a> {
    pub(crate) repo_path: &'a str,
    pub(crate) slice: &'a str,
    pub(crate) delivery_tip: &'a str,
    pub(crate) delivery_base: &'a str,
    pub(crate) merged_ref: &'a str,
    pub(crate) branch: &'a str,
    pub(crate) partial_paths: Option<PartialIntegrationPaths<'a>>,
    pub(crate) check_requested_ancestry: bool,
}

pub(crate) struct CampaignSettlementCheck {
    pub(crate) branch_tip: String,
    pub(crate) merged_commit: String,
    pub(crate) merged_ref_read: String,
    pub(crate) landing: CampaignLanding,
}

pub(crate) fn check_campaign_settlement(
    input: CampaignSettlementInput<'_>,
) -> Result<CampaignSettlementCheck, Refusal> {
    let (tip, merged) = resolve_campaign_landing_refs(&input)?;
    // When asked to settle the integration branch itself, use one ref read for
    // the expected head, the ancestry check and the landing search.
    let branch_tip = if merged.full_ref.as_deref() == Some(&format!("refs/heads/{}", input.branch))
    {
        merged.commit.clone()
    } else {
        campaign_branch_tip(input.repo_path, input.branch)?
    };
    require_campaign_merge_at(
        input.repo_path,
        input.slice,
        input.merged_ref,
        &merged.commit,
        input.branch,
        &branch_tip,
    )?;
    let landing =
        if input.check_requested_ancestry && is_ancestor(input.repo_path, &tip, &merged.commit)? {
            // Settlement checks the requested tree for ancestral deliveries.
            // The historical search is reserved for squash and rewrite equivalence.
            CampaignLanding::AtMergedRef
        } else {
            find_campaign_landing(&input, &tip, &merged, &branch_tip)?
        };
    Ok(CampaignSettlementCheck {
        branch_tip,
        merged_ref_read: merged.describe(input.repo_path, input.merged_ref),
        merged_commit: merged.commit,
        landing,
    })
}

pub(super) fn resolve_campaign_landing_refs(
    input: &CampaignSettlementInput<'_>,
) -> Result<(String, MergedRefRead), Refusal> {
    let (tip, _) = delivery_containment_tip(input.repo_path, input.delivery_tip)?;
    let base = Some(input.delivery_base.trim()).filter(|base| !base.is_empty());
    let merged = resolve_merged_ref(
        input.repo_path,
        input.merged_ref,
        Some(&tip),
        base,
        Some(input.branch),
        GitEffectGuidance::Settle,
    )?;
    Ok((tip, merged))
}
