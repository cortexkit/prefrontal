//! Atomically materialize spec work and transition the campaign to dispatch.

use super::*;
use prefrontal_core::work_graph::types::SliceWorkerDemand;

impl AlfonsoCoreStore {
    /// `mint_spec_graph`, also recording in the same transaction each edge mint
    /// added only because two slices' fences overlap. Every recorded wait must
    /// name an edge present in `input`, so the record never describes an edge
    /// the graph does not have.
    pub fn mint_spec_graph_with_fence_waits(
        &self,
        input: &MintGraphInput,
        fence: CampaignFence,
        now: i64,
        fence_waits: &[MintFenceWait],
    ) -> Result<MintGraphResult, WorkGraphStoreError> {
        self.mint_spec_graph_with_evidence(input, fence, now, fence_waits, None)
    }

    /// Persist resolved evidence in the same transaction that exposes slices to
    /// dispatch. Comparing the reviewed document prevents freezing stale prose.
    pub fn mint_spec_graph_with_evidence(
        &self,
        input: &MintGraphInput,
        fence: CampaignFence,
        now: i64,
        fence_waits: &[MintFenceWait],
        evidence_document: Option<(&str, &str)>,
    ) -> Result<MintGraphResult, WorkGraphStoreError> {
        self.mint_spec_graph_with_demand(
            input,
            fence,
            now,
            fence_waits,
            evidence_document,
            &SliceWorkerDemand::default(),
        )
    }

    /// Freeze evidence and slice demand before moving the campaign to dispatch.
    pub fn mint_spec_graph_with_demand(
        &self,
        input: &MintGraphInput,
        fence: CampaignFence,
        now: i64,
        fence_waits: &[MintFenceWait],
        evidence_document: Option<(&str, &str)>,
        demand: &SliceWorkerDemand,
    ) -> Result<MintGraphResult, WorkGraphStoreError> {
        validate_mint(input)?;
        validate_mint_fence_waits(input, fence_waits)?;
        if fence.phase != CampaignPhase::Mint {
            return Err(WorkGraphStoreError(
                "composed spec mint requires Mint phase".into(),
            ));
        }
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let current: Option<(String, i64, i64, i64, String, i64)> = tx
                .query_row(
                    "SELECT c.phase,c.phase_epoch,c.lease_generation,c.round_cursor,
                            authority.phase,authority.phase_epoch
                     FROM campaign c
                     JOIN consult authority ON authority.consult_id=c.campaign_id
                     WHERE c.campaign_id=?1 AND authority.consult_kind='spec'",
                    params![input.campaign_id],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                        ))
                    },
                )
                .optional()?;
            let Some((
                campaign_phase,
                campaign_epoch,
                generation,
                round,
                authority_phase,
                authority_epoch,
            )) = current
            else {
                return Err(rusqlite::Error::InvalidParameterName(
                    "composed spec mint requires a spec campaign".into(),
                ));
            };

            let graph_exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)",
                params![input.campaign_id, input.revision],
                |row| row.get(0),
            )?;
            if graph_exists
                && campaign_phase == CampaignPhase::Dispatch.token()
                && authority_phase == CampaignPhase::Dispatch.token()
            {
                if let Some((_, frozen)) = evidence_document {
                    let stored: String = tx.query_row(
                        "SELECT spec_document_json FROM campaign WHERE campaign_id=?1",
                        [&input.campaign_id], |row| row.get(0),
                    )?;
                    if stored != frozen {
                        return Err(rusqlite::Error::InvalidParameterName(
                            "spec mint replay changed frozen evidence".into(),
                        ));
                    }
                }
                if generation != fence.lease_generation
                    || campaign_epoch != fence.phase_epoch.saturating_add(1)
                    || authority_epoch != fence.phase_epoch.saturating_add(1)
                    || round != -1
                {
                    return Err(rusqlite::Error::InvalidParameterName(
                        "composed spec mint replay lost its campaign fence".into(),
                    ));
                }
                let result = mint_graph_tx(&tx, input, now)?;
                insert_mint_fence_waits_tx(&tx, input, fence_waits, now)?;
                crate::campaign::withdraw_obsolete_spec_park_asks_conn(&tx, &input.campaign_id, now)?;
                tx.commit()?;
                return Ok(result);
            }

            if campaign_phase != fence.phase.token()
                || authority_phase != fence.phase.token()
                || campaign_epoch != fence.phase_epoch
                || authority_epoch != fence.phase_epoch
                || generation != fence.lease_generation
                || round != fence.round
            {
                return Err(rusqlite::Error::InvalidParameterName(
                    "composed spec mint lost its campaign fence".into(),
                ));
            }
            if let Some((reviewed, frozen)) = evidence_document {
                if tx.execute(
                    "UPDATE campaign SET spec_document_json=?1 WHERE campaign_id=?2 AND spec_document_json=?3",
                    params![frozen, input.campaign_id, reviewed],
                )? != 1 {
                    return Err(rusqlite::Error::InvalidParameterName(
                        "spec document changed while freezing evidence".into(),
                    ));
                }
            }
            let result = mint_graph_tx(&tx, input, now)?;
            insert_mint_fence_waits_tx(&tx, input, fence_waits, now)?;
            if !result.replayed && !demand.is_empty() {
                let owner: Option<String> = tx.query_row(
                    "SELECT caller_session FROM consult WHERE consult_id=?1",
                    [&input.campaign_id], |row| row.get(0),
                )?;
                for ordinal in 1..=input.slices.len() {
                    let item = campaign_item_id(&input.campaign_id, input.revision, &format!("s{ordinal}"));
                    crate::slice_owner_addenda::upsert_slice_owner_demand_tx(
                        &tx, &item, owner.as_deref().unwrap_or_default(), demand, now,
                    )?;
                }
            }
            let authority_changed = tx.execute(
                "UPDATE consult SET phase='dispatch',round=-1,phase_epoch=phase_epoch+1,updated_at=?1
                 WHERE consult_id=?2 AND consult_kind='spec' AND phase='mint'
                   AND phase_epoch=?3",
                params![now, input.campaign_id, fence.phase_epoch],
            )?;
            if authority_changed != 1 {
                return Err(rusqlite::Error::InvalidParameterName(
                    "spec consult lost during composed mint".into(),
                ));
            }
            let follower_changed = tx.execute(
                "UPDATE campaign SET phase='dispatch',round_cursor=-1,phase_epoch=phase_epoch+1,
                 holding_reason=NULL,updated_at=?1
                 WHERE campaign_id=?2 AND phase='mint' AND round_cursor=?3
                   AND phase_epoch=?4 AND lease_generation=?5",
                params![
                    now,
                    input.campaign_id,
                    fence.round,
                    fence.phase_epoch,
                    fence.lease_generation
                ],
            )?;
            if follower_changed != 1 {
                return Err(rusqlite::Error::InvalidParameterName(
                    "campaign follower lost during composed mint".into(),
                ));
            }
            crate::campaign::withdraw_obsolete_spec_park_asks_conn(&tx, &input.campaign_id, now)?;
            tx.commit()?;
            Ok(result)
        })
        .map_err(err)
    }
}
