use std::collections::BTreeMap;

use prefrontal_core::ask::types::RecordAskInput;
use prefrontal_core::campaign::*;
use prefrontal_core::consult::{
    legal_transition, ConsultKind, KindTransition, LifecyclePhase, TransitionContext,
};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde_json::{json, Value};

use crate::{consult_usage::materialize_terminal_usage, AlfonsoCoreStore};

#[derive(Default)]
pub struct SpecSeatHistory {
    pub earlier_accepted_sections: Vec<String>,
    pub previous_findings: Option<String>,
}

const SPEC_SEAT_HISTORY: &str = "SELECT round,
        CASE WHEN round=?2-1 THEN findings_json ELSE accepted_sections_json END
    FROM spec_round WHERE campaign_id=?1 AND round<?2 ORDER BY round";

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static SPEC_SEAT_HISTORY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl AlfonsoCoreStore {
    /// Fetch only the history the next review prompt uses: earlier accepted
    /// edits and findings from the immediately preceding round, if it exists.
    pub fn spec_seat_history(
        &self,
        campaign_id: &str,
        round: i64,
    ) -> CampaignStoreResult<SpecSeatHistory> {
        #[cfg(any(test, feature = "test-support"))]
        SPEC_SEAT_HISTORY_READS.with(|count| count.set(count.get() + 1));
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(SPEC_SEAT_HISTORY)?;
            let mut rows = statement.query(params![campaign_id, round])?;
            let mut history = SpecSeatHistory::default();
            while let Some(row) = rows.next()? {
                if row.get::<_, i64>(0)? == round - 1 {
                    history.previous_findings = Some(row.get(1)?);
                } else {
                    history.earlier_accepted_sections.push(row.get(1)?);
                }
            }
            Ok(history)
        })
        .map_err(err)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn spec_seat_history_reads_for_test(&self) -> usize {
        SPEC_SEAT_HISTORY_READS.with(std::cell::Cell::get)
    }

    /// Read the current fold with its latest committed round in one snapshot.
    pub fn latest_spec_round_fold(
        &self,
        campaign_id: &str,
    ) -> CampaignStoreResult<Option<(i64, String)>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT r.round, c.spec_document_json FROM spec_round r
                 JOIN campaign c ON c.campaign_id = r.campaign_id
                 WHERE r.campaign_id = ?1 ORDER BY r.round DESC LIMIT 1",
                [campaign_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
        })
        .map_err(err)
    }

    /// The exact settled-slice snapshot used to validate a branch change.
    pub fn settled_campaign_slice_refs(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<(String, Option<String>)>, String> {
        self.with_conn(|conn| settled_campaign_slice_refs_conn(conn, campaign_id))
            .map_err(|error| error.to_string())
    }

    pub fn set_campaign_integration_ref(
        &self,
        campaign_id: &str,
        previous: Option<&str>,
        branch: &str,
        checked_slices: &[(String, Option<String>)],
        now: i64,
    ) -> Result<(), String> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, rusqlite::TransactionBehavior::Immediate)?;
            // A concurrent settle or restamp invalidates the Git proof made before
            // this transaction. Refuse rather than switch under unchecked slices.
            if settled_campaign_slice_refs_conn(&tx, campaign_id)? != checked_slices {
                return Err(rusqlite::Error::InvalidParameterName("campaign settlements changed; re-read and retry integrate".into()));
            }
            if tx.execute("UPDATE campaign SET integration_ref=?2,updated_at=?3 WHERE campaign_id=?1 AND integration_ref IS ?4", params![campaign_id, branch, now, previous])? != 1 {
                return Err(rusqlite::Error::InvalidParameterName("campaign integration ref changed; re-read and retry integrate".into()));
            }
            // Keep the source's evidence snapshot intact for audit. This fire-local
            // marker asks its refire to resolve the selected branch anew, even when
            // integrate reasserts the same branch after its tip has moved. It is not
            // copied to the successor, whose new evidence pin is stable again.
            tx.execute("UPDATE consult SET prompt_json=json_set(prompt_json,'$.specEvidenceRepinIntegrationRef',?2),updated_at=?3 WHERE consult_id=?1", params![campaign_id, branch, now])?;
            if previous != Some(branch) {
                // Invalidate settlement proofs read against the old branch. The
                // settle transaction already fences on each item's state version.
                tx.execute("UPDATE work_items SET state_version=state_version+1,updated_at=?2 WHERE campaign_id=?1", params![campaign_id, now])?;
            }
            tx.commit_input()
        }).map_err(|error| error.to_string())
    }
    fn recover_campaign_lease_with_probe(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        owner_id: &str,
        expires_at: i64,
        now: i64,
        probe: impl FnOnce(Option<&str>) -> bool,
    ) -> CampaignStoreResult<Option<i64>> {
        let previous_owner: Option<String> = self
            .with_conn(|conn| {
                conn.query_row(
                "SELECT lease_owner_id FROM campaign WHERE campaign_id=?1 AND lease_generation=?2",
                params![campaign_id, expected_generation],
                |row| row.get(0),
            ).optional().map(Option::flatten)
            })
            .map_err(err)?;
        // Release the connection before probing the OS. The owner and generation
        // fences below prevent a stale verdict from replacing a different owner.
        let dead_owner = probe(previous_owner.as_deref());
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let changed = tx.execute(
                "UPDATE campaign SET lease_generation=lease_generation+1,lease_owner_id=?1,
                 lease_expires_at=?2,updated_at=?3
                 WHERE campaign_id=?4 AND lease_generation=?5 AND lease_owner_id IS ?7
                   AND (lease_expires_at IS NULL OR lease_expires_at<=?3 OR ?6)",
                params![
                    owner_id,
                    expires_at,
                    now,
                    campaign_id,
                    expected_generation,
                    dead_owner,
                    previous_owner
                ],
            )?;
            if changed == 0 {
                return Ok(None);
            }
            tx.commit_input()?;
            Ok(Some(expected_generation + 1))
        })
        .map_err(err)
    }
}

fn settled_campaign_slice_refs_conn(
    conn: &rusqlite::Connection,
    campaign_id: &str,
) -> rusqlite::Result<Vec<(String, Option<String>)>> {
    let mut statement = conn.prepare("SELECT wi.id,COALESCE((SELECT verifier.merged_ref FROM work_items verifier WHERE verifier.campaign_id=wi.campaign_id AND verifier.campaign_role=wi.campaign_role || 'v'),wi.merged_ref,(SELECT saga.resolved_merged_ref FROM work_settlement_saga saga WHERE saga.item_id=wi.id AND saga.outcome='settled' ORDER BY saga.created_at DESC LIMIT 1)) FROM work_items wi WHERE wi.campaign_id=?1 AND wi.status='done' AND wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT GLOB '*v' ORDER BY wi.id")?;
    let rows = statement.query_map([campaign_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
    rows.collect()
}

fn err(value: impl std::fmt::Display) -> CampaignStoreError {
    CampaignStoreError(value.to_string())
}

fn validate_timestamp(timestamp: i64) -> CampaignStoreResult<()> {
    if timestamp >= 1_000_000_000_000 {
        return Ok(());
    }
    #[cfg(test)]
    if timestamp < 1_000_000_000 {
        return Ok(());
    }
    Err(err(format!(
        "campaign timestamp {timestamp} must use epoch milliseconds"
    )))
}

fn invariant(value: impl std::fmt::Display) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(err(value)))
}

/// Whether the campaign's notice is already recorded as `notify` describes it.
/// Campaign notices are inbox items; the check is the inbox's.
fn notify_intent_matches(
    conn: &Transaction<'_>,
    campaign_id: &str,
    notify: &prefrontal_core::consult::TerminalNotifyIntent,
) -> rusqlite::Result<bool> {
    crate::inbox::campaign_notice_matches_tx(conn, campaign_id, notify)
}

/// Insert the campaign's notice for its caller as an inbox item, in the
/// campaign's transaction. No inbox outcome fails the transaction; refusals
/// and unresolvable callers are logged and counted as alarms.
fn insert_notify_intent(
    conn: &Transaction<'_>,
    campaign_id: &str,
    notify: &prefrontal_core::consult::TerminalNotifyIntent,
    now: i64,
) -> rusqlite::Result<()> {
    crate::inbox::insert_campaign_notice_tx(conn, campaign_id, notify, now)?;
    Ok(())
}

fn parse_phase(value: String) -> rusqlite::Result<CampaignPhase> {
    CampaignPhase::parse(&value).ok_or_else(|| invariant(format!("invalid campaign phase {value}")))
}

#[cfg(test)]
mod phase_parse_tests {
    #[test]
    fn removed_experiment_phase_uses_the_existing_unknown_value_error() {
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
            let error = super::parse_phase(token.into()).unwrap_err();
            assert!(error
                .to_string()
                .contains(&format!("invalid campaign phase {token}")));
        }
    }
}

fn parse_spec_holding_reason(value: Option<String>) -> rusqlite::Result<Option<SpecHoldingReason>> {
    value
        .map(|value| {
            SpecHoldingReason::parse(&value)
                .ok_or_else(|| invariant(format!("invalid spec holding reason {value}")))
        })
        .transpose()
}

#[cfg(any(test, feature = "test-support"))]
pub fn campaign_decode_count_for_test() -> usize {
    crate::consult::CAMPAIGN_DECODES.with(std::cell::Cell::get)
}

fn row_to_campaign(row: &Row<'_>) -> rusqlite::Result<CampaignRecord> {
    #[cfg(any(test, feature = "test-support"))]
    crate::consult::CAMPAIGN_DECODES.with(|n| n.set(n.get() + 1));
    let frozen_base_sha: Option<String> = row.get("frozen_base_sha")?;
    Ok(CampaignRecord {
        campaign_id: row.get("campaign_id")?,
        phase: parse_phase(row.get("phase")?)?,
        phase_epoch: row.get("phase_epoch")?,
        spec_draft_path: row.get("spec_draft_path")?,
        spec_draft_digest: row.get("spec_draft_digest")?,
        spec_complexity_estimate: row.get("spec_complexity_estimate")?,
        spec_rigor_assessed: row.get("spec_rigor_assessed")?,
        spec_rigor_user_ceiling: row.get("spec_rigor_user_ceiling")?,
        integration_ref: row.get("integration_ref")?,
        spec_rounds_used: row.get("spec_rounds_used")?,
        spec_round_cap: row.get("spec_round_cap")?,
        refired_from: row.get("refired_from")?,
        spec_refire_block_reason: row.get("spec_refire_block_reason")?,
        evidence_reused_from: row.get("evidence_reused_from")?,
        spec_document_json: row.get("spec_document_json")?,
        slice_plan_json: row.get("slice_plan_json")?,
        clarify_asks_used: row.get("clarify_asks_used")?,
        clarify_ask_cap: row.get("clarify_ask_cap")?,
        clarifications_json: row
            .get::<_, Option<String>>("clarifications_json")?
            .unwrap_or_else(|| "[]".to_string()),
        holding_reason: parse_spec_holding_reason(row.get("holding_reason")?)?,
        panel_policy_json: row
            .get::<_, Option<String>>("panel_policy_json")?
            .unwrap_or_default(),
        panel_context: row.get("panel_context")?,
        frozen_base_sha: frozen_base_sha.unwrap_or_default(),
        lease_owner_id: row.get("lease_owner_id")?,
        lease_generation: row.get("lease_generation")?,
        lease_expires_at: row.get("lease_expires_at")?,
        round_cursor: row.get("round_cursor")?,
        evidence_watermark: row.get("evidence_watermark")?,
        terminal_outcome: row.get("terminal_outcome")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

const SELECT_CAMPAIGN: &str = "SELECT campaign_id,phase,phase_epoch,spec_draft_path,spec_draft_digest,spec_complexity_estimate,spec_rigor_assessed,spec_rigor_user_ceiling,integration_ref,spec_rounds_used,spec_round_cap,refired_from,spec_refire_block_reason,evidence_reused_from,spec_document_json,slice_plan_json,clarify_asks_used,clarify_ask_cap,clarifications_json,holding_reason,panel_policy_json,panel_context,frozen_base_sha,lease_owner_id,lease_generation,lease_expires_at,round_cursor,evidence_watermark,terminal_outcome,created_at,updated_at FROM campaign";

pub(crate) fn get_campaign_conn(
    conn: &Connection,
    campaign_id: &str,
) -> rusqlite::Result<Option<CampaignRecord>> {
    let Some(mut campaign) = conn
        .query_row(
            &format!("{SELECT_CAMPAIGN} WHERE campaign_id=?1 AND archived_at IS NULL"),
            params![campaign_id],
            row_to_campaign,
        )
        .optional()?
    else {
        return Ok(None);
    };
    let (kind, phase, round, epoch): (String, String, i64, i64) = conn.query_row(
        "SELECT consult_kind,phase,round,phase_epoch FROM consult WHERE consult_id=?1",
        params![campaign_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    if kind != "spec" {
        return Err(invariant(
            "campaign follower belongs to a non-campaign consult",
        ));
    }
    campaign.phase = parse_phase(phase)?;
    campaign.round_cursor = round;
    campaign.phase_epoch = epoch;
    Ok(Some(campaign))
}

pub struct CampaignLeaseState {
    pub owner_id: Option<String>,
    pub generation: i64,
    pub expires_at: Option<i64>,
}

pub struct WorkShowCampaign {
    pub epic_title: Option<String>,
    pub phase: &'static str,
    pub rounds_used: i64,
    pub rounds_cap: i64,
    pub panel_policy_json: String,
    pub round_zero: Option<WorkShowRoundZero>,
}

pub struct WorkShowRoundZero {
    pub panel_json: String,
    pub selection_meta_json: Option<String>,
    pub classified_plan_json: Option<String>,
}

impl AlfonsoCoreStore {
    /// Fetch only the fields used for the campaign line of a single work item.
    pub fn work_show_campaign(
        &self,
        campaign_id: &str,
    ) -> CampaignStoreResult<Option<WorkShowCampaign>> {
        self.with_read(|conn| {
            // Choose the latest revision across all roles first: if it has no
            // epic, the display falls back to the current item, not an older epic.
            conn.prepare_cached(
                "SELECT c.consult_kind,c.phase,c.round,f.holding_reason,f.spec_rounds_used,
                        f.spec_round_cap,f.panel_policy_json,w.title,p.panel_json,p.selection_meta_json,
                        CASE WHEN p.round=0 THEN c.classified_plan_json END
                 FROM campaign f
                 LEFT JOIN consult c ON c.consult_id=f.campaign_id
                 LEFT JOIN panel_round p ON p.consult_id=c.consult_id AND p.round=0
                 LEFT JOIN work_items w ON w.campaign_id=?1 AND w.campaign_role='e'
                    AND w.campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
                 WHERE f.campaign_id=?1 AND f.archived_at IS NULL",
            )?
            .query_row([campaign_id], |row| {
                if row.get::<_, String>(0)? != "spec" {
                    return Err(invariant(
                        "campaign follower belongs to a non-campaign consult",
                    ));
                }
                let phase = parse_phase(row.get(1)?)?;
                let parked = phase.is_escalation_parked(parse_spec_holding_reason(row.get(3)?)?);
                let used: i64 = row.get(4)?;
                let round_zero = match (row.get(8), row.get(9)) {
                    (Ok(Some(panel_json)), Ok(selection_meta_json)) => Some(WorkShowRoundZero {
                        panel_json,
                        selection_meta_json,
                        classified_plan_json: row.get(10).ok().flatten(),
                    }),
                    _ => None,
                };
                Ok(WorkShowCampaign {
                    epic_title: row.get(7).ok().flatten(),
                    phase: if parked { SpecHoldingReason::EscalationParked.token() } else { phase.token() },
                    rounds_used: if parked { used.min(row.get::<_, i64>(2)?.max(0)) } else { used },
                    rounds_cap: row.get(5)?,
                    panel_policy_json: row.get::<_, Option<String>>(6)?.unwrap_or_default(),
                    round_zero,
                })
            })
            .optional()
        })
        .map_err(err)
    }

    /// Only live followers contribute campaign status. The consult owns phase
    /// and round; the follower owns the draft and owner-loop fields.
    pub fn spec_status_campaign(
        &self,
        campaign_id: &str,
    ) -> CampaignStoreResult<Option<crate::spec_status::SpecStatusCampaign>> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT c.consult_kind,c.phase,c.round,f.spec_draft_path,f.spec_rounds_used,
                        f.holding_reason,f.terminal_outcome
                 FROM campaign f JOIN consult c ON c.consult_id=f.campaign_id
                 WHERE f.campaign_id=?1 AND f.archived_at IS NULL",
            )?
            .query_row([campaign_id], |row| {
                if row.get::<_, String>(0)? != "spec" {
                    return Err(invariant(
                        "campaign follower belongs to a non-campaign consult",
                    ));
                }
                Ok(crate::spec_status::SpecStatusCampaign {
                    phase: parse_phase(row.get(1)?)?,
                    round_cursor: row.get(2)?,
                    spec_draft_path: row.get(3)?,
                    spec_rounds_used: row.get(4)?,
                    holding_reason: parse_spec_holding_reason(row.get(5)?)?,
                    terminal_outcome: row.get(6)?,
                })
            })
            .optional()
        })
        .map_err(err)
    }

    /// Read a live campaign follower's lease without materializing its document or plan.
    pub fn campaign_lease_state(
        &self,
        campaign_id: &str,
    ) -> CampaignStoreResult<Option<CampaignLeaseState>> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT cp.lease_owner_id,cp.lease_generation,cp.lease_expires_at,
                        c.consult_kind,c.phase
                 FROM campaign cp JOIN consult c ON c.consult_id=cp.campaign_id
                 WHERE cp.campaign_id=?1 AND cp.archived_at IS NULL",
                [campaign_id],
                |row| {
                    if row.get::<_, String>(3)? != "spec" {
                        return Err(invariant(
                            "campaign follower belongs to a non-campaign consult",
                        ));
                    }
                    parse_phase(row.get(4)?)?;
                    Ok(CampaignLeaseState {
                        owner_id: row.get(0)?,
                        generation: row.get(1)?,
                        expires_at: row.get(2)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }
}

fn spec_resume_reminder_match_sql() -> &'static str {
    "((instr(effect_id, 'notify-owner-loop-escalation-' || ?1 || '-r') = 1)
       OR (instr(effect_id, 'notify-owner-loop-park-consumed-' || ?1 || '-r') = 1)
       OR (json_type(CASE WHEN json_valid(payload_json) THEN payload_json ELSE '{}' END,'$.ask_reminder')='object' AND instr(payload_json, ?1) > 0
           AND instr(lower(payload_json), 'refire') > 0))"
}

const SPEC_REFIRE_LIVE_SUCCESSOR_EXISTS: &str = "spec_refire_live_successor_exists";
const SPEC_REFIRE_SUPERSESSION: &str = "spec_refire_supersession";
const SPEC_REFIRE_SUPERSESSION_RELEASED: &str = "spec_refire_supersession_released";

fn spec_canceled_before_first_round_conn(
    conn: &Connection,
    campaign_id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM campaign c JOIN consult q ON q.consult_id=c.campaign_id
         WHERE c.campaign_id=?1 AND q.phase='failed' AND c.terminal_outcome='canceled'
           AND c.spec_rounds_used=0
           AND NOT EXISTS(SELECT 1 FROM panel_round WHERE consult_id=?1)
           AND NOT EXISTS(SELECT 1 FROM spec_round WHERE campaign_id=?1))",
        [campaign_id],
        |row| row.get(0),
    )
}

fn spec_refire_superseding_successor_conn(
    conn: &Connection,
    source: &CampaignRecord,
) -> rusqlite::Result<Option<String>> {
    if source.phase != CampaignPhase::Superseded {
        return Ok(None);
    }
    let event: Option<(String, String)> = conn
        .query_row(
            "SELECT trigger,json_extract(payload_text,'$.successor') FROM spec_decision
         WHERE campaign_id=?1 AND kind='override' AND round_index=0
           AND trigger IN (?2,?3) ORDER BY seq DESC LIMIT 1",
            params![
                source.campaign_id,
                SPEC_REFIRE_SUPERSESSION,
                SPEC_REFIRE_SUPERSESSION_RELEASED
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    match event {
        Some((trigger, _)) if trigger == SPEC_REFIRE_SUPERSESSION_RELEASED => Ok(None),
        Some((_, successor)) => Ok(Some(successor)),
        None => source
            .terminal_outcome
            .as_deref()
            .and_then(|reason| reason.strip_prefix("superseded by "))
            .map(|id| Some(id.to_string()))
            .ok_or_else(|| invariant("superseded spec source has no successor proof")),
    }
}

fn record_spec_refire_supersession_tx(
    tx: &Transaction<'_>,
    source_id: &str,
    successor_id: &str,
    released: bool,
    now: i64,
) -> rusqlite::Result<()> {
    crate::spec_decision::insert_spec_decision_conn(tx, &crate::spec_decision::InsertSpecDecisionInput {
        campaign_id: source_id.to_string(), round_index: 0,
        kind: crate::spec_decision::SpecDecisionKind::Override, verdict: None,
        trigger: Some(if released { SPEC_REFIRE_SUPERSESSION_RELEASED } else { SPEC_REFIRE_SUPERSESSION }.to_string()),
        trajectory_json: "[]".to_string(), novelty_rate: None,
        chair_supply_ids_json: "[]".to_string(), section_citations_json: "[]".to_string(),
        payload_text: serde_json::json!({
            "successor": successor_id,
            "reason": if released { "successor canceled before its first panel round; source may be refired" } else { "source superseded by promoted successor" },
        }).to_string(),
        actor: "system".to_string(), created_at_ms: now,
    })?;
    Ok(())
}

// Separate the two lineage authorities so each branch can seek its own index.
// UNION preserves one candidate per consult when both authorities name it.
const LIVE_SPEC_REFIRE_SUCCESSOR_SQL: &str =
    "SELECT consult_id FROM (
         SELECT q.consult_id,q.created_at
         FROM campaign c JOIN consult q ON q.consult_id=c.campaign_id
         WHERE c.refired_from=?1 AND q.phase NOT IN ('done','failed','superseded')
         UNION
         SELECT q.consult_id,q.created_at FROM consult q
         WHERE json_extract(CASE WHEN json_valid(q.prompt_json) THEN q.prompt_json ELSE '{}' END,'$.refiredFrom')=?1
           AND q.phase NOT IN ('done','failed','superseded')
     ) WHERE (?2 IS NULL OR consult_id!=?2)
     ORDER BY created_at,consult_id LIMIT 1";

pub(crate) fn live_spec_refire_successor_conn(
    conn: &Connection,
    source_id: &str,
    excluding_successor_id: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        LIVE_SPEC_REFIRE_SUCCESSOR_SQL,
        params![source_id, excluding_successor_id],
        |row| row.get(0),
    )
    .optional()
}

fn supersede_spec_refire_source_tx(
    tx: &Transaction<'_>,
    source_id: &str,
    successor_id: &str,
    wall_ask: Option<&str>,
    correction: Option<&prefrontal_core::consult::TerminalNotifyIntent>,
    now: i64,
) -> rusqlite::Result<()> {
    if source_id == successor_id {
        return Err(invariant("spec refire source cannot be its own successor"));
    }
    // The successor row is already present in this transaction. Excluding it makes
    // this query the one-live-successor admission fence: SQLite serializes writers,
    // so a racing promotion observes the committed winner before it can commit.
    if let Some(existing_id) = live_spec_refire_successor_conn(tx, source_id, Some(successor_id))? {
        return Err(invariant(format!(
            "{SPEC_REFIRE_LIVE_SUCCESSOR_EXISTS}: campaign {source_id} already has a live successor, {existing_id}, so nothing was refired. Send your rulings to {existing_id} instead: answer its parked question, or refire it once it has stopped."
        )));
    }
    let source = get_campaign_conn(tx, source_id)?
        .ok_or_else(|| invariant("spec refire source campaign disappeared"))?;
    let source_kind: String = tx.query_row(
        "SELECT consult_kind FROM consult WHERE consult_id=?1",
        params![source_id],
        |row| row.get(0),
    )?;
    if source_kind != "spec" {
        return Err(invariant("spec refire source is not a spec consult"));
    }
    if let Some(ask) = wall_ask {
        if !spec_refire_wall_is_current_conn(tx, source_id, ask)? {
            return Err(invariant("This wall question is no longer current: the campaign moved on, or another answer was already applied. Read the campaign with work(action=\"show\") and answer its current question."));
        }
    }
    if source.phase == CampaignPhase::Superseded {
        if let Some(existing_id) = spec_refire_superseding_successor_conn(tx, &source)? {
            return Err(invariant(format!(
                "spec refire source is superseded by {existing_id}"
            )));
        }
        record_spec_refire_supersession_tx(tx, source_id, successor_id, false, now)?;
        return Ok(());
    }
    if source.phase.is_terminal() {
        return Ok(());
    }
    // Answer persistence and owner-decision consumption precede the fold
    // transition. Fence both boundaries inside the lineage transaction so a
    // racing refire cannot replace a fold the owner has already chosen to mint.
    let unanswered_drive: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE asker_session_id=?1
         AND request_id IN (?2,?3) AND answer IS NOT NULL AND consumed_at IS NULL
         AND canceled_at IS NULL AND auto_proceeded_at IS NULL)",
        params![
            source_id,
            format!(
                "owner-loop-{source_id}-r{}",
                source.round_cursor.saturating_sub(1).max(0)
            ),
            format!(
                "owner-loop-{source_id}-mint-r{}",
                source.round_cursor.saturating_sub(1).max(0)
            )
        ],
        |row| row.get(0),
    )?;
    if unanswered_drive || crate::spec_decision::spec_owner_mint_pending_conn(tx, source_id)? {
        return Err(invariant(format!(
            "Campaign {source_id} has an owner answer or mint awaiting completion; refire is refused until it finishes."
        )));
    }
    if wall_ask.is_none() && !spec_campaign_owner_parked_conn(tx, source_id)? {
        return Err(invariant(format!(
            "spec refire source left its eligible parked phase before promotion: source {source_id} phase={}, holding_reason={}. The source was not superseded. Wait for an owner recovery ask or cancel the source, then refire it with the same rulings; do not refire the failed successor",
            source.phase.token(),
            source.holding_reason.map(|reason| reason.token()).unwrap_or("none"),
        )));
    }
    // A provider wall may still own a sent run or a prepared retry. Retire it
    // only inside the same transaction that replaces the source campaign.
    if wall_ask.is_some() {
        crate::consult::settle_spec_parked_attempts_tx(tx, source_id, now)?;
    }

    // Refire admission refuses sources with prepared, sent, or canceling attempts. Recheck that
    // quiet-source invariant inside the lineage transaction so supersession cannot race a wake.
    let pending_attempts: i64 = tx.query_row(
        "SELECT COUNT(*) FROM llm_attempt
         WHERE consult_id=?1 AND state IN ('prepared','sent','canceling')",
        params![source_id],
        |row| row.get(0),
    )?;
    if pending_attempts != 0 {
        return Err(invariant(
            "spec refire source became busy before lineage promotion",
        ));
    }

    let delivered_at: Option<i64> = tx.query_row(
        &format!(
            "SELECT MAX(settled_at) FROM effect_intent
             WHERE {} AND status='completed' AND settled_at IS NOT NULL",
            spec_resume_reminder_match_sql()
        ),
        params![source_id],
        |row| row.get(0),
    )?;
    // A reminder that names a stale action is worse than no reminder: it spends the owner's
    // trust on a wrong instruction. Retire the source's unsettled reminder effects inside the
    // lineage transaction, before any reconciler can redrive them against the superseded source.
    tx.execute(
        &format!(
            "UPDATE effect_intent
             SET status='superseded', terminal_reason='spec_refire_source_superseded',
                 settled_at=COALESCE(settled_at, ?2), next_reconcile_at=NULL
             WHERE {} AND status IN ('sent_pending','outcome_unknown')",
            spec_resume_reminder_match_sql()
        ),
        params![source_id, now],
    )?;

    let reason = format!("superseded by {successor_id}");
    let authority = tx.execute(
        "UPDATE consult
         SET phase='superseded',round=-1,phase_epoch=phase_epoch+1,
             terminal_reason=?1,updated_at=?2
         WHERE consult_id=?3 AND consult_kind='spec' AND phase=?4 AND phase_epoch=?5
           AND NOT EXISTS (
             SELECT 1 FROM llm_attempt a WHERE a.consult_id=?3
               AND a.state IN ('prepared','sent','canceling')
           )",
        params![
            reason,
            now,
            source_id,
            source.phase.token(),
            source.phase_epoch
        ],
    )?;
    if authority != 1 {
        return Err(invariant(
            "spec refire source authority changed during supersession",
        ));
    }
    let follower = tx.execute(
        "UPDATE campaign
         SET phase='superseded',round_cursor=-1,phase_epoch=phase_epoch+1,
             terminal_outcome=?1,holding_reason=NULL,lease_owner_id=NULL,
             lease_expires_at=NULL,updated_at=?2
         WHERE campaign_id=?3 AND phase=?4 AND phase_epoch=?5",
        params![
            reason,
            now,
            source_id,
            source.phase.token(),
            source.phase_epoch
        ],
    )?;
    if follower != 1 {
        return Err(invariant(
            "spec refire source follower lost during supersession",
        ));
    }
    record_spec_refire_supersession_tx(tx, source_id, successor_id, false, now)?;
    materialize_terminal_usage(tx, source_id, "superseded", &reason, now)?;
    withdraw_obsolete_spec_park_asks_conn(tx, source_id, now)?;
    tx.execute(
        "UPDATE ask_requests
         SET canceled_at=?1,
             resolution_at=MAX(?1,COALESCE(answered_at,0),COALESCE(auto_proceeded_at,0))
         WHERE asker_session_id=?2 AND consumed_at IS NULL AND canceled_at IS NULL",
        params![now, source_id],
    )?;
    crate::consult::finish_consult_pauses_and_asks_tx(tx, source_id, now)?;
    if delivered_at.is_some() {
        let correction = correction.ok_or_else(|| {
            invariant("delivered spec resume reminder has no supersession correction intent")
        })?;
        if !notify_intent_matches(tx, source_id, correction)? {
            insert_notify_intent(tx, source_id, correction, now)?;
        }
    }
    Ok(())
}

fn generation_matches(
    conn: &Connection,
    campaign_id: &str,
    expected_generation: i64,
) -> rusqlite::Result<bool> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM consult c JOIN campaign p ON p.campaign_id=c.consult_id
         WHERE p.campaign_id=?1 AND p.lease_generation=?2 AND c.consult_kind='spec'
           AND c.phase=p.phase AND c.round=p.round_cursor AND c.phase_epoch=p.phase_epoch",
        params![campaign_id, expected_generation],
        |row| row.get(0),
    )?;
    Ok(count == 1)
}

fn require_generation(
    tx: &Transaction<'_>,
    campaign_id: &str,
    expected_generation: i64,
) -> rusqlite::Result<()> {
    if generation_matches(tx, campaign_id, expected_generation)? {
        Ok(())
    } else {
        Err(invariant("campaign lease generation was lost"))
    }
}

fn changed_outcome(changed: usize) -> MutationOutcome {
    if changed == 1 {
        MutationOutcome::Applied
    } else {
        MutationOutcome::LostGeneration
    }
}

fn transition_context(
    tx: &Transaction<'_>,
    campaign: &CampaignRecord,
    next_round: i64,
) -> rusqlite::Result<TransitionContext> {
    let round = campaign.round_cursor;
    // Validation-only specs use their durable final synthesis row as the
    // normal report persistence point. The marker and row are read inside the
    // same transaction as the phase CAS, so a replay cannot commit Done before
    // both facts exist.
    let validation_only: bool = tx
        .query_row(
            "SELECT validation_only!=0 FROM spec_validation WHERE consult_id=?1",
            params![campaign.campaign_id],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(false);
    let validation_report_ready: bool = validation_only
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM synthesis_result WHERE consult_id=?1)",
            params![campaign.campaign_id],
            |row| row.get(0),
        )?;
    let gatherer_failed: bool = tx.query_row(
        "SELECT gatherer_failed!=0 FROM consult WHERE consult_id=?1",
        params![campaign.campaign_id],
        |row| row.get(0),
    )?;
    Ok(TransitionContext {
        round,
        next_round,
        classified: true,
        evidence_closed: campaign.evidence_watermark.is_some() || gatherer_failed,
        plan_ready: false,
        round_banked: false,
        report_ready: validation_report_ready,
        validation_only,
        ..Default::default()
    })
}

impl CampaignStore for AlfonsoCoreStore {
    fn get_campaign(&self, campaign_id: &str) -> CampaignStoreResult<Option<CampaignRecord>> {
        self.with_read(|conn| self.cached_campaign_conn(conn, campaign_id))
            .map_err(err)
    }

    fn live_spec_refire_successor(&self, source_id: &str) -> CampaignStoreResult<Option<String>> {
        if source_id.trim().is_empty() {
            return Err(err("spec refire source id must not be empty"));
        }
        self.with_read(|conn| live_spec_refire_successor_conn(conn, source_id, None))
            .map_err(err)
    }

    fn stamp_spec_refire_blocked(
        &self,
        campaign_id: &str,
        reason: &str,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome> {
        self.with_board_input(|conn| {
            let changed = conn.execute(
                "UPDATE campaign SET spec_refire_block_reason=COALESCE(spec_refire_block_reason,?2), updated_at=?3 WHERE campaign_id=?1",
                params![campaign_id, reason, now],
            )?;
            Ok(if changed == 1 {
                MutationOutcome::Applied
            } else {
                MutationOutcome::LostGeneration
             })
         })
         .map_err(err)
    }

    fn promote_classification_to_spec(
        &self,
        input: &PromoteSpecClassificationInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        if input.draft_path.trim().is_empty()
            || input.draft_digest.len() != 64
            || serde_json::from_str::<prefrontal_core::campaign::SpecDocument>(
                &input.spec_document_json,
            )
            .is_err()
            || input.complexity_estimate.trim().is_empty()
            || input.rigor_assessed.trim().is_empty()
            || input.rigor_user_ceiling.trim().is_empty()
        {
            return Err(err("spec classification is missing draft or rigor fields"));
        }
        // The rounds cap comes from the reviewed draft's front matter, which the
        // module parses against the same range. A value outside it is refused by
        // name rather than clamped: a silent clamp would run another number
        // of rounds than the owner asked for.
        if let Some(cap) = input.rounds_cap {
            if !(SPEC_DRAFT_ROUNDS_CAP_MIN..=SPEC_DRAFT_ROUNDS_CAP_MAX).contains(&cap) {
                return Err(err(format!(
                    "spec rounds_cap {cap} is outside the accepted range {SPEC_DRAFT_ROUNDS_CAP_MIN}..={SPEC_DRAFT_ROUNDS_CAP_MAX}"
                )));
            }
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let changed = tx.execute(
                "UPDATE consult
                 SET consult_kind='spec',phase='gather',round=-1,
                     classified_plan_json=?1,phase_epoch=phase_epoch+1,updated_at=?2
                 WHERE consult_id=?3 AND consult_kind='verdict' AND phase='classify'
                   AND phase_epoch=?4
                   AND json_extract(classified_plan_json,'$.route')='spec'
                   AND EXISTS (
                     SELECT 1 FROM classify_attempt a
                     WHERE a.consult_id=?3 AND a.plan_json IS NOT NULL
                       AND json_extract(a.plan_json,'$.route')='spec'
                   )
                   AND NOT EXISTS (
                     SELECT 1 FROM llm_attempt a WHERE a.consult_id=?3
                       AND a.consult_kind!='spec'
                       AND a.state IN ('prepared','sent','canceling')
                   )",
                params![
                    input.normalized_plan_json,
                    input.now,
                    input.consult_id,
                    input.expected_phase_epoch
                ],
            )?;
            if changed == 0 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let rounds_cap = input.rounds_cap;
            tx.execute(
                "INSERT INTO campaign
                  (campaign_id,phase,phase_epoch,round_cursor,spec_draft_path,spec_draft_digest,
                   spec_document_json,spec_complexity_estimate,spec_rigor_assessed,
                   spec_rigor_user_ceiling,integration_ref,refired_from,evidence_reused_from,clarifications_json,spec_round_cap,
                    created_at,updated_at)
                   VALUES (?1,'gather',?2,-1,?3,?4,?5,?6,?7,?8,?10,?11,?12,'[]',COALESCE(?13,4),?9,?9)",
                params![
                    input.consult_id,
                    input.expected_phase_epoch + 1,
                    input.draft_path,
                    input.draft_digest,
                    input.spec_document_json,
                    input.complexity_estimate,
                    input.rigor_assessed,
                    input.rigor_user_ceiling,
                    input.now,
                    input.integration_ref,
                    input.refired_from,
                    input.evidence_reused_from,
                    rounds_cap
                ],
            )?;
            tx.execute(
                "INSERT INTO campaign_route_disposition
                 (consult_id,route,reason,created_at) VALUES (?1,'spec',?2,?3)",
                params![input.consult_id, input.route_reason, input.now],
            )?;
            if let Some(source_id) = input.refired_from.as_deref() {
                let wall_ask: Option<String> = tx.query_row(
                    "SELECT json_extract(prompt_json,'$.refireWallAsk') FROM consult WHERE consult_id=?1",
                    [&input.consult_id],
                    |row| row.get(0),
                )?;
                supersede_spec_refire_source_tx(
                    &tx,
                    source_id,
                    &input.consult_id,
                    wall_ask.as_deref(),
                    input.supersession_correction.as_ref(),
                    input.now,
                )?;
            }
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn record_clarification_ask(
        &self,
        input: &RecordClarificationAskInput,
        ask_cap: i64,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.asked_at)?;
        if ask_cap < 0
            || input.ask_id.trim().is_empty()
            || input.question.trim().is_empty()
            || input.parent_session_id.trim().is_empty()
        {
            return Err(err("clarification ask has invalid identity or body"));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, &input.campaign_id)?
                .ok_or_else(|| invariant("spec campaign does not exist"))?;
            if campaign.phase != CampaignPhase::Clarify {
                return Ok(MutationOutcome::LostGeneration);
            }
            let next = campaign.clarify_asks_used + 1;
            if campaign.clarify_asks_used >= ask_cap || campaign.clarify_ask_cap != ask_cap {
                return Ok(MutationOutcome::LostGeneration);
            }
            let existing: Option<(String, String)> = tx
                .query_row(
                    "SELECT question,context FROM ask_requests WHERE request_id=?1",
                    params![input.ask_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if let Some((question, context)) = existing {
                if question == input.question && context == input.context {
                    return Ok(MutationOutcome::ExistingIdentical);
                }
                return Err(invariant("clarification ask identity collides with different bytes"));
            }
            let changed = tx.execute(
                "UPDATE campaign SET clarify_asks_used=?1,updated_at=?2
                 WHERE campaign_id=?3 AND phase='clarify' AND clarify_asks_used=?4
                   AND clarify_ask_cap=?5",
                params![next, input.asked_at, input.campaign_id, campaign.clarify_asks_used, ask_cap],
            )?;
            if changed != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let refs = serde_json::to_string(&vec![format!("campaign:{}", input.campaign_id)])
                .map_err(invariant)?;
            let silence = serde_json::to_string(&prefrontal_core::ask::types::AskSilencePolicy {
                mode: prefrontal_core::ask::types::SilencePolicyMode::Block,
                wait_until: None,
                effective_autonomy: 0.0,
            })
            .map_err(invariant)?;
            tx.execute(
                "INSERT INTO ask_requests
                 (request_id,purpose,recipient_kind,asker_session_id,task_id,parent_session_id,
                  owner_instance_id,question,context,why_it_matters,reversibility,scope,
                  material_damage,refs_json,default_decision,silence_policy_json,options_json,
                  answer_kind,urgency,blocking,asked_at,auto_proceeded_at,resolution_at)
                  VALUES (?1,'general','parent_session',?2,?3,?4,'broca',?5,?6,
                         'The answer is appended to the durable spec clarification record.',1.0,
                         'spec clarification',0,?7,NULL,?8,NULL,'free_form','normal',1,?9,NULL,NULL)",
                params![
                    input.ask_id,
                    input.campaign_id,
                    input.campaign_id,
                    input.parent_session_id,
                    input.question,
                    input.context,
                    refs,
                    silence,
                    input.asked_at,
                ],
            )?;
            let ask = crate::ask::get_ask_conn(&tx, &input.ask_id)?
                .ok_or_else(|| invariant("recorded clarification ask disappeared"))?;
            crate::ask::record_campaign_ask_wake_conn(&tx, &ask)?;
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn record_clarification_answer(
        &self,
        input: &RecordClarificationAnswerInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        if input.answer.trim().is_empty() {
            return Err(err("clarification answer must not be empty"));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let answered: Option<(String, String, Option<String>, Option<i64>)> = tx
                .query_row(
                    "SELECT asker_session_id,question,answer,answered_at FROM ask_requests
                     WHERE request_id=?1",
                    params![input.ask_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let Some((campaign_id, question, answer, answered_at)) = answered else {
                return Ok(MutationOutcome::LostGeneration);
            };
            if campaign_id != input.campaign_id || answered_at.is_none() {
                return Ok(MutationOutcome::LostGeneration);
            }
            let mut clarifications: Vec<Value> = tx.query_row(
                "SELECT clarifications_json FROM campaign WHERE campaign_id=?1 AND phase='clarify'",
                params![input.campaign_id],
                |row| {
                    let raw: String = row.get(0)?;
                    serde_json::from_str(&raw).map_err(|error| {
                        invariant(format!("campaign.clarifications_json must be a JSON array: {error}"))
                    })
                },
            )?;
            if clarifications.iter().any(|entry| {
                entry.get("ask_id").and_then(Value::as_str) == Some(input.ask_id.as_str())
            }) {
                return Ok(MutationOutcome::ExistingIdentical);
            }
            let recorded_answer = answer.unwrap_or_else(|| input.answer.clone());
            clarifications.push(json!({
                "kind": "answer",
                "ask_id": input.ask_id,
                "question": question,
                "answer": recorded_answer,
                "recorded_at": input.now,
            }));
            tx.execute(
                "UPDATE campaign SET clarifications_json=?1,updated_at=?2 WHERE campaign_id=?3 AND phase='clarify'",
                params![serde_json::to_string(&clarifications).map_err(invariant)?, input.now, input.campaign_id],
            )?;
            // Recording the answer on the campaign is its delivery: the engine is
            // the only reader, and no worker delivery pass ever selects this ask.
            // The campaign keeps its own copy of the answer, so the ask is also
            // resolved here; without a resolution time ask retention never
            // deletes it.
            tx.execute(
                "UPDATE ask_requests SET consumed_at=COALESCE(consumed_at,?1),
                     delivered_at=COALESCE(delivered_at,?1),
                     resolution_at=COALESCE(resolution_at,?1),
                     resolution=COALESCE(resolution,'answered_delivered')
                 WHERE request_id=?2",
                params![input.now, input.ask_id],
            )?;
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn record_clarification_assumption(
        &self,
        input: &RecordClarificationAssumptionInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        if input.text.trim().is_empty() {
            return Err(err("clarification assumption must not be empty"));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let mut clarifications: Vec<Value> = tx.query_row(
                "SELECT clarifications_json FROM campaign WHERE campaign_id=?1 AND phase='clarify'",
                params![input.campaign_id],
                |row| {
                    let raw: String = row.get(0)?;
                    serde_json::from_str(&raw).map_err(|error| {
                        invariant(format!(
                            "campaign.clarifications_json must be a JSON array: {error}"
                        ))
                    })
                },
            )?;
            let existing = clarifications.iter().position(|entry| {
                entry.get("text").and_then(Value::as_str) == Some(input.text.as_str())
                    && entry.get("kind").and_then(Value::as_str) == Some("assumption")
            });
            match existing {
                Some(index) => {
                    // Rows recorded before assumptions carried identity keys leave the
                    // settled ask invisible to the drive's handled-set, which loops
                    // forever re-recording the identical text. Backfill the keys in
                    // place instead of short-circuiting so one more pass heals the row.
                    let entry = &mut clarifications[index];
                    let needs_ask_id = entry.get("ask_id").is_none() && input.ask_id.is_some();
                    let needs_question =
                        entry.get("question").is_none() && input.question.is_some();
                    if !needs_ask_id && !needs_question {
                        return Ok(MutationOutcome::ExistingIdentical);
                    }
                    if let Some(ask_id) = input.ask_id.as_deref() {
                        entry["ask_id"] = json!(ask_id);
                    }
                    if let Some(question) = input.question.as_deref() {
                        entry["question"] = json!(question);
                    }
                }
                None => {
                    let mut entry = json!({
                        "kind": "assumption",
                        "text": input.text,
                        "reason": "clarify_ask_cap_reached",
                        "recorded_at": input.now,
                    });
                    if let Some(ask_id) = input.ask_id.as_deref() {
                        entry["ask_id"] = json!(ask_id);
                    }
                    if let Some(question) = input.question.as_deref() {
                        entry["question"] = json!(question);
                    }
                    clarifications.push(entry);
                }
            }
            let changed = tx.execute(
                "UPDATE campaign SET clarifications_json=?1,updated_at=?2
                 WHERE campaign_id=?3 AND phase='clarify'",
                params![
                    serde_json::to_string(&clarifications).map_err(invariant)?,
                    input.now,
                    input.campaign_id
                ],
            )?;
            tx.commit_input()?;
            Ok(if changed == 1 {
                MutationOutcome::Applied
            } else {
                MutationOutcome::LostGeneration
            })
        })
        .map_err(err)
    }

    fn record_campaign_route_downgrade(
        &self,
        input: &RecordRouteDowngradeInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        if input.reason.trim().is_empty() {
            return Err(err("campaign route downgrade reason must not be empty"));
        }
        self.with_conn(|connection| {
            let eligible: i64 = connection.query_row(
                "SELECT COUNT(*) FROM consult c JOIN classify_attempt a ON a.consult_id=c.consult_id
                 WHERE c.consult_id=?1 AND c.consult_kind='verdict' AND c.phase='classify'
                   AND c.phase_epoch=?2 AND json_extract(a.plan_json,'$.route')='campaign'",
                params![input.consult_id, input.expected_phase_epoch],
                |row| row.get(0),
            )?;
            if eligible != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let inserted = connection.execute(
                "INSERT OR IGNORE INTO campaign_route_disposition
                 (consult_id,route,reason,created_at) VALUES (?1,'verdict',?2,?3)",
                params![input.consult_id, input.reason, input.now],
            )?;
            let matches: i64 = connection.query_row(
                "SELECT COUNT(*) FROM campaign_route_disposition
                 WHERE consult_id=?1 AND route='verdict' AND reason=?2",
                params![input.consult_id, input.reason],
                |row| row.get(0),
            )?;
            if matches != 1 {
                return Err(invariant(
                    "existing campaign route disposition differs from durable downgrade",
                ));
            }
            Ok(if inserted == 1 {
                MutationOutcome::Applied
            } else {
                MutationOutcome::ExistingIdentical
            })
        })
        .map_err(err)
    }

    fn campaign_route_disposition_reason(
        &self,
        consult_id: &str,
    ) -> CampaignStoreResult<Option<String>> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT reason FROM campaign_route_disposition
                     WHERE consult_id=?1 AND route='verdict'",
                    params![consult_id],
                    |row| row.get(0),
                )
                .optional()
        })
        .map_err(err)
    }

    fn acquire_campaign_lease(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        owner_id: &str,
        expires_at: i64,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(now)?;
        validate_timestamp(expires_at)?;
        self.with_board_input(|conn| {
            let changed = conn.execute(
                "UPDATE campaign SET lease_owner_id=?1,lease_expires_at=?2,updated_at=?3
                 WHERE campaign_id=?4 AND lease_generation=?5
                   AND (lease_owner_id IS NULL OR lease_owner_id=?1)",
                params![owner_id, expires_at, now, campaign_id, expected_generation],
            )?;
            Ok(changed_outcome(changed))
        })
        .map_err(err)
    }

    fn renew_campaign_lease(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        owner_id: &str,
        expires_at: i64,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(now)?;
        validate_timestamp(expires_at)?;
        self.with_board_input(|conn| {
            let changed = conn.execute(
                "UPDATE campaign SET lease_expires_at=?1
                 WHERE campaign_id=?3 AND lease_generation=?4 AND lease_owner_id=?5
                   AND lease_expires_at>?2",
                params![expires_at, now, campaign_id, expected_generation, owner_id],
            )?;
            Ok(changed_outcome(changed))
        })
        .map_err(err)
    }

    fn recover_campaign_lease(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        owner_id: &str,
        expires_at: i64,
        now: i64,
    ) -> CampaignStoreResult<Option<i64>> {
        validate_timestamp(now)?;
        validate_timestamp(expires_at)?;
        self.recover_campaign_lease_with_probe(
            campaign_id,
            expected_generation,
            owner_id,
            expires_at,
            now,
            |owner| owner.is_some_and(prefrontal_core::campaign::lease::core_lease_owner_is_dead),
        )
    }

    fn transition_campaign(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        expected_phase: CampaignPhase,
        expected_phase_epoch: i64,
        next_phase: CampaignPhase,
        next_round: i64,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(now)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, campaign_id)?
                .ok_or_else(|| invariant("campaign not found"))?;
            if campaign.lease_generation != expected_generation {
                return Ok(MutationOutcome::LostGeneration);
            }
            let context = transition_context(&tx, &campaign, next_round)?;
            let kind: String = tx.query_row(
                "SELECT consult_kind FROM consult WHERE consult_id=?1",
                params![campaign_id],
                |row| row.get(0),
            )?;
            let consult_kind = ConsultKind::parse(&kind).ok_or_else(|| invariant("unknown consult kind"))?;
            if !matches!(
                legal_transition(
                    consult_kind,
                    expected_phase.into(),
                    next_phase.into(),
                    context,
                ),
                KindTransition::Advance { .. }
            ) {
                return Err(invariant("campaign transition readiness is not satisfied"));
            }
            let authority_changed = tx.execute(
                "UPDATE consult SET phase=?1,round=?2,phase_epoch=phase_epoch+1,updated_at=?3
                 WHERE consult_id=?4 AND consult_kind='spec' AND phase=?5 AND phase_epoch=?6
                   AND EXISTS (SELECT 1 FROM campaign p WHERE p.campaign_id=?4 AND p.lease_generation=?7)",
                params![
                    next_phase.token(),
                    next_round,
                    now,
                    campaign_id,
                    expected_phase.token(),
                    expected_phase_epoch,
                    expected_generation,
                ],
            )?;
            if authority_changed == 0 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let follower_changed = tx.execute(
                "UPDATE campaign SET phase=?1,phase_epoch=phase_epoch+1,round_cursor=?2,updated_at=?3
                 WHERE campaign_id=?4 AND phase=?5 AND phase_epoch=?6 AND lease_generation=?7",
                params![
                    next_phase.token(),
                    next_round,
                    now,
                    campaign_id,
                    expected_phase.token(),
                    expected_phase_epoch,
                    expected_generation,
                ],
            )?;
            if follower_changed != 1 {
                return Err(invariant("campaign follower lost after authority CAS"));
            }
            withdraw_obsolete_spec_park_asks_conn(&tx, campaign_id, now)?;
            if matches!(next_phase.token(), "done" | "failed") {
                crate::consult::finish_consult_pauses_and_asks_tx(&tx, campaign_id, now)?;
                crate::consult_usage::rearm_terminal_usage_backfill(&tx, campaign_id)?;
            }
            if (expected_phase, next_phase) == (CampaignPhase::Synthesize, CampaignPhase::Done) {
                crate::work_graph::owner_notices::ensure_spec_validation_finished_notice_tx(
                    &tx, campaign_id, now,
                )?;
            }
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn mark_campaign_evidence_closed(
        &self,
        campaign_id: &str,
        expected_generation: i64,
        watermark: i64,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(now)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            require_generation(&tx, campaign_id, expected_generation)?;
            let changed = tx.execute(
                "UPDATE campaign SET evidence_watermark=?1,updated_at=?2
                 WHERE campaign_id=?3 AND evidence_watermark IS NULL",
                params![watermark, now, campaign_id],
            )?;
            if changed == 1 {
                tx.execute(
                    "UPDATE consult SET gather_done_at=?1,updated_at=?1 WHERE consult_id=?2",
                    params![now, campaign_id],
                )?;
            }
            let existing: Option<i64> = tx.query_row(
                "SELECT evidence_watermark FROM campaign WHERE campaign_id=?1",
                params![campaign_id],
                |row| row.get(0),
            )?;
            tx.commit_input()?;
            Ok(if changed == 1 {
                MutationOutcome::Applied
            } else if existing == Some(watermark) {
                MutationOutcome::ExistingIdentical
            } else {
                return Err(invariant("campaign evidence watermark is write-once"));
            })
        })
        .map_err(err)
    }

    fn park_spec_rounds_pending(
        &self,
        input: &ParkSpecRoundsInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, &input.campaign_id)?
                .ok_or_else(|| invariant("spec campaign does not exist"))?;
            if !matches!(campaign.phase, CampaignPhase::Gather | CampaignPhase::Clarify)
                || campaign.phase_epoch != input.expected_phase_epoch
                || campaign.lease_generation != input.expected_generation
            {
                return Ok(MutationOutcome::LostGeneration);
            }
            let context = transition_context(&tx, &campaign, -1)?;
            let (current_phase, phase_token, context) = match campaign.phase {
                CampaignPhase::Gather => (LifecyclePhase::Gather, "gather", context),
                CampaignPhase::Clarify => (
                    LifecyclePhase::Clarify,
                    "clarify",
                    TransitionContext {
                        plan_ready: true,
                        ..context
                    },
                ),
                _ => unreachable!("phase checked above"),
            };
            if !matches!(
                legal_transition(
                    ConsultKind::Spec,
                    current_phase,
                    LifecyclePhase::SpecRoundsPending,
                    context,
                ),
                KindTransition::Advance { .. }
            ) {
                return Err(invariant("spec intake is not ready to park for rounds"));
            }
            let authority = tx.execute(
                "UPDATE consult SET phase='spec_rounds_pending',round=-1,phase_epoch=phase_epoch+1,updated_at=?1
                  WHERE consult_id=?2 AND consult_kind='spec' AND phase=?3 AND phase_epoch=?4",
                params![
                    input.now,
                    input.campaign_id,
                    phase_token,
                    input.expected_phase_epoch
                ],
            )?;
            if authority != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let follower = tx.execute(
                "UPDATE campaign SET phase='spec_rounds_pending',round_cursor=-1,phase_epoch=phase_epoch+1,
                  holding_reason=?1,updated_at=?2
                  WHERE campaign_id=?3 AND phase=?4 AND phase_epoch=?5 AND lease_generation=?6",
                params![
                    input.reason.token(),
                    input.now,
                    input.campaign_id,
                    phase_token,
                    input.expected_phase_epoch,
                    input.expected_generation
                ],
            )?;
            if follower != 1 {
                return Err(invariant("spec campaign follower lost after park CAS"));
            }
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn open_spec_round(&self, input: &OpenSpecRoundInput) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        if input.round < 0 || input.panel.round != input.round {
            return Err(err("spec round opening has an invalid round or panel"));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, &input.campaign_id)?
                .ok_or_else(|| invariant("spec campaign does not exist"))?;
            if campaign.phase != input.expected_phase
                || campaign.phase_epoch != input.expected_phase_epoch
                || campaign.lease_generation != input.expected_generation
                || campaign.spec_rounds_used != input.round
                || campaign.spec_rounds_used >= campaign.spec_round_cap
            {
                return Ok(MutationOutcome::LostGeneration);
            }
            let current_phase = input.expected_phase.into();
            let next_phase = LifecyclePhase::Fanout;
            let context = TransitionContext {
                round: campaign.round_cursor,
                next_round: input.round,
                plan_ready: true,
                round_banked: true,
                ..TransitionContext::default()
            };
            if !matches!(
                legal_transition(ConsultKind::Spec, current_phase, next_phase, context),
                KindTransition::Advance { .. }
            ) {
                return Err(invariant("spec round opening is not a legal transition"));
            }
            let authority = tx.execute(
                "UPDATE consult SET phase='fanout',round=?1,phase_epoch=phase_epoch+1,updated_at=?2
                 WHERE consult_id=?3 AND consult_kind='spec' AND phase=?4 AND round=?5 AND phase_epoch=?6",
                params![
                    input.round,
                    input.now,
                    input.campaign_id,
                    input.expected_phase.token(),
                    campaign.round_cursor,
                    input.expected_phase_epoch
                ],
            )?;
            if authority != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let follower = tx.execute(
                "UPDATE campaign SET phase='fanout',round_cursor=?1,phase_epoch=phase_epoch+1,
                 spec_rounds_used=spec_rounds_used+1,holding_reason=NULL,updated_at=?2
                 WHERE campaign_id=?3 AND phase=?4 AND phase_epoch=?5 AND lease_generation=?6
                   AND spec_rounds_used=?7",
                params![
                    input.round,
                    input.now,
                    input.campaign_id,
                    input.expected_phase.token(),
                    input.expected_phase_epoch,
                    input.expected_generation,
                    input.round
                ],
            )?;
            if follower != 1 {
                return Err(invariant("spec campaign follower lost during round opening"));
            }
            // Round 0 can already have a stored selection: a seating shortfall
            // records the selection before it parks for the owner, and the owner's
            // "continue" answer resumes into this opening. That selection has sent
            // nothing to any seat, so the opening can refresh the selection and
            // evidence watermark in this transaction.
            // A stored round that has already sent seat attempts is a different
            // round's history and is never overwritten.
            let existing: Option<i64> = tx
                .query_row(
                    "SELECT (SELECT COUNT(*) FROM llm_attempt
                             WHERE consult_id=?1 AND phase='fanout' AND round=?2)
                     FROM panel_round WHERE consult_id=?1 AND round=?2",
                    params![input.campaign_id, input.panel.round],
                    |row| row.get(0),
                )
                .optional()?;
            match existing {
                None => {
                    tx.execute(
                        "INSERT INTO panel_round
                         (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,shortfall_json,selection_meta_json,created_at)
                         VALUES (?1,?2,?3,?4,?5,(SELECT next_unit_seq-1 FROM consult WHERE consult_id=?1),?6,?7,?8)",
                        params![
                            input.campaign_id,
                            input.panel.round,
                            input.panel.panel_json,
                            input.panel.runner_up_json,
                            input.panel.admission_snapshot_ref,
                            input.panel.shortfall_json,
                            input.panel.selection_meta_json,
                            input.now
                        ],
                    )?;
                }
                Some(0) => {
                    tx.execute(
                        "UPDATE panel_round SET panel_json=?3,runner_up_json=?4,admission_snapshot_ref=?5,
                           evidence_watermark=(SELECT next_unit_seq-1 FROM consult WHERE consult_id=?1),
                           shortfall_json=?6,selection_meta_json=?7
                         WHERE consult_id=?1 AND round=?2 AND (
                           panel_json IS NOT ?3 OR runner_up_json IS NOT ?4
                           OR admission_snapshot_ref IS NOT ?5 OR shortfall_json IS NOT ?6
                           OR selection_meta_json IS NOT ?7 OR evidence_watermark IS NOT
                             (SELECT next_unit_seq-1 FROM consult WHERE consult_id=?1))",
                        params![
                            input.campaign_id,
                            input.panel.round,
                            input.panel.panel_json,
                            input.panel.runner_up_json,
                            input.panel.admission_snapshot_ref,
                            input.panel.shortfall_json,
                            input.panel.selection_meta_json
                        ],
                    )?;
                }
                Some(_) => {
                    return Err(invariant(
                        "spec round opening found a stored panel whose seats were already sent",
                    ));
                }
            }
            withdraw_obsolete_spec_park_asks_conn(&tx, &input.campaign_id, input.now)?;
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn enter_spec_merge(
        &self,
        input: &EnterSpecMergeInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, &input.campaign_id)?
                .ok_or_else(|| invariant("spec campaign does not exist"))?;
            if campaign.phase != CampaignPhase::Fanout
                || campaign.phase_epoch != input.expected_phase_epoch
                || campaign.lease_generation != input.expected_generation
                || campaign.round_cursor != input.round
            {
                return Ok(MutationOutcome::LostGeneration);
            }
            let authority = tx.execute(
                "UPDATE consult SET phase='merge',round=?1,phase_epoch=phase_epoch+1,updated_at=?2
                 WHERE consult_id=?3 AND consult_kind='spec' AND phase='fanout' AND round=?1 AND phase_epoch=?4",
                params![input.round, input.now, input.campaign_id, input.expected_phase_epoch],
            )?;
            if authority != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let follower = tx.execute(
                "UPDATE campaign SET phase='merge',round_cursor=?1,phase_epoch=phase_epoch+1,updated_at=?2
                 WHERE campaign_id=?3 AND phase='fanout' AND round_cursor=?1 AND phase_epoch=?4 AND lease_generation=?5",
                params![
                    input.round,
                    input.now,
                    input.campaign_id,
                    input.expected_phase_epoch,
                    input.expected_generation
                ],
            )?;
            if follower != 1 {
                return Err(invariant("spec campaign follower lost entering merge"));
            }
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn enter_spec_mint_only_merge(
        &self,
        input: &EnterSpecMintOnlyMergeInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, &input.campaign_id)?
                .ok_or_else(|| invariant("spec campaign does not exist"))?;
            if campaign.phase != CampaignPhase::Gather
                || campaign.phase_epoch != input.expected_phase_epoch
                || campaign.lease_generation != input.expected_generation
                || campaign.refired_from.is_none()
                || campaign.spec_rounds_used != 0
            {
                return Ok(MutationOutcome::LostGeneration);
            }
            // The mint-only fire records the owner's decision on this campaign
            // itself; a decision copied from the source authorises nothing here.
            let owner_authorized = crate::spec_decision::newest_own_owner_answer_verdict(
                &tx,
                &input.campaign_id,
            )? == Some(Some(crate::spec_decision::SpecDecisionVerdict::FoldAndMint));
            let panel_rounds: i64 = tx.query_row(
                "SELECT COUNT(*) FROM panel_round WHERE consult_id=?1",
                params![input.campaign_id],
                |row| row.get(0),
            )?;
            if !owner_authorized || panel_rounds != 0 {
                return Err(invariant(
                    "mint-only spec merge requires the campaign's own mint-only fire decision and zero panel rounds",
                ));
            }
            let authority = tx.execute(
                "UPDATE consult SET phase='merge',round=0,phase_epoch=phase_epoch+1,updated_at=?1
                 WHERE consult_id=?2 AND consult_kind='spec' AND phase='gather' AND round=-1
                   AND phase_epoch=?3",
                params![input.now, input.campaign_id, input.expected_phase_epoch],
            )?;
            if authority != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let follower = tx.execute(
                "UPDATE campaign SET phase='merge',round_cursor=0,phase_epoch=phase_epoch+1,updated_at=?1
                 WHERE campaign_id=?2 AND phase='gather' AND round_cursor=-1 AND phase_epoch=?3
                   AND lease_generation=?4 AND spec_rounds_used=0",
                params![
                    input.now,
                    input.campaign_id,
                    input.expected_phase_epoch,
                    input.expected_generation
                ],
            )?;
            if follower != 1 {
                return Err(invariant(
                    "spec campaign follower lost entering mint-only merge",
                ));
            }
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn settle_spec_mint_only_aggregator(
        &self,
        input: &SettleSpecMintOnlyAggregatorInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        if input.aggregator_attempt_id.trim().is_empty()
            || !serde_json::from_str::<serde_json::Value>(&input.result_json)
                .is_ok_and(|value| value.is_object())
        {
            return Err(err("mint-only aggregator result is incomplete"));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, &input.campaign_id)?
                .ok_or_else(|| invariant("spec campaign does not exist"))?;
            if campaign.phase == CampaignPhase::Synthesize {
                let identical: bool = tx.query_row(
                    "SELECT EXISTS(
                       SELECT 1 FROM synthesis_result
                       WHERE consult_id=?1 AND attempt_id=?2 AND result_json=?3
                     )",
                    params![
                        input.campaign_id,
                        input.aggregator_attempt_id,
                        input.result_json
                    ],
                    |row| row.get(0),
                )?;
                return Ok(if identical {
                    MutationOutcome::ExistingIdentical
                } else {
                    MutationOutcome::LostGeneration
                });
            }
            if campaign.phase != CampaignPhase::Merge
                || campaign.phase_epoch != input.expected_phase_epoch
                || campaign.lease_generation != input.expected_generation
                || campaign.round_cursor != 0
                || campaign.spec_rounds_used != 0
            {
                return Ok(MutationOutcome::LostGeneration);
            }
            let panel_rounds: i64 = tx.query_row(
                "SELECT COUNT(*) FROM panel_round WHERE consult_id=?1",
                params![input.campaign_id],
                |row| row.get(0),
            )?;
            if panel_rounds != 0 {
                return Err(invariant(
                    "mint-only aggregator cannot settle after a panel round",
                ));
            }
            let aggregator_changed = tx.execute(
                "UPDATE llm_attempt
                 SET state='replied',result_ref='synthesis_result',settled_at=?1,next_action_at=?1
                 WHERE attempt_id=?2 AND consult_id=?3 AND phase='merge' AND round=0
                   AND phase_epoch=?4 AND state IN ('sent','canceling','failed','dead')",
                params![
                    input.now,
                    input.aggregator_attempt_id,
                    input.campaign_id,
                    input.expected_phase_epoch
                ],
            )?;
            if aggregator_changed != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let authority = tx.execute(
                "UPDATE consult SET phase='synthesize',round=-1,phase_epoch=phase_epoch+1,updated_at=?1
                 WHERE consult_id=?2 AND consult_kind='spec' AND phase='merge' AND round=0
                   AND phase_epoch=?3",
                params![input.now, input.campaign_id, input.expected_phase_epoch],
            )?;
            if authority != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let follower = tx.execute(
                "UPDATE campaign SET phase='synthesize',round_cursor=-1,phase_epoch=phase_epoch+1,
                  holding_reason=NULL,updated_at=?1
                 WHERE campaign_id=?2 AND phase='merge' AND round_cursor=0 AND phase_epoch=?3
                   AND lease_generation=?4 AND spec_rounds_used=0",
                params![
                    input.now,
                    input.campaign_id,
                    input.expected_phase_epoch,
                    input.expected_generation
                ],
            )?;
            if follower != 1 {
                return Err(invariant(
                    "spec campaign follower lost settling mint-only aggregator",
                ));
            }
            tx.execute(
                "INSERT INTO synthesis_result
                 (consult_id,attempt_id,result_json,mechanical,created_at)
                 VALUES (?1,?2,?3,0,?4)",
                params![
                    input.campaign_id,
                    input.aggregator_attempt_id,
                    input.result_json,
                    input.now
                ],
            )?;
            withdraw_obsolete_spec_park_asks_conn(&tx, &input.campaign_id, input.now)?;
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn record_spec_round(
        &self,
        input: &RecordSpecRoundInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        if input.round < 0
            || input.finding_counts_json.trim().is_empty()
            || input.findings_json.trim().is_empty()
            || input.accepted_sections_json.trim().is_empty()
            || input.validation_json.trim().is_empty()
            || input.aggregator_json.trim().is_empty()
            || input.aggregator_attempt_id.trim().is_empty()
            || input.document_json.trim().is_empty()
        {
            return Err(err("spec round record is incomplete"));
        }
        let continue_round = input.next_phase == CampaignPhase::Fanout;
        if continue_round != input.next_panel.is_some()
            || !matches!(
                input.next_phase,
                CampaignPhase::Fanout | CampaignPhase::Synthesize | CampaignPhase::Failed
            )
        {
            return Err(err(
                "spec round continuation has an invalid next phase or panel",
            ));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, &input.campaign_id)?
                .ok_or_else(|| invariant("spec campaign does not exist"))?;
            if campaign.phase != CampaignPhase::Merge
                || campaign.phase_epoch != input.expected_phase_epoch
                || campaign.lease_generation != input.expected_generation
                || campaign.round_cursor != input.round
            {
                return Ok(MutationOutcome::LostGeneration);
            }
            let authority_phase = input.next_phase.token();
            let next_round = if continue_round { input.round + 1 } else { -1 };
            if continue_round
                && !input.ignore_round_cap
                && campaign.spec_rounds_used >= campaign.spec_round_cap
            {
                return Err(invariant("spec round cap reached before continuation"));
            }
            let aggregator_changed = tx.execute(
                "UPDATE llm_attempt SET state='replied',result_ref='spec_round',settled_at=?1,next_action_at=?1
                 WHERE attempt_id=?2 AND consult_id=?3 AND phase='merge' AND round=?4
                    AND phase_epoch=?5 AND subject_key=?6 AND state IN ('sent','canceling')",
                params![
                    input.now,
                    input.aggregator_attempt_id,
                    input.campaign_id,
                    input.round,
                    input.expected_phase_epoch,
                    prefrontal_core::consult::SPEC_AGGREGATOR_SUBJECT,
                ],
            )?;
            if aggregator_changed != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let authority = tx.execute(
                "UPDATE consult SET phase=?1,round=?2,phase_epoch=phase_epoch+1,
                 terminal_reason=CASE WHEN ?1='failed' THEN COALESCE(?7,'spec_round_failed') ELSE terminal_reason END,updated_at=?3
                 WHERE consult_id=?4 AND consult_kind='spec' AND phase='merge' AND round=?5 AND phase_epoch=?6",
                params![authority_phase, next_round, input.now, input.campaign_id, input.round, input.expected_phase_epoch, input.failure_reason],
            )?;
            if authority != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO spec_round
                 (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![
                    input.campaign_id,
                    input.round,
                    input.finding_counts_json,
                    input.findings_json,
                    input.accepted_sections_json,
                    input.validation_json,
                    input.aggregator_json,
                    input.now
                ],
            )?;
            if inserted == 0 {
                let existing: (String, String, String, String, String) = tx.query_row(
                    "SELECT finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json
                     FROM spec_round WHERE campaign_id=?1 AND round=?2",
                    params![input.campaign_id, input.round],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
                )?;
                if existing
                    != (
                        input.finding_counts_json.clone(),
                        input.findings_json.clone(),
                        input.accepted_sections_json.clone(),
                        input.validation_json.clone(),
                        input.aggregator_json.clone(),
                    )
                {
                    return Err(invariant("spec round record is immutable"));
                }
            }
            let follower = tx.execute(
                &format!(
                    "UPDATE campaign SET phase='{authority_phase}',round_cursor=?1,phase_epoch=phase_epoch+1,
                     spec_document_json=?2,holding_reason=CASE WHEN ?8 THEN 'escalation_parked' ELSE NULL END,terminal_outcome=CASE WHEN '{authority_phase}'='failed' THEN COALESCE(?9,'spec_round_failed') ELSE terminal_outcome END,updated_at=?3
                     WHERE campaign_id=?4 AND phase='merge' AND round_cursor=?5 AND phase_epoch=?6 AND lease_generation=?7"
                ),
                params![
                    next_round,
                    input.document_json,
                    input.now,
                    input.campaign_id,
                    input.round,
                    input.expected_phase_epoch,
                    input.expected_generation,
                    input.owner_loop_escalated,
                    input.failure_reason
                ],
            )?;
            if follower != 1 {
                return Err(invariant("spec campaign follower lost during round aggregation"));
            }
            if input.next_phase == CampaignPhase::Synthesize {
                tx.execute(
                    "INSERT INTO synthesis_result
                     (consult_id,attempt_id,result_json,mechanical,created_at)
                     VALUES (?1,?2,?3,0,?4)
                     ON CONFLICT(consult_id) DO UPDATE SET attempt_id=excluded.attempt_id,
                       result_json=excluded.result_json,mechanical=excluded.mechanical,created_at=excluded.created_at",
                    params![
                        input.campaign_id,
                        input.aggregator_attempt_id,
                        input.aggregator_json,
                        input.now
                    ],
                )?;
            } else {
                // A zero-round candidate can still be present on a recovered
                // campaign. It must not be used as the synthesis result if
                // this review is parked for an owner decision.
                tx.execute("DELETE FROM synthesis_result WHERE consult_id=?1", [&input.campaign_id])?;
            }
            if continue_round {
                let panel = input.next_panel.as_ref().expect("checked next panel");
                if panel.round != next_round {
                    return Err(invariant("next spec panel round does not follow aggregation"));
                }
                // spec_rounds_used counts rounds that run. A park still pre-seats the
                // next round's panel so a later "continue" can resume it, but that
                // round has not run and may never run; it is counted when
                // resume_spec_escalation actually releases it.
                if !input.owner_loop_escalated {
                    tx.execute(
                        "UPDATE campaign SET spec_rounds_used=spec_rounds_used+1 WHERE campaign_id=?1",
                        params![input.campaign_id],
                    )?;
                }
                tx.execute(
                    "INSERT INTO panel_round
                     (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,shortfall_json,selection_meta_json,created_at)
                     VALUES (?1,?2,?3,?4,?5,(SELECT next_unit_seq-1 FROM consult WHERE consult_id=?1),?6,?7,?8)",
                    params![
                        input.campaign_id,
                        panel.round,
                        panel.panel_json,
                        panel.runner_up_json,
                        panel.admission_snapshot_ref,
                        panel.shortfall_json,
                        panel.selection_meta_json,
                        input.now
                    ],
                )?;
            }
            withdraw_obsolete_spec_park_asks_conn(&tx, &input.campaign_id, input.now)?;
            if input.next_phase == CampaignPhase::Failed {
                crate::consult_pause::close_terminal_consult_pauses_tx(&tx, &input.campaign_id, input.now)?;
                crate::consult_usage::rearm_terminal_usage_backfill(&tx, &input.campaign_id)?;
            }
            tx.commit_input()?;
            Ok(if inserted == 1 {
                MutationOutcome::Applied
            } else {
                MutationOutcome::ExistingIdentical
            })
        })
        .map_err(err)
    }

    fn list_spec_rounds(&self, campaign_id: &str) -> CampaignStoreResult<Vec<SpecRoundRecord>> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at
                 FROM spec_round WHERE campaign_id=?1 ORDER BY round",
            )?;
            let rows = statement
                .query_map(params![campaign_id], |row| {
                    Ok(SpecRoundRecord {
                        campaign_id: row.get(0)?,
                        round: row.get(1)?,
                        finding_counts_json: row.get(2)?,
                        findings_json: row.get(3)?,
                        accepted_sections_json: row.get(4)?,
                        validation_json: row.get(5)?,
                        aggregator_json: row.get(6)?,
                        created_at: row.get(7)?,
                    })
                })?
                .collect();
            rows
        })
        .map_err(err)
    }

    fn park_spec_mint_pending(
        &self,
        input: &ParkSpecMintPendingInput,
    ) -> CampaignStoreResult<MutationOutcome> {
        self.park_spec_mint_pending_with_attempt(input, None)
    }

    fn cancel_spec(
        &self,
        campaign_id: &str,
        expected_phase: CampaignPhase,
        expected_phase_epoch: i64,
        reason: &str,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome> {
        self.cancel_spec_with_notice(
            campaign_id,
            expected_phase,
            expected_phase_epoch,
            reason,
            None,
            now,
        )
    }

    fn cancel_spec_with_notice(
        &self,
        campaign_id: &str,
        expected_phase: CampaignPhase,
        expected_phase_epoch: i64,
        reason: &str,
        notice: Option<&SpecFailureNotice>,
        now: i64,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(now)?;
        if reason.trim().is_empty() {
            return Err(err("spec cancellation reason must not be empty"));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if reason == "owner_park_ask_expired" && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM consult c JOIN ask_requests a ON a.asker_session_id=c.consult_id
                 WHERE c.consult_id=?1 AND a.answer IS NOT NULL AND a.consumed_at IS NULL AND a.canceled_at IS NULL
                   AND a.request_id IN ('owner-loop-'||?1||'-r'||max(c.round-1,0),
                                        'owner-loop-'||?1||'-mint-r'||max(c.round-1,0)))",
                [campaign_id], |row| row.get::<_, bool>(0),
            )? {
                return Ok(MutationOutcome::LostGeneration);
            }
            // MintPending is the safest cancellation point because the work graph does not exist
            // yet. If the drive wins the MintPending -> Mint CAS first, this exact phase/epoch CAS
            // legitimately loses; a retry in Dispatch lets the graph cascade own cleanup.
            tx.execute(
                "UPDATE llm_attempt SET state='canceling',cancel_requested_at=?1,next_action_at=?1
                 WHERE consult_id=?2 AND state IN ('prepared','sent')",
                params![now, campaign_id],
            )?;
            let settled_canceling =
                crate::consult::settle_canceling_attempts_parent_terminal_tx(&tx, campaign_id, now)?;
            let changed = tx.execute(
                "UPDATE consult SET phase='failed',round=-1,phase_epoch=phase_epoch+1,terminal_reason=?1,updated_at=?2
                 WHERE consult_id=?3 AND consult_kind='spec' AND phase=?4 AND phase_epoch=?5
                   AND phase NOT IN ('done','failed','superseded')",
                params![reason, now, campaign_id, expected_phase.token(), expected_phase_epoch],
            )?;
            if changed != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let follower = tx.execute(
                "UPDATE campaign SET phase='failed',round_cursor=-1,phase_epoch=phase_epoch+1,
                 terminal_outcome=?1,holding_reason=NULL,updated_at=?2
                 WHERE campaign_id=?3 AND phase=?4 AND phase_epoch=?5",
                params![reason, now, campaign_id, expected_phase.token(), expected_phase_epoch],
            )?;
            if follower != 1 {
                return Err(invariant("spec campaign follower lost during cancellation"));
            }
            materialize_terminal_usage(&tx, campaign_id, "failed", reason, now)?;
            // Retract the consult's pending clarify asks in the same transaction.
            // A spec that dies outside the clarify phase leaves its ask rows
            // pending forever otherwise, and the renudge sweep keeps waking the
            // caller with a question nothing can answer any more (the consult is
            // terminal, so the answer leg refuses).
            tx.execute(
                "UPDATE ask_requests SET canceled_at=?1,
                    resolution_at=MAX(?1, COALESCE(answered_at,0), COALESCE(auto_proceeded_at,0))
                 WHERE asker_session_id=?2 AND consumed_at IS NULL AND canceled_at IS NULL",
                params![now, campaign_id],
            )?;
            crate::consult::finish_consult_pauses_and_asks_tx(&tx, campaign_id, now)?;
            crate::work_graph::cascade_terminal_spec_graph_tx(&tx, campaign_id, now)?;
            if reason == "canceled" && spec_canceled_before_first_round_conn(&tx, campaign_id)? {
                let successor = get_campaign_conn(&tx, campaign_id)?
                    .ok_or_else(|| invariant("canceled spec campaign disappeared"))?;
                if let Some(source_id) = successor.refired_from.as_deref() {
                    let source = get_campaign_conn(&tx, source_id)?
                        .ok_or_else(|| invariant("canceled refire source disappeared"))?;
                    if spec_refire_superseding_successor_conn(&tx, &source)?.as_deref() == Some(campaign_id) {
                        // The source already closed and recorded its final usage when it
                        // was superseded. Permit another refire without reopening that
                        // source or reviving its canceled asks and retired reminders.
                        record_spec_refire_supersession_tx(&tx, source_id, campaign_id, true, now)?;
                    }
                }
            }
            // The inbox compares the notice with the campaign's stored state, so
            // file it after the last change to that state.
            if let Some(notice) = notice {
                crate::inbox::adopt_f::post_spec_failure_notice_tx(&tx, campaign_id, notice, now)?;
            }
            tx.commit_input()?;
            for attempt_id in settled_canceling {
                eprintln!(
                    "[alfonso-core] reap: canceling attempt {attempt_id} settled -> canceled (parent_terminal; consult {campaign_id} terminalized)"
                );
            }
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    fn persist_campaign_role_pin(&self, pin: &CampaignRolePinRecord) -> CampaignStoreResult<()> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let digest = pin
                .source_capture_json
                .as_deref()
                .map(|source| crate::persona_source_content::put(&tx, source))
                .transpose()?;
            tx.execute(
                "INSERT INTO campaign_role_pin (
                    campaign_id, role_id, persona_kind, source_revision_hash,
                    top_tier, context_hash, contract_hash, rendered_digest,
                    bytes_utf8, pinned_at, context_version, context_json,
                    source_capture_digest
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                ON CONFLICT(campaign_id, role_id) DO NOTHING",
                params![
                    pin.campaign_id,
                    pin.role_id,
                    pin.persona_kind,
                    pin.source_revision_hash,
                    pin.top_tier,
                    pin.context_hash,
                    pin.contract_hash,
                    pin.rendered_digest,
                    pin.bytes_utf8,
                    pin.pinned_at,
                    pin.context_version,
                    pin.context_json,
                    digest,
                ],
            )?;
            tx.commit()?;
            Ok(())
        })
        .map_err(err)
    }

    fn replace_campaign_role_pin(
        &self,
        previous: &CampaignRolePinRecord,
        pin: &CampaignRolePinRecord,
    ) -> CampaignStoreResult<bool> {
        if previous.campaign_id != pin.campaign_id || previous.role_id != pin.role_id {
            return Err(err(invariant(
                "cannot replace a campaign role pin with a different key",
            )));
        }
        let previous_digest = previous
            .source_capture_json
            .as_deref()
            .map(crate::persona_source_content::digest);
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let digest = pin
                .source_capture_json
                .as_deref()
                .map(|source| crate::persona_source_content::put(&tx, source))
                .transpose()?;
            let changed = tx.execute(
                "UPDATE campaign_role_pin
                    SET persona_kind=?3, source_revision_hash=?4, top_tier=?5,
                        context_hash=?6, contract_hash=?7, rendered_digest=?8,
                        bytes_utf8=?9, pinned_at=?10, context_version=?11, context_json=?12,
                        source_capture_digest=?13
                  WHERE campaign_id=?1 AND role_id=?2 AND source_revision_hash=?14
                    AND context_hash=?15 AND contract_hash=?16 AND source_capture_digest IS ?17",
                params![
                    pin.campaign_id,
                    pin.role_id,
                    pin.persona_kind,
                    pin.source_revision_hash,
                    pin.top_tier,
                    pin.context_hash,
                    pin.contract_hash,
                    pin.rendered_digest,
                    pin.bytes_utf8,
                    pin.pinned_at,
                    pin.context_version,
                    pin.context_json,
                    digest,
                    previous.source_revision_hash,
                    previous.context_hash,
                    previous.contract_hash,
                    previous_digest,
                ],
            )?;
            if changed == 0 {
                return Ok(false);
            }
            tx.commit()?;
            Ok(true)
        })
        .map_err(err)
    }

    fn retain_campaign_role_pin_inputs(
        &self,
        input: &CampaignRolePinRetainedInputs,
    ) -> CampaignStoreResult<()> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let conn = &tx;
            let existing = conn
                .query_row(
                    "SELECT source_revision_hash, context_hash, context_version, context_json, source_capture_json, source_capture_digest
                       FROM campaign_role_pin_resolved
                      WHERE campaign_id=?1 AND role_id=?2",
                    params![input.campaign_id, input.role_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<String>>(3)?,
                            crate::persona_source_content::optional_source(row, 4, 5)?,
                        ))
                    },
                )
                .optional()?;
            let Some((source_hash, context_hash, version, context, capture)) = existing else {
                return Err(invariant("campaign role pin disappeared before retaining inputs"));
            };
            if source_hash != input.source_revision_hash || context_hash != input.context_hash {
                return Err(invariant(
                    "retained campaign role pin inputs do not match the pinned source and context",
                ));
            }
            match (version, context, capture) {
                (None, None, None) => {
                    let digest = crate::persona_source_content::put(conn, &input.source_capture_json)?;
                    let changed = conn.execute(
                        "UPDATE campaign_role_pin
                            SET context_version=?3, context_json=?4, source_capture_digest=?5
                          WHERE campaign_id=?1 AND role_id=?2
                            AND context_version IS NULL
                            AND context_json IS NULL
                            AND source_capture_digest IS NULL",
                        params![
                            input.campaign_id,
                            input.role_id,
                            input.context_version,
                            input.context_json,
                            digest,
                        ],
                    )?;
                    if changed != 1 {
                        return Err(invariant(
                            "campaign role pin retained-input publication lost its fence",
                        ));
                    }
                }
                (Some(version), Some(context), Some(capture))
                    if version == input.context_version
                        && context == input.context_json
                        && capture == input.source_capture_json => {}
                _ => {
                    return Err(invariant(
                        "campaign role pin retained inputs are partial or were reused with different data",
                    ));
                }
            }
            tx.commit()?;
            Ok(())
        })
        .map_err(err)
    }

    fn rebind_campaign_role_pin_contract(
        &self,
        input: &RebindCampaignRolePinContractInput,
    ) -> CampaignStoreResult<CampaignRolePinContractEvent> {
        validate_timestamp(input.created_at)?;
        let old_capture_digest =
            crate::persona_source_content::digest(&input.old_source_capture_json);
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let new_capture_digest = if input.old_source_capture_json == input.new_source_capture_json {
                old_capture_digest.clone()
            } else {
                crate::persona_source_content::put(&tx, &input.new_source_capture_json)?
            };
            let changed = tx.execute(
                "UPDATE campaign_role_pin
                    SET contract_hash=?7, rendered_digest=?8, bytes_utf8=?9, source_capture_digest=?10
                  WHERE campaign_id=?1 AND role_id=?2
                    AND source_revision_hash=?3 AND context_hash=?4
                    AND contract_hash=?5 AND source_capture_digest=?6",
                params![
                    input.campaign_id,
                    input.role_id,
                    input.source_revision_hash,
                    input.context_hash,
                    input.old_contract_hash,
                    old_capture_digest,
                    input.new_contract_hash,
                    input.rendered_digest,
                    input.bytes_utf8,
                    new_capture_digest,
                ],
            )?;
            if changed != 1 {
                return Err(invariant(
                    "campaign role pin contract rebinding lost its source/contract fence",
                ));
            }
            let event = CampaignRolePinContractEvent {
                event_id: crate::mint_id(&tx, "prcb")?,
                campaign_id: input.campaign_id.clone(),
                role_id: input.role_id.clone(),
                source_revision_hash: input.source_revision_hash.clone(),
                context_hash: input.context_hash.clone(),
                old_contract_hash: input.old_contract_hash.clone(),
                new_contract_hash: input.new_contract_hash.clone(),
                rendered_digest: input.rendered_digest.clone(),
                reason: input.reason.clone(),
                created_at: input.created_at,
            };
            tx.execute(
                "INSERT INTO campaign_role_pin_contract_event(
                    event_id, campaign_id, role_id, source_revision_hash, context_hash,
                    old_contract_hash, new_contract_hash, rendered_digest, reason, created_at
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
                params![
                    event.event_id,
                    event.campaign_id,
                    event.role_id,
                    event.source_revision_hash,
                    event.context_hash,
                    event.old_contract_hash,
                    event.new_contract_hash,
                    event.rendered_digest,
                    event.reason,
                    event.created_at,
                ],
            )?;
            tx.commit()?;
            Ok(event)
        })
        .map_err(err)
    }

    fn list_campaign_role_pin_contract_events(
        &self,
        campaign_id: &str,
        role_id: &str,
    ) -> CampaignStoreResult<Vec<CampaignRolePinContractEvent>> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(
                "SELECT event_id, campaign_id, role_id, source_revision_hash, context_hash,
                        old_contract_hash, new_contract_hash, rendered_digest, reason, created_at
                   FROM campaign_role_pin_contract_event
                  WHERE campaign_id=?1 AND role_id=?2
                  ORDER BY created_at, event_id",
            )?;
            let rows = statement
                .query_map(params![campaign_id, role_id], |row| {
                    Ok(CampaignRolePinContractEvent {
                        event_id: row.get(0)?,
                        campaign_id: row.get(1)?,
                        role_id: row.get(2)?,
                        source_revision_hash: row.get(3)?,
                        context_hash: row.get(4)?,
                        old_contract_hash: row.get(5)?,
                        new_contract_hash: row.get(6)?,
                        rendered_digest: row.get(7)?,
                        reason: row.get(8)?,
                        created_at: row.get(9)?,
                    })
                })?
                .collect();
            rows
        })
        .map_err(err)
    }

    fn get_campaign_role_pin(
        &self,
        campaign_id: &str,
        role_id: &str,
    ) -> CampaignStoreResult<Option<CampaignRolePinRecord>> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT campaign_id, role_id, persona_kind, source_revision_hash, top_tier, context_hash, contract_hash, rendered_digest, bytes_utf8, pinned_at, context_version, context_json, source_capture_json, source_capture_digest
                 FROM campaign_role_pin_resolved
                 WHERE campaign_id = ?1 AND role_id = ?2",
                params![campaign_id, role_id],
                |row| {
                    Ok(CampaignRolePinRecord {
                        campaign_id: row.get(0)?,
                        role_id: row.get(1)?,
                        persona_kind: row.get(2)?,
                        source_revision_hash: row.get(3)?,
                        top_tier: row.get(4)?,
                        context_hash: row.get(5)?,
                        contract_hash: row.get(6)?,
                        rendered_digest: row.get(7)?,
                        bytes_utf8: row.get(8)?,
                        pinned_at: row.get(9)?,
                        context_version: row.get(10)?,
                        context_json: row.get(11)?,
                        source_capture_json: crate::persona_source_content::optional_source(row, 12, 13)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }

    fn list_campaign_role_pins(
        &self,
        campaign_id: &str,
    ) -> CampaignStoreResult<Vec<CampaignRolePinRecord>> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT campaign_id, role_id, persona_kind, source_revision_hash, top_tier, context_hash, contract_hash, rendered_digest, bytes_utf8, pinned_at, context_version, context_json, source_capture_json, source_capture_digest
                 FROM campaign_role_pin_resolved
                 WHERE campaign_id = ?1",
            )?;
            let rows = stmt.query_map(params![campaign_id], |row| {
                Ok(CampaignRolePinRecord {
                    campaign_id: row.get(0)?,
                    role_id: row.get(1)?,
                    persona_kind: row.get(2)?,
                    source_revision_hash: row.get(3)?,
                    top_tier: row.get(4)?,
                    context_hash: row.get(5)?,
                    contract_hash: row.get(6)?,
                    rendered_digest: row.get(7)?,
                    bytes_utf8: row.get(8)?,
                    pinned_at: row.get(9)?,
                    context_version: row.get(10)?,
                    context_json: row.get(11)?,
                    source_capture_json: crate::persona_source_content::optional_source(row, 12, 13)?,
                })
            })?;
            let mut pins = Vec::new();
            for r in rows {
                pins.push(r?);
            }
            Ok(pins)
        })
        .map_err(err)
    }

    fn count_campaign_role_pins(
        &self,
        role_id: Option<&str>,
        campaign_id_prefix: Option<&str>,
    ) -> CampaignStoreResult<usize> {
        self.with_conn(|conn| {
            let mut sql = "SELECT COUNT(*) FROM campaign_role_pin WHERE 1=1".to_string();
            let mut params: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
            if let Some(r) = role_id {
                sql.push_str(" AND role_id = ?");
                params.push(Box::new(r.to_string()));
            }
            if let Some(prefix) = campaign_id_prefix {
                sql.push_str(" AND campaign_id LIKE ?");
                params.push(Box::new(format!("{prefix}%")));
            }
            let mut stmt = conn.prepare(&sql)?;
            let params_ref: Vec<&dyn rusqlite::ToSql> = params.iter().map(|p| p.as_ref()).collect();
            let count: i64 =
                stmt.query_row(rusqlite::params_from_iter(params_ref), |row| row.get(0))?;
            Ok(count as usize)
        })
        .map_err(err)
    }
}

/// One owner-park predicate for admission, promotion, reminders and caller activity.
/// Holding reasons describe routing, not recovery: a mint_pending holding reason
/// at MINT still needs its durable recovery ask to distinguish it from a ready mint.
pub(crate) fn spec_campaign_owner_parked_conn(
    conn: &Connection,
    campaign_id: &str,
) -> rusqlite::Result<bool> {
    let Some(campaign) = get_campaign_conn(conn, campaign_id)? else {
        return Ok(false);
    };
    if campaign.is_escalation_parked() {
        return Ok(true);
    }
    spec_campaign_has_refire_park_ask_conn(conn, campaign_id, campaign.phase)
}

pub(crate) fn spec_campaign_has_refire_park_ask_conn(
    conn: &Connection,
    campaign_id: &str,
    phase: CampaignPhase,
) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare(
        "SELECT request_id FROM ask_requests WHERE asker_session_id=?1 AND canceled_at IS NULL",
    )?;
    for request_id in stmt.query_map(params![campaign_id], |row| row.get::<_, String>(0))? {
        let request_id = request_id?;
        if prefrontal_core::campaign::SpecRefireParkAsk::ALL
            .iter()
            .any(|park| park.parks(phase, &request_id, campaign_id))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

// Only an answer to the current wall authorizes its refire. Older attempts can
// retain unanswered asks after the consult moves on to a different phase or round.
fn spec_refire_wall_is_current_conn(
    conn: &Connection,
    source_id: &str,
    ask_id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM consult c JOIN llm_attempt a ON a.consult_id=c.consult_id
           JOIN ask_requests q ON q.asker_session_id=c.consult_id AND q.request_id=?2
           WHERE c.consult_id=?1 AND c.consult_kind='spec' AND c.phase IN ('fanout','merge')
             AND a.phase=c.phase AND a.round=c.round AND a.phase_epoch=c.phase_epoch
             AND q.request_id IN ('owner-loop-wall-'||a.attempt_id, 'owner-loop-wall-'||a.attempt_id||'-decode')
             AND q.answer IS NULL AND q.canceled_at IS NULL AND q.auto_proceeded_at IS NULL
         )",
        params![source_id, ask_id],
        |row| row.get(0),
    )
}

enum SpecParkAsk {
    Refire(SpecRefireParkAsk),
    OwnerLoop(i64),
}

impl SpecParkAsk {
    fn from_request_id(request: &str, campaign_id: &str) -> Option<Self> {
        if let Some(marker) = SpecRefireParkAsk::ALL
            .into_iter()
            .find(|marker| marker.matches_request(request, campaign_id))
        {
            return Some(Self::Refire(marker));
        }
        let tail = request
            .strip_prefix("owner-loop-")?
            .strip_prefix(campaign_id)?
            .strip_prefix('-')?;
        tail.strip_prefix("mint-r")
            .or_else(|| tail.strip_prefix('r'))?
            .parse()
            .ok()
            .map(Self::OwnerLoop)
    }
}

fn open_spec_park_asks(
    conn: &Connection,
    campaign_id: &str,
) -> rusqlite::Result<Vec<(String, SpecParkAsk)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT request_id FROM ask_requests WHERE asker_session_id=?1
         AND task_id=?1 AND recipient_kind='parent_session'
         AND answered_at IS NULL AND auto_proceeded_at IS NULL
         AND canceled_at IS NULL AND consumed_at IS NULL",
    )?;
    let rows = stmt.query_map([campaign_id], |row| {
        let request: String = row.get(0)?;
        Ok(SpecParkAsk::from_request_id(&request, campaign_id).map(|ask| (request, ask)))
    })?;
    rows.filter_map(Result::transpose).collect()
}

/// Recovery asks belong to their parking state, not to the campaign's entire
/// lifetime. Use the same markers as refire admission, retaining an owner-loop
/// ask only while its particular round is still escalation-parked.
pub(crate) fn withdraw_obsolete_spec_park_asks_conn(
    conn: &Connection,
    campaign_id: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let requests = open_spec_park_asks(conn, campaign_id)?;
    if requests.is_empty() {
        return Ok(0);
    }
    // The consult owns phase and round; the campaign row supplies the holding reason.
    let Some((phase, holding_reason, round_cursor)) = conn
        .prepare_cached(
            "SELECT q.phase, c.holding_reason, q.round
             FROM consult q JOIN campaign c ON c.campaign_id=q.consult_id
             WHERE q.consult_id=?1 AND q.consult_kind='spec' AND c.archived_at IS NULL",
        )?
        .query_row([campaign_id], |row| {
            Ok((
                parse_phase(row.get(0)?)?,
                parse_spec_holding_reason(row.get(1)?)?,
                row.get::<_, i64>(2)?,
            ))
        })
        .optional()?
    else {
        return Ok(0);
    };
    let parked = phase == CampaignPhase::Fanout
        && holding_reason == Some(SpecHoldingReason::EscalationParked);
    let parked_round = round_cursor.saturating_sub(1).max(0);
    let obsolete = requests
        .into_iter()
        .filter(|(request, ask)| match ask {
            SpecParkAsk::Refire(marker) => !marker.parks(phase, request, campaign_id),
            SpecParkAsk::OwnerLoop(round) => !parked || *round != parked_round,
        })
        .map(|(request, _)| request)
        .collect::<Vec<_>>();
    crate::ask::withdraw_asks_conn(conn, &obsolete, now)?;
    Ok(obsolete.len())
}

/// One refire fired from a source campaign, as `list_spec_refire_successors`
/// reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecRefireSuccessor {
    pub campaign_id: String,
    pub created_at_ms: i64,
    /// The successor's rulings never changed the fold: it recorded a failed ruling
    /// application, or its fire was refused before it could run.
    pub ruling_application_failed: bool,
}

// A campaign records its source. Only a refire that ended before it became a campaign
// has nothing but a consult row, and that one can't be `done`. Read no other prompt: the
// prompts of all consults are the largest part of the table.
const SPEC_REFIRE_SUCCESSORS_SQL: &str = "
    WITH wanted AS MATERIALIZED (SELECT value AS source FROM json_each(?1)),
    prompt_parents AS MATERIALIZED (
        SELECT q.consult_id, q.created_at, json_extract(
            CASE WHEN json_valid(q.prompt_json) THEN q.prompt_json ELSE '{}' END, '$.refiredFrom') AS source
        FROM (SELECT consult_id AS id FROM consult INDEXED BY board_version_consult_owner_idx
              WHERE phase!='done' EXCEPT SELECT campaign_id FROM campaign) alone
        CROSS JOIN consult q ON q.consult_id=alone.id AND q.consult_kind='spec'),
    links AS (
        SELECT c.refired_from AS source, q.consult_id, q.created_at
        FROM wanted JOIN campaign c ON c.refired_from=wanted.source
                    JOIN consult q ON q.consult_id=c.campaign_id
        UNION
        SELECT p.source, p.consult_id, p.created_at
        FROM prompt_parents p WHERE p.source IN (SELECT source FROM wanted))
    SELECT source, consult_id, created_at, EXISTS(
        SELECT 1 FROM spec_ruling_application a
        WHERE a.campaign_id=links.consult_id AND (a.outcome!='applied' OR a.reason IS NOT NULL))
      OR EXISTS(
        SELECT 1 FROM consult f WHERE f.consult_id=links.consult_id
          AND f.fire_state='committed' AND f.phase='failed'
          AND json_extract(f.fire_completion_json, '$.legacy_incomplete') IS NULL)
    FROM links WHERE source!=consult_id ORDER BY source, created_at, consult_id";

impl AlfonsoCoreStore {
    /// Repair obsolete park asks left open by older cores or an interrupted
    /// driver. The reader only gates entry; the writer rechecks the asks and
    /// their parking state in the same transaction as withdrawal.
    pub fn withdraw_obsolete_spec_park_asks(
        &self,
        campaign_id: &str,
        now: i64,
    ) -> Result<usize, String> {
        let has_candidates = self
            .with_read(|conn| Ok(!open_spec_park_asks(conn, campaign_id)?.is_empty()))
            .map_err(|error| error.to_string())?;
        if !has_candidates {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let count = withdraw_obsolete_spec_park_asks_conn(&tx, campaign_id, now)?;
            tx.commit_input()?;
            Ok(count)
        })
        .map_err(|error| error.to_string())
    }

    /// Return the successor that prevents another refire of this closed source.
    /// Canceling that successor before review releases the restriction without
    /// reopening the source. Promoting a later successor reinstates it.
    pub fn spec_refire_superseding_successor(
        &self,
        campaign_id: &str,
    ) -> Result<Option<String>, String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let source = get_campaign_conn(&tx, campaign_id)?
                .ok_or_else(|| invariant("spec refire source disappeared"))?;
            let successor_id = spec_refire_superseding_successor_conn(&tx, &source)?;
            let recorded: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM spec_decision WHERE campaign_id=?1
                 AND trigger IN (?2,?3))",
                params![
                    campaign_id,
                    SPEC_REFIRE_SUPERSESSION,
                    SPEC_REFIRE_SUPERSESSION_RELEASED
                ],
                |row| row.get(0),
            )?;
            // Older cancellations had no release event. Repair only that legacy
            // case after checking the canceled successor's durable round history.
            if !recorded {
                if let Some(id) = successor_id.as_deref() {
                    if spec_canceled_before_first_round_conn(&tx, id)? {
                        let successor = get_campaign_conn(&tx, id)?
                            .ok_or_else(|| invariant("canceled successor disappeared"))?;
                        if successor.refired_from.as_deref() == Some(campaign_id) {
                            record_spec_refire_supersession_tx(
                                &tx,
                                campaign_id,
                                id,
                                true,
                                successor.updated_at,
                            )?;
                            tx.commit()?;
                            return Ok(None);
                        }
                    }
                }
            }
            tx.commit()?;
            Ok(successor_id)
        })
        .map_err(|error| error.to_string())
    }

    /// Every refire fired from `source_id`, oldest first: the successor's id, when
    /// its consult was created, and whether its ruling application recorded a
    /// failure. A successor still a consult (not yet promoted to a campaign) is
    /// found through the `refiredFrom` its prompt records.
    pub fn list_spec_refire_successors(
        &self,
        source_id: &str,
    ) -> Result<Vec<SpecRefireSuccessor>, String> {
        self.list_spec_refire_successors_for_sources(&[source_id])
            .map(|mut by_source| by_source.remove(source_id).unwrap_or_default())
    }

    /// List historical successors for all the requested sources in one snapshot.
    /// A source with no successors has no entry in the result.
    pub fn list_spec_refire_successors_for_sources(
        &self,
        source_ids: &[&str],
    ) -> Result<BTreeMap<String, Vec<SpecRefireSuccessor>>, String> {
        if source_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let wanted = serde_json::to_string(source_ids).map_err(|error| error.to_string())?;
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(SPEC_REFIRE_SUCCESSORS_SQL)?;
            let rows = statement.query_map([wanted], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    SpecRefireSuccessor {
                        campaign_id: row.get(1)?,
                        created_at_ms: row.get(2)?,
                        ruling_application_failed: row.get(3)?,
                    },
                ))
            })?;
            let mut by_source = BTreeMap::<_, Vec<_>>::new();
            for row in rows {
                let (source, successor) = row?;
                by_source.entry(source).or_default().push(successor);
            }
            Ok(by_source)
        })
        .map_err(|error| error.to_string())
    }

    pub fn spec_canceled_before_first_round(&self, campaign_id: &str) -> Result<bool, String> {
        self.with_conn(|conn| spec_canceled_before_first_round_conn(conn, campaign_id))
            .map_err(|error| error.to_string())
    }

    pub fn spec_resume_reminder_source_is_parked(&self, campaign_id: &str) -> Result<bool, String> {
        self.with_conn(|conn| spec_campaign_owner_parked_conn(conn, campaign_id))
            .map_err(|error| error.to_string())
    }

    pub fn spec_refire_wall_is_current(
        &self,
        campaign_id: &str,
        ask_id: &str,
    ) -> Result<bool, String> {
        self.with_read(|conn| spec_refire_wall_is_current_conn(conn, campaign_id, ask_id))
            .map_err(|error| error.to_string())
    }

    /// Bank a recovered slice plan and its producing reply before retiring the phase.
    /// The ordinary path has no new attempt: its merge reply is already settled.
    pub fn park_spec_mint_pending_with_attempt(
        &self,
        input: &ParkSpecMintPendingInput,
        attempt_id: Option<&str>,
    ) -> CampaignStoreResult<MutationOutcome> {
        validate_timestamp(input.now)?;
        if serde_json::from_str::<Value>(&input.slice_plan_json).is_err() {
            return Err(err("slice plan must be valid JSON"));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let campaign = get_campaign_conn(&tx, &input.campaign_id)?
                .ok_or_else(|| invariant("spec campaign does not exist"))?;
            if campaign.phase != CampaignPhase::Synthesize
                || campaign.phase_epoch != input.expected_phase_epoch
                || campaign.lease_generation != input.expected_generation
            {
                return Ok(MutationOutcome::LostGeneration);
            }
            let has_result: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM synthesis_result WHERE consult_id=?1)",
                params![input.campaign_id],
                |row| row.get(0),
            )?;
            if !has_result {
                return Err(invariant("spec mint park requires a final aggregator result"));
            }
            // Callers end a validation-only campaign before they get here. Whichever of
            // them misses that, a campaign fired only for its review never starts work.
            let validation_only: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM spec_validation WHERE consult_id=?1 AND validation_only!=0)",
                params![input.campaign_id],
                |row| row.get(0),
            )?;
            if validation_only {
                return Err(invariant("a validation-only spec campaign cannot mint"));
            }
            if let Some(attempt_id) = attempt_id {
                let replied = tx.execute(
                    "UPDATE llm_attempt SET state='replied',result_ref='campaign.slice_plan_json',
                       settled_at=?1,next_action_at=?1
                     WHERE attempt_id=?2 AND consult_id=?3 AND phase='synthesize'
                       AND subject_key='spec-aggregator-slice-plan' AND phase_epoch=?4
                       AND state IN ('sent','canceling') AND settled_at IS NULL",
                    params![input.now, attempt_id, input.campaign_id, input.expected_phase_epoch],
                )?;
                if replied != 1 {
                    return Ok(MutationOutcome::LostGeneration);
                }
            }
            let authority = tx.execute(
                "UPDATE consult SET phase='mint_pending',round=-1,phase_epoch=phase_epoch+1,updated_at=?1
                 WHERE consult_id=?2 AND consult_kind='spec' AND phase='synthesize' AND phase_epoch=?3",
                params![input.now, input.campaign_id, input.expected_phase_epoch],
            )?;
            if authority != 1 {
                return Ok(MutationOutcome::LostGeneration);
            }
            let follower = tx.execute(
                "UPDATE campaign SET phase='mint_pending',round_cursor=-1,phase_epoch=phase_epoch+1,
                  holding_reason='mint_pending',slice_plan_json=?1,updated_at=?2
                 WHERE campaign_id=?3 AND phase='synthesize' AND phase_epoch=?4 AND lease_generation=?5",
                params![input.slice_plan_json, input.now, input.campaign_id,
                    input.expected_phase_epoch, input.expected_generation],
            )?;
            if follower != 1 {
                return Err(invariant("spec campaign follower lost during mint park"));
            }
            withdraw_obsolete_spec_park_asks_conn(&tx, &input.campaign_id, input.now)?;
            tx.commit_input()?;
            Ok(MutationOutcome::Applied)
        })
        .map_err(err)
    }

    /// Repair an owner park written by an older core without retiring its attempts.
    /// Recheck the owner-park predicate under the write transaction: a concurrently
    /// resumed campaign must keep its active generation and still refuse refire.
    pub fn settle_spec_parked_attempts(
        &self,
        campaign_id: &str,
        now: i64,
    ) -> Result<usize, String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if !spec_campaign_owner_parked_conn(&tx, campaign_id)? {
                return Ok(0);
            }
            let settled = crate::consult::settle_spec_parked_attempts_tx(&tx, campaign_id, now)?;
            tx.commit()?;
            Ok(settled)
        })
        .map_err(|error| error.to_string())
    }

    /// Parked spec campaigns fired from `draft_path`, other than `except_id`, with
    /// no refire successor. A fresh root fired from the same draft replaces them.
    pub fn parked_spec_campaigns_for_draft(
        &self,
        draft_path: &str,
        except_id: &str,
    ) -> Result<Vec<String>, String> {
        self.with_conn(|conn| {
            let mut statement = conn.prepare(
                "SELECT campaign_id FROM campaign
                 WHERE spec_draft_path=?1 AND campaign_id!=?2
                   AND phase NOT IN ('done','failed','superseded')
                 ORDER BY created_at,campaign_id",
            )?;
            let candidates = statement
                .query_map(params![draft_path, except_id], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut parked = Vec::new();
            for candidate in candidates {
                if spec_campaign_owner_parked_conn(conn, &candidate)?
                    && live_spec_refire_successor_conn(conn, &candidate, None)?.is_none()
                {
                    parked.push(candidate);
                }
            }
            Ok(parked)
        })
        .map_err(|error| error.to_string())
    }

    /// Close a parked spec campaign as superseded by a fresh root fired from the
    /// same draft. Rechecks the park inside the transaction so a campaign the
    /// owner resumed meanwhile is left alone; returns whether it was closed.
    pub fn supersede_parked_spec_campaign(
        &self,
        source_id: &str,
        successor_id: &str,
        correction: Option<&prefrontal_core::consult::TerminalNotifyIntent>,
        now: i64,
    ) -> Result<bool, String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if !spec_campaign_owner_parked_conn(&tx, source_id)? {
                return Ok(false);
            }
            supersede_spec_refire_source_tx(&tx, source_id, successor_id, None, correction, now)?;
            tx.commit()?;
            Ok(true)
        })
        .map_err(|error| error.to_string())
    }

    pub fn retire_spec_resume_reminder_if_stale(
        &self,
        effect_id: &str,
        source_id: &str,
        now: i64,
    ) -> Result<bool, String> {
        if self.spec_resume_reminder_source_is_parked(source_id)? {
            return Ok(false);
        }
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE effect_intent
                 SET status='superseded', terminal_reason='spec_resume_source_not_parked',
                     settled_at=COALESCE(settled_at, ?3), next_reconcile_at=NULL
                 WHERE effect_id=?1 AND status IN ('sent_pending','outcome_unknown')
                   AND ((instr(effect_id, 'notify-owner-loop-escalation-' || ?2 || '-r') = 1)
                     OR (instr(effect_id, 'notify-owner-loop-park-consumed-' || ?2 || '-r') = 1)
                     OR (json_type(CASE WHEN json_valid(payload_json) THEN payload_json ELSE '{}' END,'$.ask_reminder')='object' AND instr(payload_json, ?2) > 0
                         AND instr(lower(payload_json), 'refire') > 0))",
                params![effect_id, source_id, now],
            )
            .map(|changed| changed == 1)
        })
        .map_err(|error| error.to_string())
    }

    /// Publish the owner question with the parked candidate so a retry cannot
    /// leave an open ask in a phase that can't consume its answer. Keep synthesis
    /// durable so the owner can approve it without another generation leg.
    pub fn park_spec_owner_mint(
        &self,
        campaign: &CampaignRecord,
        panel: Option<&prefrontal_core::consult::PanelRoundInput>,
        plan: &prefrontal_core::campaign::SpecSlicePlan,
        ask: &RecordAskInput,
        decision_round: i64,
        now: i64,
    ) -> Result<bool, String> {
        let next_round = campaign.spec_rounds_ran();
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if !matches!(campaign.phase, CampaignPhase::Synthesize | CampaignPhase::MintPending | CampaignPhase::Mint) {
                return Ok(false);
            }
            crate::consult::settle_spec_parked_attempts_tx(&tx, &campaign.campaign_id, now)?;
            let changed = tx.execute(
                "UPDATE consult SET phase='fanout',round=?1,phase_epoch=phase_epoch+1,updated_at=?2
                 WHERE consult_id=?3 AND consult_kind='spec' AND phase=?4 AND phase_epoch=?5
                   AND EXISTS (SELECT 1 FROM campaign WHERE campaign_id=?3 AND lease_generation=?6)",
                params![next_round, now, campaign.campaign_id, campaign.phase.token(), campaign.phase_epoch, campaign.lease_generation],
            )?;
            if changed != 1 { return Ok(false); }
            crate::ask::ask_spec_owner_about_plan_conn(&tx, ask, decision_round, now)?;
            let plan_json = serde_json::to_string(plan).map_err(|error| invariant(error.to_string()))?;
            let follower = tx.execute(
                "UPDATE campaign SET phase='fanout',round_cursor=?1,phase_epoch=phase_epoch+1,
                 holding_reason='escalation_parked',slice_plan_json=?2,updated_at=?3
                 WHERE campaign_id=?4 AND phase=?5 AND phase_epoch=?6 AND lease_generation=?7",
                params![next_round, plan_json, now, campaign.campaign_id, campaign.phase.token(), campaign.phase_epoch, campaign.lease_generation],
            )?;
            if follower != 1 { return Err(invariant("owner mint park lost campaign follower")); }
            tx.execute(
                "INSERT OR IGNORE INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at)
                 VALUES (?1,?2,?3,0,?4)",
                params![campaign.campaign_id, format!("owner-mint-{}", campaign.campaign_id),
                    serde_json::json!({"slice_plan": plan}).to_string(), now],
            )?;
            // A recovered Mint state may carry a newer validated plan than its
            // synthesis row. Approval must resume the candidate shown in the ask.
            tx.execute(
                "UPDATE synthesis_result SET result_json=json_set(result_json,'$.slice_plan',json(?2)) WHERE consult_id=?1",
                params![campaign.campaign_id, plan_json],
            )?;
            if let Some(panel) = panel {
                tx.execute(
                    "INSERT OR IGNORE INTO panel_round
                     (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,shortfall_json,selection_meta_json,created_at)
                     VALUES (?1,?2,?3,?4,?5,(SELECT next_unit_seq-1 FROM consult WHERE consult_id=?1),?6,?7,?8)",
                    params![campaign.campaign_id, next_round, panel.panel_json, panel.runner_up_json,
                        panel.admission_snapshot_ref, panel.shortfall_json, panel.selection_meta_json, now],
                )?;
            }
            tx.commit_input()?;
            Ok(true)
        }).map_err(|error| error.to_string())
    }

    /// Return the phase that can drive after an owner chooses more review.
    pub fn resume_spec_escalation(
        &self,
        campaign_id: &str,
        now: i64,
    ) -> Result<Option<CampaignPhase>, String> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            if live_spec_refire_successor_conn(&tx, campaign_id, None)?.is_some() {
                return Ok(None);
            }
            let needs_first_panel: Option<i64> = tx.query_row(
                "SELECT phase_epoch FROM campaign
                 WHERE campaign_id=?1 AND phase='fanout' AND holding_reason='escalation_parked'
                   AND round_cursor=0 AND spec_rounds_used=0
                   AND NOT EXISTS (SELECT 1 FROM panel_round WHERE consult_id=?1 AND round=0)",
                [campaign_id],
                |row| row.get(0),
            ).optional()?;
            let resumed_phase = if let Some(phase_epoch) = needs_first_panel {
                // A zero-round mint candidate did not need seats. Count round 0
                // only when normal seating opens it, after any shortfall answer.
                let authority = tx.execute(
                    "UPDATE consult SET phase='spec_rounds_pending',round=-1,phase_epoch=phase_epoch+1,updated_at=?1
                     WHERE consult_id=?2 AND consult_kind='spec' AND phase='fanout' AND round=0 AND phase_epoch=?3",
                    params![now, campaign_id, phase_epoch],
                )?;
                if authority != 1 { return Ok(None); }
                let follower = tx.execute(
                    "UPDATE campaign SET phase='spec_rounds_pending',round_cursor=-1,phase_epoch=phase_epoch+1,
                       holding_reason=NULL,updated_at=?1
                     WHERE campaign_id=?2 AND phase='fanout' AND holding_reason='escalation_parked' AND phase_epoch=?3",
                    params![now, campaign_id, phase_epoch],
                )?;
                if follower != 1 { return Err(invariant("owner continue lost campaign follower")); }
                CampaignPhase::SpecRoundsPending
            } else {
                // The pre-seated round starts now. MAX avoids counting it twice
                // for older parks that counted it before the owner answered.
                let changed = tx.execute(
                    "UPDATE campaign SET holding_reason=NULL,updated_at=?1,
                    spec_rounds_used=MAX(spec_rounds_used, round_cursor+1)
                     WHERE campaign_id=?2 AND phase='fanout' AND holding_reason='escalation_parked'",
                    params![now, campaign_id],
                )?;
                if changed != 1 { return Ok(None); }
                CampaignPhase::Fanout
            };
            tx.execute("DELETE FROM synthesis_result WHERE consult_id=?1", params![campaign_id])?;
            // Continuing a plan-only refire starts real review rounds; it must
            // no longer route its next merge through zero-round generation.
            tx.execute("UPDATE consult SET prompt_json=json_remove(prompt_json,'$.specRefireMode') WHERE consult_id=?1", params![campaign_id])?;
            withdraw_obsolete_spec_park_asks_conn(&tx, campaign_id, now)?;
            tx.commit_input()?;
            Ok(Some(resumed_phase))
        })
        .map_err(|error| error.to_string())
    }

    /// Route an owner-approved parked fold to the ordinary synthesis/mint gate.
    /// The final aggregator result already lives in the immutable decision round, so
    /// no extra panel round or model call is introduced by this transition.
    pub fn fold_spec_escalation(
        &self,
        campaign_id: &str,
        decision_round: i64,
        now: i64,
    ) -> Result<bool, String> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, rusqlite::TransactionBehavior::Immediate)?;
            if live_spec_refire_successor_conn(&tx, campaign_id, None)?.is_some() {
                return Ok(false);
            }
            let parked: Option<(i64, i64)> = tx
                .query_row(
                    "SELECT phase_epoch,round_cursor FROM campaign
                     WHERE campaign_id=?1 AND phase='fanout' AND holding_reason='escalation_parked'",
                    params![campaign_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((phase_epoch, round_cursor)) = parked else {
                return Ok(false);
            };
            if round_cursor != decision_round + 1 && !(round_cursor == 0 && decision_round == 0) {
                return Ok(false);
            }
            let has_synthesis: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM synthesis_result WHERE consult_id=?1)",
                params![campaign_id], |row| row.get(0),
            )?;
            if !has_synthesis {
            let aggregator_json: String = tx.query_row(
                "SELECT aggregator_json FROM spec_round WHERE campaign_id=?1 AND round=?2",
                params![campaign_id, decision_round],
                |row| row.get(0),
            )?;
            let attempt_id: String = tx.query_row(
                "SELECT attempt_id FROM llm_attempt
                 WHERE consult_id=?1 AND phase='merge' AND round=?2
                    AND state='replied' AND result_ref='spec_round' AND subject_key=?3
                 ORDER BY attempt_n DESC LIMIT 1",
                 params![campaign_id, decision_round, prefrontal_core::consult::SPEC_AGGREGATOR_SUBJECT],
                |row| row.get(0),
            )?;
            tx.execute(
                "INSERT OR IGNORE INTO synthesis_result
                 (consult_id,attempt_id,result_json,mechanical,created_at)
                 VALUES (?1,?2,?3,0,?4)",
                params![campaign_id, attempt_id, aggregator_json, now],
            )?;
            }
            let authority = tx.execute(
                "UPDATE consult SET phase='synthesize',round=-1,phase_epoch=phase_epoch+1,updated_at=?1
                 WHERE consult_id=?2 AND consult_kind='spec' AND phase='fanout' AND phase_epoch=?3",
                params![now, campaign_id, phase_epoch],
            )?;
            if authority != 1 {
                return Ok(false);
            }
            let follower = tx.execute(
                "UPDATE campaign SET phase='synthesize',round_cursor=-1,phase_epoch=phase_epoch+1,
                 holding_reason=NULL,updated_at=?1
                 WHERE campaign_id=?2 AND phase='fanout' AND phase_epoch=?3
                   AND holding_reason='escalation_parked'",
                params![now, campaign_id, phase_epoch],
            )?;
            if follower != 1 {
                return Err(rusqlite::Error::ExecuteReturnedResults);
            }
            withdraw_obsolete_spec_park_asks_conn(&tx, campaign_id, now)?;
            tx.commit_input()?;
            Ok(true)
        })
        .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use prefrontal_core::consult::{ConsultPhase, ConsultStore, LifecyclePhase};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cortexkit_store_types::StorageDescriptor;

    use super::*;
    use crate::{dev_descriptor, AlfonsoCoreStore};

    include!("work_prompt_read_tests.rs");
    include!("spec_refire_history_tests.rs");
    include!("spec_seat_history_tests.rs");

    static NEXT_DB: AtomicUsize = AtomicUsize::new(1);

    struct TestDb {
        path: PathBuf,
        descriptor: StorageDescriptor,
    }

    impl TestDb {
        fn new(label: &str) -> Self {
            let id = NEXT_DB.fetch_add(1, Ordering::Relaxed);
            // nanos: cross-run uniqueness under pid reuse
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .subsec_nanos();
            let path = crate::scratch_root().join(format!(
                "alfonso-campaign-{label}-{}-{nanos}-{id}.sqlite",
                std::process::id()
            ));
            let module_id = format!(
                "prefrontal-core-campaign-{label}-{}-{id}",
                std::process::id()
            );
            let descriptor = dev_descriptor(&module_id, path.to_string_lossy());
            Self { path, descriptor }
        }

        fn open(&self) -> AlfonsoCoreStore {
            crate::open_migrated_for_tests(&self.descriptor).unwrap()
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
            let _ = std::fs::remove_file(self.path.with_extension("sqlite-wal"));
            let _ = std::fs::remove_file(self.path.with_extension("sqlite-shm"));
            let _ = std::fs::remove_file(self.path.with_extension("sqlite.lock"));
        }
    }

    fn input(id: &str) -> crate::work_graph_fixtures::spec_test::SpecCampaignFixture {
        crate::work_graph_fixtures::spec_test::SpecCampaignFixture {
            campaign_id: id.into(),
            caller_kind: "task".into(),
            caller_session: Some("parent".into()),
            caller_directory: "/tmp/project".into(),
            prompt_json: "{}".into(),
            resolved_scope_json: "{}".into(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            panel_context: None,
            caller_harness: None,
            caller_identity: Some(crate::ProjectIdentitySnapshot {
                origin_dir: "/tmp/project".into(),
                project_id: "fixture-project".into(),
                provisional: false,
                provisional_since: None,
            }),
        }
    }

    fn record_campaign_parent_ask(store: &AlfonsoCoreStore, id: &str, request: &str) {
        use prefrontal_core::ask::store::AskStore;

        let ask = serde_json::from_value(json!({
            "requestID": request,
            "recipientKind": "parent_session",
            "askerSessionID": id,
            "taskID": id,
            "parentSessionID": "parent",
            "ownerInstanceID": "broca",
            "question": "How should the campaign proceed?",
            "defaultDecision": "wait",
            "askedAt": 10,
        }))
        .unwrap();
        store.record(&ask).unwrap();
    }

    #[test]
    fn spec_park_ask_cleanup_skips_writer_without_park_candidates() {
        let db = TestDb::new("spec-park-ask-reader");
        let store = db.open();
        let id = "ct_no_park_asks";
        store.seed_spec_campaign(&input(id), 1).unwrap();

        let writers = store.writer_access_call_count();
        assert_eq!(store.withdraw_obsolete_spec_park_asks(id, 11).unwrap(), 0);
        assert_eq!(store.writer_access_call_count(), writers);

        record_campaign_parent_ask(&store, id, "ordinary-parent-ask");
        let writers = store.writer_access_call_count();
        assert_eq!(store.withdraw_obsolete_spec_park_asks(id, 12).unwrap(), 0);
        assert_eq!(store.writer_access_call_count(), writers);
    }

    #[test]
    fn spec_park_ask_cleanup_withdraws_obsolete_round_without_loading_document() {
        use prefrontal_core::ask::store::AskStore;

        let db = TestDb::new("spec-park-ask-withdrawal");
        let store = db.open();
        let id = "ct_parked_round";
        store.seed_spec_campaign(&input(id), 1).unwrap();
        // The campaign row can lag the consult row, which owns phase and round.
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE consult SET phase='fanout',round=2 WHERE consult_id=?1",
                    [id],
                )?;
                conn.execute(
                    "UPDATE campaign SET holding_reason='escalation_parked' WHERE campaign_id=?1",
                    [id],
                )?;
                Ok(())
            })
            .unwrap();
        let request = format!("owner-loop-{id}-r1");
        record_campaign_parent_ask(&store, id, &request);
        assert_eq!(store.withdraw_obsolete_spec_park_asks(id, 11).unwrap(), 0);
        assert!(store.get(&request).unwrap().unwrap().canceled_at.is_none());

        store
            .with_conn(|conn| conn.execute("UPDATE consult SET round=3 WHERE consult_id=?1", [id]))
            .unwrap();
        let decodes = crate::consult::CAMPAIGN_DECODES.with(std::cell::Cell::get);
        assert_eq!(store.withdraw_obsolete_spec_park_asks(id, 12).unwrap(), 1);
        assert_eq!(
            crate::consult::CAMPAIGN_DECODES.with(std::cell::Cell::get),
            decodes
        );
        let ask = store.get(&request).unwrap().unwrap();
        assert_eq!(ask.canceled_at, Some(12));
        assert!(ask.answer.is_none());

        let writers = store.writer_access_call_count();
        assert_eq!(store.withdraw_obsolete_spec_park_asks(id, 13).unwrap(), 0);
        assert_eq!(store.writer_access_call_count(), writers);
    }

    #[test]
    fn unchanged_campaign_lease_reads_skip_documents_and_maintenance_until_due() {
        let db = TestDb::new("campaign-revision-cache");
        let store = db.open();
        store.seed_spec_campaign(&input("cached"), 1).unwrap();
        store.with_conn(|c| c.execute("UPDATE campaign SET lease_owner_id='owner',lease_expires_at=1000 WHERE campaign_id='cached'", [])).unwrap();
        let first = store.get_campaign("cached").unwrap().unwrap();
        let decodes = crate::consult::CAMPAIGN_DECODES.with(std::cell::Cell::get);
        for _ in 0..3 {
            assert_eq!(store.get_campaign("cached").unwrap().unwrap(), first);
            assert!(store
                .campaign_maintenance_due_ids("owner", 100, 100)
                .unwrap()
                .is_empty());
        }
        assert_eq!(
            crate::consult::CAMPAIGN_DECODES.with(std::cell::Cell::get),
            decodes,
            "unchanged campaigns must not be fully decoded again"
        );
        assert_eq!(
            store
                .campaign_maintenance_due_ids("owner", 900, 100)
                .unwrap(),
            vec!["cached"]
        );
        assert_eq!(
            store
                .campaign_maintenance_due_ids("other-owner", 100, 100)
                .unwrap(),
            vec!["cached"],
            "foreign owners still need the liveness fence"
        );
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE campaign SET lease_expires_at=2000 WHERE campaign_id='cached'",
                    [],
                )
            })
            .unwrap();
        assert_eq!(
            store
                .get_campaign("cached")
                .unwrap()
                .unwrap()
                .lease_expires_at,
            Some(2000)
        );
        assert_eq!(
            crate::consult::CAMPAIGN_DECODES.with(std::cell::Cell::get),
            decodes + 1
        );
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE consult SET phase='gather',phase_epoch=1 WHERE consult_id='cached'",
                    [],
                )
            })
            .unwrap();
        assert_eq!(
            store.get_campaign("cached").unwrap().unwrap().phase,
            CampaignPhase::Gather,
            "the consult lifecycle overlays the campaign follower"
        );
        store
            .with_conn(|c| {
                c.execute_batch(
                    "UPDATE campaign SET archived_at=2,archive_reason='test' WHERE campaign_id='cached';",
                )
            })
            .unwrap();
        assert!(
            store
                .campaign_maintenance_due_ids("owner", 100, 100)
                .unwrap()
                .is_empty(),
            "archived followers have no live lease to maintain"
        );
        store
            .with_conn(|c| c.execute("DELETE FROM campaign WHERE campaign_id='cached'", []))
            .unwrap();
        assert!(
            store
                .campaign_maintenance_due_ids("owner", 100, 100)
                .unwrap()
                .is_empty(),
            "consults without followers have no live lease to maintain"
        );
        assert!(store.get_campaign("cached").unwrap().is_none());
    }

    #[test]
    fn owner_loop_mint_answer_fences_refire_lineage_transaction() {
        use crate::spec_decision::{
            InsertSpecDecisionInput, SpecDecisionKind, SpecDecisionVerdict,
        };
        for consumed in [false, true] {
            let db = TestDb::new("owner-mint-lineage-fence");
            let store = db.open();
            let id = "ct_owner_mint_source";
            let successor = "ct_owner_mint_successor";
            store.seed_spec_campaign(&input(id), 100).unwrap();
            store.seed_spec_campaign(&input(successor), 100).unwrap();
            let ask_id = format!("owner-loop-{id}-r0");
            store.with_conn(|conn| {
                conn.execute("UPDATE campaign SET phase='fanout',round_cursor=1,holding_reason='escalation_parked' WHERE campaign_id=?1", [id])?;
                conn.execute("UPDATE consult SET consult_kind='spec',phase='fanout',round=1 WHERE consult_id=?1", [id])?;
                conn.execute("INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,question,blocking,asked_at,answer,answered_at)
                    VALUES (?1,'user',?2,'Fold or park?',1,100,'fold and mint as-is',101)", params![ask_id, id])?;
                Ok(())
            }).unwrap();
            if consumed {
                store
                    .consume_spec_owner_answer(
                        &InsertSpecDecisionInput {
                            campaign_id: id.into(),
                            round_index: 0,
                            kind: SpecDecisionKind::OwnerAnswer,
                            verdict: Some(SpecDecisionVerdict::FoldAndMint),
                            trigger: None,
                            trajectory_json: "[]".into(),
                            novelty_rate: None,
                            chair_supply_ids_json: "[]".into(),
                            section_citations_json: "[]".into(),
                            payload_text: json!({"decision": "fold_and_mint"}).to_string(),
                            actor: "campaign_owner".into(),
                            created_at_ms: 101,
                        },
                        &ask_id,
                        "fold and mint as-is",
                        None,
                        101,
                    )
                    .unwrap();
            }
            let error = store
                .with_conn(|conn| {
                    let tx = conn.unchecked_transaction()?;
                    supersede_spec_refire_source_tx(&tx, id, successor, None, None, 102)
                })
                .unwrap_err();
            assert!(error.to_string().contains("refire is refused"), "{error}");
            assert!(store
                .get_campaign(id)
                .unwrap()
                .unwrap()
                .is_escalation_parked());
            assert!(store
                .spec_refire_superseding_successor(id)
                .unwrap()
                .is_none());
        }
    }

    #[test]
    fn cancel_spec_at_mint_pending_terminalizes_before_graph_exists() {
        let db = TestDb::new("cancel-spec-mint-pending");
        let store = db.open();
        let id = "ct_cancel_spec_mint_pending";
        let now = 100;
        store.seed_spec_campaign(&input(id), now).unwrap();
        let slice_plan = json!({
            "schema": 1,
            "slices": [{
                "id": "cancel-before-mint",
                "acceptance_criteria": ["No work runs after cancellation."],
                "dependencies": [],
                "file_fence": ["src/**"]
            }]
        });
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                tx.execute(
                    "UPDATE consult SET consult_kind='spec',phase='synthesize',round=-1,phase_epoch=4 WHERE consult_id=?1",
                    params![id],
                )?;
                tx.execute(
                    "UPDATE campaign SET phase='synthesize',round_cursor=-1,phase_epoch=4,spec_document_json=?2 WHERE campaign_id=?1",
                    params![id, json!({"schema": 1, "sections": {}}).to_string()],
                )?;
                tx.execute(
                    "INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?2,?3,0,?4)",
                    params![id, format!("{id}-aggregator"), json!({"slice_plan": slice_plan}).to_string(), now],
                )?;
                tx.commit()
            })
            .unwrap();

        let campaign = store.get_campaign(id).unwrap().unwrap();
        assert_eq!(
            store
                .park_spec_mint_pending(&ParkSpecMintPendingInput {
                    campaign_id: id.into(),
                    expected_generation: campaign.lease_generation,
                    expected_phase_epoch: 4,
                    slice_plan_json: slice_plan.to_string(),
                    now: now + 1,
                })
                .unwrap(),
            MutationOutcome::Applied
        );
        let consult = store.get_consult(id).unwrap().unwrap();
        let campaign = store.get_campaign(id).unwrap().unwrap();
        assert_eq!(consult.phase, LifecyclePhase::MintPending);
        assert_eq!(campaign.phase, CampaignPhase::MintPending);
        assert_eq!(consult.phase_epoch, campaign.phase_epoch);

        assert_eq!(
            store
                .cancel_spec(
                    id,
                    CampaignPhase::MintPending,
                    consult.phase_epoch,
                    "canceled",
                    now + 2,
                )
                .unwrap(),
            MutationOutcome::Applied
        );
        assert_eq!(
            store.get_consult(id).unwrap().unwrap().phase,
            LifecyclePhase::Failed
        );
        assert_eq!(
            store.get_campaign(id).unwrap().unwrap().phase,
            CampaignPhase::Failed
        );
        let (work_items, dispatch_intents): (i64, i64) = store
            .with_conn(|conn| {
                Ok((
                    conn.query_row(
                        "SELECT COUNT(*) FROM work_items WHERE campaign_id=?1",
                        params![id],
                        |row| row.get(0),
                    )?,
                    conn.query_row(
                        "SELECT COUNT(*) FROM work_dispatch_intent WHERE campaign_id=?1",
                        params![id],
                        |row| row.get(0),
                    )?,
                ))
            })
            .unwrap();
        assert_eq!((work_items, dispatch_intents), (0, 0));
    }

    #[test]
    fn cancel_spec_retracts_pending_clarify_asks() {
        // A spec that dies outside the clarify phase must not leave its clarify
        // ask pending: the renudge sweep would keep waking the caller with a
        // question whose answer leg refuses.
        let db = TestDb::new("cancel-spec-retracts-asks");
        let store = db.open();
        let id = "ct_cancel_spec_asks";
        let now = 100;
        store.seed_spec_campaign(&input(id), now).unwrap();
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                tx.execute(
                    "UPDATE consult SET consult_kind='spec',phase='merge',round=4,phase_epoch=6 WHERE consult_id=?1",
                    params![id],
                )?;
                tx.execute(
                    "UPDATE campaign SET phase='merge',round_cursor=4,phase_epoch=6 WHERE campaign_id=?1",
                    params![id],
                )?;
                tx.execute(
                    "INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,parent_session_id,question,blocking,asked_at)
                     VALUES (?1,'parent',?2,'ses_caller','Which auth flow should S2 assume?',1,?3)",
                    params![format!("clarify-{id}-n1"), id, now],
                )?;
                tx.commit()
            })
            .unwrap();

        assert_eq!(
            store
                .cancel_spec(id, CampaignPhase::Merge, 6, "merge exhausted", now + 2)
                .unwrap(),
            MutationOutcome::Applied
        );
        let (canceled_at, resolution_at): (Option<i64>, Option<i64>) = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT canceled_at, resolution_at FROM ask_requests WHERE request_id=?1",
                    params![format!("clarify-{id}-n1")],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .unwrap();
        assert_eq!(canceled_at, Some(now + 2));
        assert_eq!(resolution_at, Some(now + 2));
    }

    #[test]
    fn validation_marker_controls_done_exit_and_requires_final_report_row() {
        let db = TestDb::new("validation-done-transition");
        let store = db.open();
        let marked = "ct_validation_marked";
        let unmarked = "ct_validation_unmarked";
        store.seed_spec_campaign(&input(marked), 100).unwrap();
        store.seed_spec_campaign(&input(unmarked), 100).unwrap();
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                for id in [marked, unmarked] {
                    tx.execute(
                        "UPDATE consult SET consult_kind='spec',phase='synthesize',round=-1,phase_epoch=4 WHERE consult_id=?1",
                        params![id],
                    )?;
                    tx.execute(
                        "UPDATE campaign SET phase='synthesize',round_cursor=-1,phase_epoch=4 WHERE campaign_id=?1",
                        params![id],
                    )?;
                    tx.execute(
                        "INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at)
                         VALUES (?1,?2,?3,0,?4)",
                        params![id, format!("{id}-aggregator"), "{\"slice_plan\":null}", 100],
                    )?;
                }
                tx.execute(
                    "INSERT INTO spec_validation(consult_id,validation_only,requested_at)
                     VALUES (?1,1,?2)",
                    params![marked, 100],
                )?;
                tx.commit()
            })
            .unwrap();

        let marked_campaign = store.get_campaign(marked).unwrap().unwrap();
        let error = store
            .park_spec_mint_pending(&ParkSpecMintPendingInput {
                campaign_id: marked.into(),
                expected_generation: marked_campaign.lease_generation,
                expected_phase_epoch: marked_campaign.phase_epoch,
                slice_plan_json: "{}".into(),
                now: 101,
            })
            .unwrap_err();
        assert!(error.to_string().contains("validation-only"), "{error}");
        assert_eq!(
            store.get_consult(marked).unwrap().unwrap().phase,
            LifecyclePhase::Synthesize
        );
        assert_eq!(
            store
                .transition_campaign(
                    marked,
                    marked_campaign.lease_generation,
                    CampaignPhase::Synthesize,
                    marked_campaign.phase_epoch,
                    CampaignPhase::Done,
                    -1,
                    101,
                )
                .unwrap(),
            MutationOutcome::Applied
        );
        assert_eq!(
            store.get_consult(marked).unwrap().unwrap().phase,
            LifecyclePhase::Done
        );

        let unmarked_campaign = store.get_campaign(unmarked).unwrap().unwrap();
        let error = store
            .transition_campaign(
                unmarked,
                unmarked_campaign.lease_generation,
                CampaignPhase::Synthesize,
                unmarked_campaign.phase_epoch,
                CampaignPhase::Done,
                -1,
                101,
            )
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("transition readiness is not satisfied"));
    }

    #[test]
    fn spec_merge_aggregator_prepares_without_request_execution_rows() {
        use prefrontal_core::consult::types::PrepareLlmAttemptInput;
        let db = TestDb::new("spec-merge-prepare");
        let store = db.open();
        let id = "campaign-spec-merge-prepare";
        store.seed_spec_campaign(&input(id), 10).unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE consult SET consult_kind='spec', phase='merge', round=0 WHERE consult_id=?1",
                    params![id],
                )
            })
            .unwrap();
        let payload = "{\"prompt\":\"aggregate\"}";
        let digest = prefrontal_core::consult::evidence::payload_digest(payload).unwrap();
        // Spec merge attempts carry the "spec-aggregator" subject key but have NO
        // request_execution rows; the verdict-merge pending-request lookup must not apply to
        // them, or every aggregator prepare fails with "Query returned no rows".
        store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: format!("{id}-merge-r0-spec-aggregator-a1"),
                    consult_id: id.into(),
                    phase: ConsultPhase::Merge,
                    round: 0,
                    subject_key: "spec-aggregator".into(),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    send_payload_json: payload.into(),
                    payload_digest: digest,
                    registry_context_json: Some("{}".into()),
                    session_id: "ses-spec-agg".into(),
                    send_id: "send-spec-agg".into(),
                    next_action_at: 10,
                },
                10,
            )
            .expect("spec aggregator prepare must not consult request_execution");
    }

    #[test]
    fn clarification_assumption_backfills_identity_keys_on_legacy_rows() {
        let db = TestDb::new("clarify-backfill");
        let store = db.open();
        let id = "campaign-clarify-backfill";
        store.seed_spec_campaign(&input(id), 10).unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE campaign SET phase='clarify' WHERE campaign_id=?1",
                    params![id],
                )?;
                conn.execute(
                    "UPDATE consult SET consult_kind='spec', phase='clarify' WHERE consult_id=?1",
                    params![id],
                )
            })
            .unwrap();
        // A legacy assumption row: recorded without ask_id/question (the pre-fix shape
        // that left the settled ask invisible to the drive's handled-set forever).
        store
            .record_clarification_assumption(&RecordClarificationAssumptionInput {
                campaign_id: id.into(),
                text: "No answer was supplied for clarification 1.".into(),
                ask_id: None,
                question: None,
                now: 20,
            })
            .unwrap();
        // The healing pass re-records the same text WITH identity keys: it must
        // backfill in place (Applied), not short-circuit as ExistingIdentical.
        let outcome = store
            .record_clarification_assumption(&RecordClarificationAssumptionInput {
                campaign_id: id.into(),
                text: "No answer was supplied for clarification 1.".into(),
                ask_id: Some("clarify-x-n1".into()),
                question: Some("gap text".into()),
                now: 30,
            })
            .unwrap();
        assert_eq!(outcome, MutationOutcome::Applied);
        let clarifications: String = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT clarifications_json FROM campaign WHERE campaign_id=?1",
                    params![id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        let rows: Vec<serde_json::Value> = serde_json::from_str(&clarifications).unwrap();
        assert_eq!(rows.len(), 1, "backfill must not duplicate the row");
        assert_eq!(rows[0]["ask_id"], "clarify-x-n1");
        assert_eq!(rows[0]["question"], "gap text");
        // Once healed, the identical input is a true no-op.
        let settled = store
            .record_clarification_assumption(&RecordClarificationAssumptionInput {
                campaign_id: id.into(),
                text: "No answer was supplied for clarification 1.".into(),
                ask_id: Some("clarify-x-n1".into()),
                question: Some("gap text".into()),
                now: 40,
            })
            .unwrap();
        assert_eq!(settled, MutationOutcome::ExistingIdentical);
    }

    #[test]
    fn clarification_writes_refuse_invalid_lists_without_changing_campaign_or_ask() {
        let db = TestDb::new("clarify-invalid-list");
        let store = db.open();
        let id = "clarify-invalid-list";
        let ask_id = "clarify-invalid-list-ask";
        store.seed_spec_campaign(&input(id), 10).unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE campaign SET phase='clarify',clarify_ask_cap=1 WHERE campaign_id=?1",
                    params![id],
                )?;
                conn.execute(
                    "UPDATE consult SET consult_kind='spec',phase='clarify' WHERE consult_id=?1",
                    params![id],
                )
            })
            .unwrap();
        assert_eq!(
            store.record_clarification_ask(
                &RecordClarificationAskInput {
                    campaign_id: id.into(),
                    ask_id: ask_id.into(),
                    parent_session_id: "parent".into(),
                    question: "Which scope?".into(),
                    context: "Choose the scope".into(),
                    asked_at: 11,
                },
                1,
            ),
            Ok(MutationOutcome::Applied)
        );
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET answer='narrow',answered_at=12 WHERE request_id=?1",
                    params![ask_id],
                )
            })
            .unwrap();
        let snapshot = || {
            store
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT c.clarifications_json,c.updated_at,a.consumed_at,a.delivered_at
                         FROM campaign c JOIN ask_requests a ON a.asker_session_id=c.campaign_id
                         WHERE c.campaign_id=?1 AND a.request_id=?2",
                        params![id, ask_id],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, i64>(1)?,
                                row.get::<_, Option<i64>>(2)?,
                                row.get::<_, Option<i64>>(3)?,
                            ))
                        },
                    )
                })
                .unwrap()
        };
        for raw in ["{}", "null", "\"text\"", "1", "true", "{broken"] {
            store
                .with_conn(|conn| {
                    // Bypass JSON validity checks only to simulate corrupt stored bytes.
                    conn.execute_batch("PRAGMA ignore_check_constraints=ON")?;
                    let result = conn.execute(
                        "UPDATE campaign SET clarifications_json=?1 WHERE campaign_id=?2",
                        params![raw, id],
                    );
                    conn.execute_batch("PRAGMA ignore_check_constraints=OFF")?;
                    result
                })
                .unwrap();
            let before = snapshot();
            let answer_error: CampaignStoreError = store
                .record_clarification_answer(&RecordClarificationAnswerInput {
                    campaign_id: id.into(),
                    ask_id: ask_id.into(),
                    answer: "narrow".into(),
                    now: 20,
                })
                .unwrap_err();
            assert!(answer_error.0.contains("campaign.clarifications_json"));
            assert_eq!(snapshot(), before, "answer changed stored state for {raw}");
            let assumption_error: CampaignStoreError = store
                .record_clarification_assumption(&RecordClarificationAssumptionInput {
                    campaign_id: id.into(),
                    text: "Use the narrow scope".into(),
                    ask_id: Some(ask_id.into()),
                    question: Some("Which scope?".into()),
                    now: 21,
                })
                .unwrap_err();
            assert!(assumption_error.0.contains("campaign.clarifications_json"));
            assert_eq!(
                snapshot(),
                before,
                "assumption changed stored state for {raw}"
            );
        }
    }

    /// A clarification answer is resolved when the campaign records it, and the
    /// owner-loop answers a campaign took in are resolved when it ends, each at
    /// its consumption time, so ask retention can delete them. Without those
    /// stamps, resolved asks would be retained forever. An ask belonging to
    /// another campaign's owner decision loop is left alone even when its id
    /// starts with this campaign's id. Its own unconsumed answers close when it ends.
    #[test]
    fn a_campaigns_answers_are_resolved_when_taken_in_and_when_it_ends() {
        let db = TestDb::new("campaign-answer-resolution");
        let store = db.open();
        let id = "answer-resolution";
        let ask_id = "answer-resolution-clarify";
        store.seed_spec_campaign(&input(id), 10).unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE campaign SET phase='clarify',clarify_ask_cap=1 WHERE campaign_id=?1",
                    params![id],
                )?;
                conn.execute(
                    "UPDATE consult SET consult_kind='spec',phase='clarify' WHERE consult_id=?1",
                    params![id],
                )
            })
            .unwrap();
        assert_eq!(
            store.record_clarification_ask(
                &RecordClarificationAskInput {
                    campaign_id: id.into(),
                    ask_id: ask_id.into(),
                    parent_session_id: "parent".into(),
                    question: "Which scope?".into(),
                    context: "Choose the scope".into(),
                    asked_at: 11,
                },
                1,
            ),
            Ok(MutationOutcome::Applied)
        );
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET answer='narrow',answered_at=12 WHERE request_id=?1",
                    params![ask_id],
                )?;
                for (request_id, consumed) in [
                    ("owner-loop-answer-resolution-r1", Some(31)),
                    ("owner-loop-answer-resolution-mint-r2", Some(32)),
                    ("owner-loop-answer-resolution-r3", None),
                    ("owner-loop-answer-resolution-2-r1", Some(33)),
                ] {
                    conn.execute(
                        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,
                           parent_session_id,question,asked_at,answer,answered_at,consumed_at,
                           delivered_at)
                         VALUES(?1,'parent_session','parent','parent','Continue?',20,'yes',30,?2,?2)",
                        params![request_id, consumed],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let resolution = |request_id: &str| -> Option<i64> {
            store
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT resolution_at FROM ask_requests WHERE request_id=?1",
                        params![request_id],
                        |row| row.get(0),
                    )
                })
                .unwrap()
        };

        assert_eq!(
            store.record_clarification_answer(&RecordClarificationAnswerInput {
                campaign_id: id.into(),
                ask_id: ask_id.into(),
                answer: "narrow".into(),
                now: 20,
            }),
            Ok(MutationOutcome::Applied)
        );
        assert_eq!(resolution(ask_id), Some(20));
        assert_eq!(resolution("owner-loop-answer-resolution-r1"), None);

        let consult = store.get_consult(id).unwrap().unwrap();
        assert_eq!(
            store
                .cancel_spec(id, CampaignPhase::Clarify, consult.phase_epoch, "ended", 40)
                .unwrap(),
            MutationOutcome::Applied
        );
        assert_eq!(resolution("owner-loop-answer-resolution-r1"), Some(31));
        assert_eq!(resolution("owner-loop-answer-resolution-mint-r2"), Some(32));
        assert_eq!(resolution("owner-loop-answer-resolution-r3"), Some(40));
        assert_eq!(resolution("owner-loop-answer-resolution-2-r1"), None);
    }

    #[test]
    fn expired_campaign_lease_requires_generation_incrementing_recovery() {
        let db = TestDb::new("campaign-lease-owner-takeover");
        let store = db.open();
        let id = "campaign-lease-owner-takeover";
        store.seed_spec_campaign(&input(id), 10).unwrap();
        assert_eq!(
            store.acquire_campaign_lease(id, 0, "first-owner", 100, 11),
            Ok(MutationOutcome::Applied)
        );
        assert_eq!(
            store.acquire_campaign_lease(id, 0, "different-owner", 1_000, 101),
            Ok(MutationOutcome::LostGeneration)
        );
        let unchanged = store.get_campaign(id).unwrap().unwrap();
        assert_eq!(unchanged.lease_owner_id.as_deref(), Some("first-owner"));
        assert_eq!(unchanged.lease_generation, 0);
        assert_eq!(
            store.recover_campaign_lease(id, 0, "different-owner", 1_000, 101),
            Ok(Some(1))
        );
    }

    #[test]
    fn consult_round_check_has_no_upper_bound_and_still_refuses_below_negative_one() {
        // Was `campaign_schema_widens_rounds_only_for_campaign_kind`: verdict/spec
        // rows used to fail at round 99 because of the round<=8 leftover. Spec
        // rounds are owner-loop governed now, so every consult kind accepts a
        // high round and only the round>=-1 floor remains.
        let db = TestDb::new("campaign-round-check");
        let store = db.open();
        store
            .seed_spec_campaign(&input("campaign-round"), 10)
            .unwrap();
        store
            .with_conn(|conn| {
                let foreign_keys: i64 =
                    conn.query_row("PRAGMA foreign_keys", [], |row| row.get(0))?;
                assert_eq!(foreign_keys, 1);
                conn.execute(
                    "UPDATE consult SET round=99 WHERE consult_id='campaign-round'",
                    [],
                )?;
                let verdict = input("verdict-round");
                conn.execute(
                    "INSERT INTO consult(consult_id, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
                     VALUES (?1, 'task', '/tmp', '{}', '{}', 'classify', 99, 1, 1, '/tmp', 'fixture-project', 0, NULL)",
                    params![verdict.campaign_id],
                )?;
                let below_floor = conn.execute(
                    "INSERT INTO consult(consult_id, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
                     VALUES ('verdict-round-neg2', 'task', '/tmp', '{}', '{}', 'classify', -2, 1, 1, '/tmp', 'fixture-project', 0, NULL)",
                    [],
                );
                let error = below_floor.unwrap_err().to_string();
                assert!(
                    error.contains("CHECK constraint failed"),
                    "round>=-1 must still refuse round -2, got: {error}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn route_downgrade_metadata_is_idempotent() {
        let db = TestDb::new("campaign-route-disposition");
        let store = db.open();
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO consult
                     (consult_id, caller_kind, caller_directory, prompt_json, resolved_scope_json, classified_plan_json, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
                     VALUES ('campaign-route-not-ready', 'task', '/subject', '{}', '{}', '{\"route\":\"campaign\"}', 'classify', 0, -1, 1, 1, '/subject', 'fixture-project', 0, NULL)",
                    [],
                )?;
                conn.execute(
                    "INSERT INTO llm_attempt
                     (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
                      phase_epoch,payload_digest,session_id,send_id,state,next_action_at,result_ref,created_at,settled_at)
                     VALUES ('campaign-route-not-ready-attempt','campaign-route-not-ready',
                             'verdict','classify',-1,'classifier',1,0,'digest','session',
                             'send','replied',1,'classify_attempt',1,1)",
                    [],
                )?;
                conn.execute(
                    "INSERT INTO classify_attempt(consult_id,plan_json,applied_default,attempt_id,created_at)
                     VALUES ('campaign-route-not-ready','{\"route\":\"campaign\"}',0,
                             'campaign-route-not-ready-attempt',1)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let downgrade = RecordRouteDowngradeInput {
            consult_id: "campaign-route-not-ready".into(),
            expected_phase_epoch: 0,
            reason: "acquire_not_ready".into(),
            now: 2,
        };
        assert_eq!(
            store.record_campaign_route_downgrade(&downgrade),
            Ok(MutationOutcome::Applied)
        );
        assert_eq!(
            store.record_campaign_route_downgrade(&downgrade),
            Ok(MutationOutcome::ExistingIdentical)
        );
        let reason: String = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT reason FROM campaign_route_disposition
                     WHERE consult_id='campaign-route-not-ready' AND route='verdict'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(reason, "acquire_not_ready");
        assert_eq!(
            store
                .campaign_route_disposition_reason("campaign-route-not-ready")
                .unwrap()
                .as_deref(),
            Some("acquire_not_ready")
        );
    }

    #[test]
    fn seconds_scale_timestamp_is_rejected_at_store_boundary() {
        let db = TestDb::new("campaign-seconds-timestamp");
        let store = db.open();
        store
            .seed_spec_campaign(&input("campaign-seconds-timestamp"), 10)
            .unwrap();
        let error = store
            .acquire_campaign_lease(
                "campaign-seconds-timestamp",
                0,
                "owner",
                1_700_000_000 + 90_000,
                1_700_000_000,
            )
            .unwrap_err();
        assert!(error.to_string().contains("epoch milliseconds"));
    }

    #[test]
    fn dead_core_owner_lease_is_taken_over_immediately() {
        let db = TestDb::new("dead-core-lease");
        let store = db.open();
        let id = "dead-core-lease";
        store.seed_spec_campaign(&input(id), 1).unwrap();
        // The lease has not expired at `now` (7 < 10000); only the owner's death
        // lets the takeover through. The probe stands in for the OS check, so
        // the test needs no real process and no wall-clock budget.
        let owner = "prefrontal-core:4242";
        store.with_conn(|conn| {
            conn.execute("UPDATE campaign SET lease_owner_id=?2, lease_expires_at=10000 WHERE campaign_id=?1", params![id, owner])?;
            Ok(())
        }).unwrap();
        assert_eq!(store.get_campaign(id).unwrap().unwrap().lease_generation, 0);
        assert_eq!(
            store.recover_campaign_lease_with_probe(id, 0, "replacement", 20_000, 7, |probed| {
                assert_eq!(probed, Some(owner));
                true
            }),
            Ok(Some(1))
        );
        // A live owner keeps the unexpired lease.
        assert_eq!(
            store.recover_campaign_lease_with_probe(id, 1, "second", 30_000, 8, |_| false),
            Ok(None)
        );
        let campaign = store.get_campaign(id).unwrap().unwrap();
        assert_eq!(campaign.lease_generation, 1);
        assert_eq!(campaign.lease_owner_id.as_deref(), Some("replacement"));
    }

    #[test]
    fn takeover_refuses_owner_changed_after_probe() {
        let db = TestDb::new("owner-race-lease");
        let store = db.open();
        let id = "owner-race-lease";
        store.seed_spec_campaign(&input(id), 1).unwrap();
        let stale_owner = format!(
            "{}-reused",
            prefrontal_core::campaign::lease::core_lease_owner()
        );
        store.with_conn(|conn| {
            conn.execute("UPDATE campaign SET lease_owner_id=?2,lease_expires_at=10000 WHERE campaign_id=?1", params![id, stale_owner])?;
            Ok(())
        }).unwrap();
        let live_owner = prefrontal_core::campaign::lease::core_lease_owner();
        assert_eq!(
            store.recover_campaign_lease_with_probe(id, 0, "replacement", 20000, 7, |owner| {
                let dead =
                    owner.is_some_and(prefrontal_core::campaign::lease::core_lease_owner_is_dead);
                assert!(dead);
                // Acquiring the connection here also proves the probe holds no store lock.
                store
                    .with_conn(|conn| {
                        conn.execute(
                            "UPDATE campaign SET lease_owner_id=?2 WHERE campaign_id=?1",
                            params![id, live_owner],
                        )?;
                        Ok(())
                    })
                    .unwrap();
                dead
            }),
            Ok(None)
        );
        let campaign = store.get_campaign(id).unwrap().unwrap();
        assert_eq!(campaign.lease_generation, 0);
        assert_eq!(
            campaign.lease_owner_id.as_deref(),
            Some(live_owner.as_str())
        );
    }

    #[test]
    fn live_core_owner_lease_is_refused() {
        let db = TestDb::new("live-core-lease");
        let store = db.open();
        let id = "live-core-lease";
        store.seed_spec_campaign(&input(id), 1).unwrap();
        let owner = prefrontal_core::campaign::lease::core_lease_owner();
        store.with_conn(|conn| {
            conn.execute("UPDATE campaign SET lease_owner_id=?2, lease_expires_at=10000 WHERE campaign_id=?1", params![id, owner])?;
            Ok(())
        }).unwrap();
        assert_eq!(store.get_campaign(id).unwrap().unwrap().lease_generation, 0);
        assert_eq!(
            store.recover_campaign_lease(id, 0, "replacement", 20_000, 7),
            Ok(None)
        );
    }

    #[test]
    fn reused_core_pid_lease_is_taken_over_immediately() {
        let db = TestDb::new("reused-core-lease");
        let store = db.open();
        let id = "reused-core-lease";
        store.seed_spec_campaign(&input(id), 1).unwrap();
        let owner = format!(
            "{}-reused",
            prefrontal_core::campaign::lease::core_lease_owner()
        );
        store.with_conn(|conn| {
            conn.execute("UPDATE campaign SET lease_owner_id=?2, lease_expires_at=10000 WHERE campaign_id=?1", params![id, owner])?;
            Ok(())
        }).unwrap();
        assert_eq!(store.get_campaign(id).unwrap().unwrap().lease_generation, 0);
        assert_eq!(
            store.recover_campaign_lease(id, 0, "replacement", 20_000, 7),
            Ok(Some(1))
        );
    }

    #[test]
    fn review_campaign_first_pin_wins() {
        let db = TestDb::new("review-campaign-first-pin-wins");
        let store = db.open();
        let campaign_id = "ct_review_race";
        let role_id = "mason";

        assert!(store
            .get_campaign_role_pin(campaign_id, role_id)
            .unwrap()
            .is_none());
        assert!(store
            .get_campaign_role_pin(campaign_id, role_id)
            .unwrap()
            .is_none());

        let pin = |source: &str, digest: &str, bytes: &str, pinned_at: i64| CampaignRolePinRecord {
            campaign_id: campaign_id.to_string(),
            role_id: role_id.to_string(),
            persona_kind: "role".to_string(),
            source_revision_hash: source.to_string(),
            top_tier: "project".to_string(),
            context_hash: "context".to_string(),
            contract_hash: String::new(),
            rendered_digest: digest.to_string(),
            bytes_utf8: bytes.to_string(),
            pinned_at,
            context_version: None,
            context_json: None,
            source_capture_json: None,
        };
        store
            .persist_campaign_role_pin(&pin("source-a", "digest-a", "ALPHA", 1))
            .unwrap();
        store
            .persist_campaign_role_pin(&pin("source-b", "digest-b", "BETA", 2))
            .unwrap();

        let retained = store
            .get_campaign_role_pin(campaign_id, role_id)
            .unwrap()
            .unwrap();
        assert_eq!(retained.source_revision_hash, "source-a");
        assert_eq!(retained.rendered_digest, "digest-a");
        assert_eq!(retained.bytes_utf8, "ALPHA");
        drop(store);

        let reopened = db.open();
        let resumed = reopened
            .get_campaign_role_pin(campaign_id, role_id)
            .unwrap()
            .unwrap();
        assert_eq!(resumed.source_revision_hash, "source-a");
        assert_eq!(resumed.bytes_utf8, "ALPHA");
    }

    #[test]
    fn panelist_pin_replaces_binding_and_capture_together() {
        let db = TestDb::new("panelist-pin-replacement");
        let store = db.open();
        let old = CampaignRolePinRecord {
            campaign_id: "ct_panelist_pin".into(),
            role_id: "athena.panel_member".into(),
            persona_kind: "role".into(),
            source_revision_hash: "disk-source".into(),
            top_tier: "project".into(),
            context_hash: "old-context".into(),
            contract_hash: "old-contract".into(),
            rendered_digest: "old-render".into(),
            bytes_utf8: "old prompt".into(),
            pinned_at: 1,
            context_version: Some("persona-context/v2".into()),
            context_json: Some("{}".into()),
            source_capture_json: Some(r#"{"layers":[{"tier":"project"}]}"#.into()),
        };
        let new = CampaignRolePinRecord {
            source_revision_hash: "catalog-source".into(),
            top_tier: "catalog".into(),
            context_hash: "new-context".into(),
            contract_hash: "new-contract".into(),
            rendered_digest: "new-render".into(),
            bytes_utf8: "new prompt".into(),
            pinned_at: 2,
            context_version: None,
            context_json: None,
            source_capture_json: Some(r#"{"layers":[{"tier":"catalog"}]}"#.into()),
            ..old.clone()
        };
        assert!(!store.replace_campaign_role_pin(&old, &new).unwrap());
        store.persist_campaign_role_pin(&old).unwrap();
        assert!(store.replace_campaign_role_pin(&old, &new).unwrap());
        assert!(!store.replace_campaign_role_pin(&old, &new).unwrap());
        store.persist_campaign_role_pin(&old).unwrap();
        drop(store);

        let actual = db
            .open()
            .get_campaign_role_pin(&new.campaign_id, &new.role_id)
            .unwrap();
        assert_eq!(actual, Some(new));
    }
}

impl AlfonsoCoreStore {
    /// A session may replay campaign material through its caller identity or a
    /// durable dispatch ancestor. UNION terminates malformed cyclic parent chains.
    pub fn campaign_role_pin_session_related(
        &self,
        campaign_id: &str,
        session_id: &str,
    ) -> CampaignStoreResult<bool> {
        self.with_conn(|conn| {
            conn.query_row(
                "WITH RECURSIVE lineage(background_task_id, parent_session_id) AS (
                    SELECT background_task_id, parent_session_id FROM manager_task WHERE session_id=?2
                    UNION
                    SELECT parent.background_task_id, parent.parent_session_id
                    FROM manager_task parent JOIN lineage child ON parent.session_id=child.parent_session_id
                )
                SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1 AND caller_session=?2)
                    OR EXISTS(SELECT 1 FROM lineage JOIN work_dispatch_intent dispatch
                        ON dispatch.bg_task_id=lineage.background_task_id WHERE dispatch.campaign_id=?1)",
                params![campaign_id, session_id],
                |row| row.get(0),
            )
        }).map_err(err)
    }
}

#[cfg(test)]
use crate::work_graph_fixtures::spec_test::SeedSpecCampaign as _;
