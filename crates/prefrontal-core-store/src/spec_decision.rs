//! Append-only persistence for campaign-round convergence decisions.

#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(test)]
use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::campaign::{
    owner_answer::recovery_answer_keeps_parked, CampaignPhase, SpecRefireParkAsk,
};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::AlfonsoCoreStore;

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static DECISION_READ_COUNTS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

const KIND_ASSESSMENT: &str = "assessment";
const KIND_VERDICT: &str = "verdict";
const KIND_OVERRIDE: &str = "override";
const KIND_OWNER_ANSWER: &str = "owner_answer";
const VERDICT_CONTINUE: &str = "CONTINUE";
const VERDICT_FOLD_AND_MINT: &str = "FOLD_AND_MINT";
const VERDICT_ESCALATE: &str = "ESCALATE";

/// Identifies a durable event at a spec round's owner-loop decision point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpecDecisionKind {
    Assessment,
    Verdict,
    Override,
    OwnerAnswer,
    SuppliedRuling,
}

impl SpecDecisionKind {
    pub const fn token(self) -> &'static str {
        match self {
            Self::Assessment => KIND_ASSESSMENT,
            Self::Verdict => KIND_VERDICT,
            Self::Override => KIND_OVERRIDE,
            Self::OwnerAnswer => KIND_OWNER_ANSWER,
            Self::SuppliedRuling => "supplied_ruling",
        }
    }

    fn parse(value: String) -> rusqlite::Result<Self> {
        match value.as_str() {
            KIND_ASSESSMENT => Ok(Self::Assessment),
            KIND_VERDICT => Ok(Self::Verdict),
            KIND_OVERRIDE => Ok(Self::Override),
            KIND_OWNER_ANSWER => Ok(Self::OwnerAnswer),
            "supplied_ruling" => Ok(Self::SuppliedRuling),
            _ => Err(rusqlite::Error::InvalidColumnType(
                0,
                "kind".to_string(),
                rusqlite::types::Type::Text,
            )),
        }
    }
}

/// The convergence verdict recorded by an assessment, verdict, or override row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SpecDecisionVerdict {
    Continue,
    FoldAndMint,
    Escalate,
}

impl SpecDecisionVerdict {
    pub const fn token(self) -> &'static str {
        match self {
            Self::Continue => VERDICT_CONTINUE,
            Self::FoldAndMint => VERDICT_FOLD_AND_MINT,
            Self::Escalate => VERDICT_ESCALATE,
        }
    }

    fn parse(value: String) -> rusqlite::Result<Self> {
        match value.as_str() {
            VERDICT_CONTINUE => Ok(Self::Continue),
            VERDICT_FOLD_AND_MINT => Ok(Self::FoldAndMint),
            VERDICT_ESCALATE => Ok(Self::Escalate),
            _ => Err(rusqlite::Error::InvalidColumnType(
                0,
                "verdict".to_string(),
                rusqlite::types::Type::Text,
            )),
        }
    }
}

/// Values persisted for one decision event. `seq` is intentionally absent because
/// the store assigns it while holding the transaction that inserts the row, and
/// `edition` is absent because the store derives it from the content (see
/// `spec_decision_edition`) so the dedup key cannot depend on caller discipline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InsertSpecDecisionInput {
    pub campaign_id: String,
    pub round_index: i64,
    pub kind: SpecDecisionKind,
    pub verdict: Option<SpecDecisionVerdict>,
    pub trigger: Option<String>,
    pub trajectory_json: String,
    pub novelty_rate: Option<f64>,
    pub chair_supply_ids_json: String,
    pub section_citations_json: String,
    pub payload_text: String,
    pub actor: String,
    pub created_at_ms: i64,
}

/// A durable, append-only campaign-round decision with its assigned sequence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpecDecisionRecord {
    pub campaign_id: String,
    pub round_index: i64,
    pub seq: i64,
    pub kind: SpecDecisionKind,
    pub edition: String,
    pub verdict: Option<SpecDecisionVerdict>,
    pub trigger: Option<String>,
    pub trajectory_json: String,
    pub novelty_rate: Option<f64>,
    pub chair_supply_ids_json: String,
    pub section_citations_json: String,
    pub payload_text: String,
    pub actor: String,
    pub created_at_ms: i64,
}

const SELECT_SPEC_DECISION: &str = "SELECT campaign_id, round_index, seq, kind, edition, verdict, trigger, trajectory_json, novelty_rate, chair_supply_ids_json, section_citations_json, payload_text, actor, created_at_ms FROM spec_decision";
const MATCHING_DECISION_FILTER: &str = "WHERE campaign_id = ?1 AND kind = ?2 AND round_index = ?3
       AND verdict IS ?4 AND trigger IS ?5 AND trajectory_json = ?6 AND novelty_rate IS ?7
       AND chair_supply_ids_json = ?8 AND section_citations_json = ?9
       AND payload_text = ?10 AND actor = ?11
     ORDER BY seq ASC LIMIT 1";
const LATEST_ROUND_DECISION_FILTER: &str =
    "WHERE campaign_id = ?1 AND kind = ?2 AND round_index = ?3 ORDER BY seq DESC LIMIT 1";
const PRECEDING_ASSESSMENT_TRAJECTORY_SQL: &str = "SELECT trajectory_json FROM spec_decision
     WHERE campaign_id = ?1 AND kind = 'assessment' AND round_index < ?2
     ORDER BY round_index DESC, seq DESC LIMIT 1";

/// The owner's answered ask that leaves a campaign waiting for a refire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecOwnerParkWait {
    pub ask_id: String,
    pub answered_at_ms: i64,
    pub answer: String,
    pub wall_question: Option<String>,
}

/// Select the answered ask for a parked campaign `cp`. Expiry can park the
/// same round, but only the owner's latest answer names a wait. Prefer the
/// ordinary owner-loop ask over the mint ask when both have answers.
pub(crate) const OWNER_PARK_ASK_SQL: &str = "
    SELECT r.request_id FROM ask_requests r
    WHERE cp.phase='fanout' AND cp.holding_reason='escalation_parked'
      AND r.request_id IN (
          'owner-loop-' || cp.campaign_id || '-r' || max(cp.round_cursor - 1, 0),
          'owner-loop-' || cp.campaign_id || '-mint-r' || max(cp.round_cursor - 1, 0))
      AND r.canceled_at IS NULL AND r.answer IS NOT NULL AND r.answered_at IS NOT NULL
      AND (SELECT CASE WHEN json_valid(payload_text) THEN json_extract(payload_text, '$.decision') END
           FROM spec_decision
           WHERE campaign_id=cp.campaign_id AND round_index=max(cp.round_cursor - 1, 0)
             AND kind='owner_answer' AND actor='campaign_owner'
           ORDER BY seq DESC LIMIT 1) IN ('park', 'refire_with_consolidating_rulings')
    ORDER BY r.request_id DESC LIMIT 1";

fn owner_park_wait_sql() -> String {
    format!(
        "SELECT ask.request_id, ask.answered_at, ask.answer
         FROM campaign cp JOIN ask_requests ask ON ask.request_id=({OWNER_PARK_ASK_SQL})
         WHERE cp.campaign_id=?1"
    )
}

pub(crate) fn spec_owner_park_wait_conn(
    conn: &Connection,
    campaign_id: &str,
) -> rusqlite::Result<Option<SpecOwnerParkWait>> {
    let escalation_wait = conn
        .prepare_cached(&owner_park_wait_sql())?
        .query_row([campaign_id], |row| {
            Ok(SpecOwnerParkWait {
                ask_id: row.get(0)?,
                answered_at_ms: row.get(1)?,
                answer: row.get(2)?,
                wall_question: None,
            })
        })
        .optional()?;
    if escalation_wait.is_some() {
        return Ok(escalation_wait);
    }

    let mut statement = conn.prepare_cached(
        "SELECT cp.phase, r.* FROM campaign cp
         JOIN ask_requests r ON r.asker_session_id=cp.campaign_id
         WHERE cp.campaign_id=?1 AND r.answered_at IS NOT NULL AND r.answer IS NOT NULL
           AND r.canceled_at IS NULL AND r.auto_proceeded_at IS NULL
         ORDER BY r.asked_at DESC, r.request_id DESC",
    )?;
    let mut rows = statement.query([campaign_id])?;
    while let Some(row) = rows.next()? {
        let Some(phase) = CampaignPhase::parse(&row.get::<_, String>(0)?) else {
            return Ok(None);
        };
        let request_id: String = row.get("request_id")?;
        let Some(kind) = SpecRefireParkAsk::ALL
            .into_iter()
            .find(|kind| kind.parks(phase, &request_id, campaign_id))
        else {
            continue;
        };
        let ask = crate::ask::row_to_ask(row)?;
        if let (Some(answer), Some(answered_at_ms)) = (ask.answer.as_deref(), ask.answered_at) {
            if recovery_answer_keeps_parked(kind, &ask, answer) {
                return Ok(Some(SpecOwnerParkWait {
                    ask_id: request_id,
                    answered_at_ms,
                    answer: answer.to_owned(),
                    wall_question: Some(ask.question),
                }));
            }
        }
    }
    Ok(None)
}

fn row_to_spec_decision(row: &Row<'_>) -> rusqlite::Result<SpecDecisionRecord> {
    #[cfg(any(test, feature = "test-support"))]
    DECISION_READ_COUNTS.with(|counts| {
        let (lists, rows) = counts.get();
        counts.set((lists, rows + 1));
    });
    let verdict: Option<String> = row.get("verdict")?;
    Ok(SpecDecisionRecord {
        campaign_id: row.get("campaign_id")?,
        round_index: row.get("round_index")?,
        seq: row.get("seq")?,
        kind: SpecDecisionKind::parse(row.get("kind")?)?,
        edition: row.get("edition")?,
        verdict: verdict.map(SpecDecisionVerdict::parse).transpose()?,
        trigger: row.get("trigger")?,
        trajectory_json: row.get("trajectory_json")?,
        novelty_rate: row.get("novelty_rate")?,
        chair_supply_ids_json: row.get("chair_supply_ids_json")?,
        section_citations_json: row.get("section_citations_json")?,
        payload_text: row.get("payload_text")?,
        actor: row.get("actor")?,
        created_at_ms: row.get("created_at_ms")?,
    })
}

/// Replay-safety edition of a decision row: BLAKE3 hex16 over the canonicalized
/// decision content. Canonicalization encodes payload_text, kind, verdict, trigger,
/// and durable section citations as a JSON tuple, so field boundaries are unambiguous.
/// An absent optional field (null) hashes differently from a present empty string. The
/// store computes the edition on insert; UNIQUE(campaign_id, round_index, kind,
/// edition) then makes a retried write of the same decision converge on the
/// original row instead of appending a duplicate under a fresh seq. `created_at_ms`
/// is deliberately NOT part of the hash: a retry happens at a different clock
/// reading and must still deduplicate.
pub fn spec_decision_edition(
    payload_text: &str,
    kind: SpecDecisionKind,
    verdict: Option<SpecDecisionVerdict>,
    trigger: Option<&str>,
    section_citations_json: &str,
) -> String {
    let canonical = serde_json::to_string(&(
        payload_text,
        kind.token(),
        verdict.map(SpecDecisionVerdict::token),
        trigger,
        section_citations_json,
    ))
    .expect("a tuple of strings and string tokens always serializes");
    blake3::hash(canonical.as_bytes()).to_hex()[..16].to_string()
}

/// Source recorded on an answer-time ruling taken from a park answer's inline
/// chair rulings ("Rulings follow", "RULING 1: ...").
pub const OWNER_LOOP_ANSWER_RULING_SOURCE: &str = "owner_loop_answer";

/// Source recorded on an answer-time ruling taken from the text an owner wrote
/// after the option label of an answer that continues the campaign. The next
/// round's merge must fold it and report what it did with it.
pub const OWNER_LOOP_GUIDANCE_RULING_SOURCE: &str = "owner_loop_guidance";

/// Trigger prefix of the owner answer a mint-only refire records on itself when
/// it is fired. The explicit mint-only fire is the owner's decision to mint the
/// assembled fold, so it is recorded as that campaign's own fold-and-mint answer.
pub const SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX: &str = "mint_only_fire:";

/// Trigger prefixes of owner answers copied from a refire's source campaign.
/// A copy is provenance only: it was decided about another campaign's fold, so it
/// never authorises anything on the campaign that holds it.
const COPIED_OWNER_ANSWER_TRIGGER_PREFIXES: [&str; 2] = ["refire_from:", "mint_only_refire_from:"];

/// The verdict of the newest owner answer recorded on the campaign itself,
/// ignoring rows copied from a refire source. Newest means most recently
/// recorded, then round, then sequence, the same order `latest_spec_decision`
/// uses. `None` when the campaign has no answer of its own.
pub(crate) fn newest_own_owner_answer_verdict(
    conn: &Connection,
    campaign_id: &str,
) -> rusqlite::Result<Option<Option<SpecDecisionVerdict>>> {
    conn.query_row(
        "SELECT verdict FROM spec_decision
         WHERE campaign_id=?1 AND kind='owner_answer'
           AND substr(COALESCE(trigger,''),1,length(?2)) <> ?2
           AND substr(COALESCE(trigger,''),1,length(?3)) <> ?3
         ORDER BY created_at_ms DESC, round_index DESC, seq DESC
         LIMIT 1",
        params![
            campaign_id,
            COPIED_OWNER_ANSWER_TRIGGER_PREFIXES[0],
            COPIED_OWNER_ANSWER_TRIGGER_PREFIXES[1]
        ],
        |row| {
            row.get::<_, Option<String>>(0)?
                .map(SpecDecisionVerdict::parse)
                .transpose()
        },
    )
    .optional()
}

/// An accepted mint remains pending until the graph transaction advances the
/// campaign to dispatch. A recovery ask at MINT means the mint was refused, not
/// that it is still running.
pub(crate) fn spec_owner_mint_pending_conn(
    conn: &Connection,
    campaign_id: &str,
) -> rusqlite::Result<bool> {
    let Some(campaign) = crate::campaign::get_campaign_conn(conn, campaign_id)? else {
        return Ok(false);
    };
    spec_owner_mint_pending_for_state_conn(
        conn,
        campaign_id,
        campaign.phase,
        campaign.round_cursor,
        campaign.is_escalation_parked(),
    )
}

fn spec_owner_mint_pending_for_state_conn(
    conn: &Connection,
    campaign_id: &str,
    phase: prefrontal_core::campaign::CampaignPhase,
    round_cursor: i64,
    escalation_parked: bool,
) -> rusqlite::Result<bool> {
    use prefrontal_core::campaign::CampaignPhase;
    let eligible_phase = match phase {
        CampaignPhase::Fanout => escalation_parked,
        CampaignPhase::Synthesize | CampaignPhase::MintPending | CampaignPhase::Mint => {
            !crate::campaign::spec_campaign_has_refire_park_ask_conn(conn, campaign_id, phase)?
        }
        _ => false,
    };
    if !eligible_phase
        || newest_own_owner_answer_verdict(conn, campaign_id)?
            != Some(Some(SpecDecisionVerdict::FoldAndMint))
    {
        return Ok(false);
    }
    if phase == CampaignPhase::Fanout {
        let round = round_cursor.saturating_sub(1).max(0);
        // Starting a mint-only refire records its mint answer before the round runs.
        // Only an answer recorded after the escalation can accept the owner ask.
        return conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM spec_decision WHERE campaign_id=?1 AND round_index=?2
             AND kind='owner_answer' AND verdict=?3 AND actor='campaign_owner'
             AND seq > COALESCE((SELECT MAX(seq) FROM spec_decision WHERE campaign_id=?1
                                 AND round_index=?2 AND kind IN ('verdict','assessment')), -1))",
            params![campaign_id, round, SpecDecisionVerdict::FoldAndMint.token()],
            |row| row.get(0),
        );
    }
    Ok(true)
}

pub(crate) fn insert_spec_decision_conn(
    conn: &Connection,
    input: &InsertSpecDecisionInput,
) -> rusqlite::Result<SpecDecisionRecord> {
    let edition = spec_decision_edition(
        &input.payload_text,
        input.kind,
        input.verdict,
        input.trigger.as_deref(),
        &input.section_citations_json,
    );
    let seq = conn.query_row(
        "SELECT COALESCE(MAX(seq) + 1, 0)
         FROM spec_decision
         WHERE campaign_id = ?1 AND round_index = ?2",
        params![input.campaign_id, input.round_index],
        |row| row.get(0),
    )?;
    let inserted = conn.execute(
        "INSERT INTO spec_decision
         (campaign_id, round_index, seq, kind, edition, verdict, trigger, trajectory_json,
           novelty_rate, chair_supply_ids_json, section_citations_json, payload_text, actor, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
         ON CONFLICT (campaign_id, round_index, kind, edition) DO NOTHING",
        params![
            input.campaign_id,
            input.round_index,
            seq,
            input.kind.token(),
            edition,
            input.verdict.map(SpecDecisionVerdict::token),
            input.trigger,
            input.trajectory_json,
            input.novelty_rate,
            input.chair_supply_ids_json,
            input.section_citations_json,
            input.payload_text,
            input.actor,
            input.created_at_ms,
        ],
    )?;
    if inserted == 0 {
        return conn.query_row(
            &format!(
                "{SELECT_SPEC_DECISION}
                 WHERE campaign_id = ?1 AND round_index = ?2 AND kind = ?3 AND edition = ?4"
            ),
            params![
                input.campaign_id,
                input.round_index,
                input.kind.token(),
                edition
            ],
            row_to_spec_decision,
        );
    }
    Ok(SpecDecisionRecord {
        campaign_id: input.campaign_id.clone(),
        round_index: input.round_index,
        seq,
        kind: input.kind,
        edition,
        verdict: input.verdict,
        trigger: input.trigger.clone(),
        trajectory_json: input.trajectory_json.clone(),
        novelty_rate: input.novelty_rate,
        chair_supply_ids_json: input.chair_supply_ids_json.clone(),
        section_citations_json: input.section_citations_json.clone(),
        payload_text: input.payload_text.clone(),
        actor: input.actor.clone(),
        created_at_ms: input.created_at_ms,
    })
}

impl AlfonsoCoreStore {
    /// The answer holding a campaign at an escalation or recovery wall. Both
    /// campaign views and stall discovery use it. An expired ask without an
    /// answer does not count as an owner choosing to park.
    pub fn spec_owner_park_wait(
        &self,
        campaign_id: &str,
    ) -> Result<Option<SpecOwnerParkWait>, String> {
        self.with_read(|conn| spec_owner_park_wait_conn(conn, campaign_id))
            .map_err(|error| error.to_string())
    }

    /// Read the durable owner decision together with the unfinished mint phase.
    pub fn spec_owner_mint_pending(&self, campaign_id: &str) -> Result<bool, String> {
        self.with_read(|conn| spec_owner_mint_pending_conn(conn, campaign_id))
            .map_err(|error| error.to_string())
    }

    pub fn spec_owner_mint_pending_for_status(
        &self,
        campaign_id: &str,
        campaign: &crate::spec_status::SpecStatusCampaign,
    ) -> Result<bool, String> {
        self.with_read(|conn| {
            spec_owner_mint_pending_for_state_conn(
                conn,
                campaign_id,
                campaign.phase,
                campaign.round_cursor,
                campaign.is_escalation_parked(),
            )
        })
        .map_err(|error| error.to_string())
    }

    /// The durable recovery ask that stopped synthesis or mint, including an
    /// answered ask whose repair still requires a refire.
    pub fn spec_mint_recovery_ask(
        &self,
        campaign_id: &str,
        phase: prefrontal_core::campaign::CampaignPhase,
    ) -> Result<Option<prefrontal_core::ask::AskRequest>, String> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare("SELECT request_id FROM ask_requests WHERE asker_session_id=?1 AND canceled_at IS NULL ORDER BY asked_at DESC,request_id")?;
            for request_id in stmt.query_map(params![campaign_id], |row| row.get::<_, String>(0))? {
                let request_id = request_id?;
                if prefrontal_core::campaign::SpecRefireParkAsk::ALL.iter()
                    .any(|park| park.parks(phase, &request_id, campaign_id)) {
                    return crate::ask::get_ask_conn(conn, &request_id);
                }
            }
            Ok(None)
        }).map_err(|error| error.to_string())
    }

    /// Append one decision and assign its sequence while the insertion transaction
    /// is open. The sequence must not be computed before the transaction because
    /// another caller could otherwise claim the same slot for this campaign round.
    ///
    /// Insert-or-noop on the edition key: when an identical decision (same
    /// canonicalized content) already exists for this campaign round and kind, the
    /// UNIQUE(campaign_id, round_index, kind, edition) conflict makes the insert a
    /// noop and the ORIGINAL row is returned, so a retrying driver converges on one
    /// row instead of appending duplicates.
    pub fn insert_spec_decision(
        &self,
        input: &InsertSpecDecisionInput,
    ) -> Result<SpecDecisionRecord, String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let record = insert_spec_decision_conn(&tx, input)?;
            tx.commit()?;
            Ok(record)
        })
        .map_err(|error| error.to_string())
    }

    /// Persist the answer, its resolution stamp, the owner decision, and consumption
    /// in one transaction. The answer assignment repairs legacy split rows while the
    /// equality guard prevents a journaled answer from replacing a different winner.
    #[cfg(test)]
    pub fn consume_spec_owner_answer(
        &self,
        input: &InsertSpecDecisionInput,
        ask_id: &str,
        answer: &str,
        answered_by: Option<&str>,
        settled_at_ms: i64,
    ) -> Result<SpecDecisionRecord, String> {
        self.consume_spec_owner_answer_with_ruling(
            input,
            ask_id,
            answer,
            answered_by,
            settled_at_ms,
            None,
            OWNER_LOOP_ANSWER_RULING_SOURCE,
        )
    }

    /// Consume an owner-loop answer and, in the same transaction, preserve any
    /// chair ruling it contains. Recording the ruling here makes a later refire
    /// a reader of durable answer-time state instead of the place where owner
    /// content is first materialized. `ruling_source` names where the ruling
    /// text came from (see `OWNER_LOOP_ANSWER_RULING_SOURCE` and
    /// `OWNER_LOOP_GUIDANCE_RULING_SOURCE`) and is stored in the trigger.
    #[allow(clippy::too_many_arguments)]
    pub fn consume_spec_owner_answer_with_ruling(
        &self,
        input: &InsertSpecDecisionInput,
        ask_id: &str,
        answer: &str,
        answered_by: Option<&str>,
        settled_at_ms: i64,
        ruling: Option<&str>,
        ruling_source: &str,
    ) -> Result<SpecDecisionRecord, String> {
        if input.kind != SpecDecisionKind::OwnerAnswer {
            return Err("owner-answer consumption requires an owner_answer decision".to_string());
        }
        if answer.trim().is_empty() {
            return Err("owner-answer consumption requires a non-empty answer".to_string());
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            // The engine is this answer's only reader, so taking it here is also
            // its delivery. Without delivered_at the row stayed a delivery
            // candidate forever. Resolution stays unset: a parked campaign keeps
            // re-reading this ask, and resolving it would start its retention clock.
            if let Some(ask) = crate::ask::get_ask_conn(&tx, ask_id)? {
                // Ask intake refuses new answers once the source campaign has a
                // spec-refire successor. Only an accepted park decision may drain:
                // continue and fold would release the source's phase while its
                // successor is preparing to supersede it.
                let parks_source = input.kind == SpecDecisionKind::OwnerAnswer
                    && input.verdict == Some(SpecDecisionVerdict::Escalate)
                    && serde_json::from_str::<serde_json::Value>(&input.payload_text)
                        .is_ok_and(|payload| payload["decision"] == "park");
                if ask.answer.as_deref() != Some(answer) || !parks_source {
                    crate::ask::ensure_no_spec_refire_for_ask_conn(&tx, &ask)?;
                }
            }
            let settled = tx.execute(
                "UPDATE ask_requests
                 SET answer=COALESCE(answer,?1), answered_at=COALESCE(answered_at,?2),
                     answered_by=COALESCE(answered_by,?3), consumed_at=COALESCE(consumed_at,?2),
                     delivered_at=COALESCE(delivered_at,?2)
                 WHERE request_id=?4 AND canceled_at IS NULL AND auto_proceeded_at IS NULL
                   AND (answer IS NULL OR answer=?1)",
                params![answer, settled_at_ms, answered_by, ask_id],
            )?;
            if settled != 1 {
                return Err(rusqlite::Error::InvalidParameterName(
                    "owner-answer ask is missing, terminal, or carries a conflicting answer"
                        .to_string(),
                ));
            }
            let record = insert_spec_decision_conn(&tx, input)?;
            if let Some(ruling) = ruling.map(str::trim).filter(|ruling| !ruling.is_empty()) {
                let projection = InsertSpecDecisionInput {
                    campaign_id: input.campaign_id.clone(),
                    round_index: input.round_index,
                    kind: SpecDecisionKind::SuppliedRuling,
                    verdict: None,
                    trigger: Some(
                        json!({
                            "provenance": "answer_time",
                            "source": ruling_source,
                            "ask_id": ask_id,
                        })
                        .to_string(),
                    ),
                    trajectory_json: input.trajectory_json.clone(),
                    novelty_rate: input.novelty_rate,
                    chair_supply_ids_json: input.chair_supply_ids_json.clone(),
                    section_citations_json: input.section_citations_json.clone(),
                    payload_text: ruling.to_string(),
                    actor: input.actor.clone(),
                    created_at_ms: settled_at_ms,
                };
                insert_spec_decision_conn(&tx, &projection)?;
            }
            let stamps: (Option<i64>, Option<i64>) = tx.query_row(
                "SELECT answered_at, consumed_at FROM ask_requests WHERE request_id=?1",
                params![ask_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            if stamps.0.is_none() || stamps.1.is_none() {
                return Err(rusqlite::Error::InvalidParameterName(
                    "owner-answer ask resolution stamps did not persist".to_string(),
                ));
            }
            tx.commit_input()?;
            Ok(record)
        })
        .map_err(|error| error.to_string())
    }

    /// Reject an unusable owner answer without consuming it as a boundary decision.
    /// Reopening the ask and appending the rejection row share one transaction, so a
    /// crash cannot leave the malformed answer looking accepted or lose why it was refused.
    /// The original question stays immutable while the rejection ledger carries the reason.
    pub fn reask_spec_owner_answer(
        &self,
        input: &InsertSpecDecisionInput,
        ask_id: &str,
        malformed_answer: &str,
        reasked_at_ms: i64,
        wait_until_ms: i64,
    ) -> Result<SpecDecisionRecord, String> {
        if input.kind != SpecDecisionKind::Override
            || input.trigger.as_deref() != Some("owner_answer_reask")
        {
            return Err("owner-answer reask requires an owner_answer_reask override".to_string());
        }
        if malformed_answer.trim().is_empty() {
            return Err("owner-answer reask requires the malformed answer".to_string());
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let reopened = tx.execute(
                "UPDATE ask_requests
                 SET answer=NULL, answer_artifact_ids_json=NULL, answered_at=NULL, answered_by=NULL, answer_channel=NULL,
                     resolution_at=NULL, resolution=NULL, asked_at=?1,
                     silence_policy_json=json_set(
                       COALESCE(silence_policy_json,'{}'),'$.waitUntil',?2
                     ),
                     renudge_attempts=0, last_renudged_at=NULL
                 WHERE request_id=?3 AND answer=?4 AND consumed_at IS NULL
                   AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
                params![reasked_at_ms, wait_until_ms, ask_id, malformed_answer],
            )?;
            if reopened != 1 {
                return Err(rusqlite::Error::InvalidParameterName(
                    "owner-answer reask lost the current malformed answer".to_string(),
                ));
            }
            let record = insert_spec_decision_conn(&tx, input)?;
            tx.commit_input()?;
            Ok(record)
        })
        .map_err(|error| error.to_string())
    }

    /// List the decision ledger in its stable logical order, independent of clock
    /// resolution or the order in which rows happen to be stored on disk.
    pub fn list_spec_decisions(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<SpecDecisionRecord>, String> {
        #[cfg(any(test, feature = "test-support"))]
        DECISION_READ_COUNTS.with(|counts| {
            let (lists, rows) = counts.get();
            counts.set((lists + 1, rows));
        });
        self.with_read(|conn| {
            let mut statement = conn.prepare(&format!(
                "{SELECT_SPEC_DECISION}
                 WHERE campaign_id = ?1
                 ORDER BY round_index ASC, seq ASC"
            ))?;
            let decisions = statement
                .query_map(params![campaign_id], row_to_spec_decision)?
                .collect();
            decisions
        })
        .map_err(|error| error.to_string())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn spec_decision_read_counts_for_tests(&self) -> (usize, usize) {
        DECISION_READ_COUNTS.with(std::cell::Cell::get)
    }

    /// Old decisions can have a different edition for the same exact content.
    /// Compare only within the round and kind, keeping the earliest exact match.
    pub fn matching_spec_decision(
        &self,
        input: &InsertSpecDecisionInput,
    ) -> Result<Option<SpecDecisionRecord>, String> {
        // SQLite binds NaN as NULL, but it does not exactly match a missing rate.
        if input.novelty_rate.is_some_and(f64::is_nan) {
            return Ok(None);
        }
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "{SELECT_SPEC_DECISION} {MATCHING_DECISION_FILTER}"
            ))?
            .query_row(
                params![
                    input.campaign_id,
                    input.kind.token(),
                    input.round_index,
                    input.verdict.map(SpecDecisionVerdict::token),
                    input.trigger,
                    input.trajectory_json,
                    input.novelty_rate,
                    input.chair_supply_ids_json,
                    input.section_citations_json,
                    input.payload_text,
                    input.actor
                ],
                row_to_spec_decision,
            )
            .optional()
        })
        .map_err(|error| error.to_string())
    }

    pub fn latest_spec_round_decision(
        &self,
        campaign_id: &str,
        round_index: i64,
        kind: SpecDecisionKind,
    ) -> Result<Option<SpecDecisionRecord>, String> {
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "{SELECT_SPEC_DECISION} {LATEST_ROUND_DECISION_FILTER}"
            ))?
            .query_row(
                params![campaign_id, kind.token(), round_index],
                row_to_spec_decision,
            )
            .optional()
        })
        .map_err(|error| error.to_string())
    }

    pub fn preceding_spec_assessment_trajectory(
        &self,
        campaign_id: &str,
        current_round: i64,
    ) -> Result<Option<String>, String> {
        self.with_read(|conn| {
            conn.prepare_cached(PRECEDING_ASSESSMENT_TRAJECTORY_SQL)?
                .query_row(params![campaign_id, current_round], |row| row.get(0))
                .optional()
        })
        .map_err(|error| error.to_string())
    }

    /// Return the newest row of one kind, or `None` when that kind has not been
    /// recorded for the campaign. The lookup does not synthesize an absent value.
    ///
    /// Newest means most recently recorded. Round order alone is not enough: a
    /// refire copies its source's owner decision into its own ledger under the
    /// source's round index, which can be higher than any round the refire itself
    /// has run, so a later answer the owner gives the refire would otherwise rank
    /// below the copied one. Rows recorded in the same millisecond fall back to
    /// round and sequence order.
    pub fn latest_spec_decision(
        &self,
        campaign_id: &str,
        kind: SpecDecisionKind,
    ) -> Result<Option<SpecDecisionRecord>, String> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!(
                    "{SELECT_SPEC_DECISION}
                     WHERE campaign_id = ?1 AND kind = ?2
                     ORDER BY created_at_ms DESC, round_index DESC, seq DESC
                     LIMIT 1"
                ),
                params![campaign_id, kind.token()],
                row_to_spec_decision,
            )
            .optional()
        })
        .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::{Arc, Barrier};

    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests};

    static NEXT_DB: AtomicUsize = AtomicUsize::new(1);
    const NOW_MS: i64 = 1_700_000_000_000;

    struct TestDb {
        path: PathBuf,
        module_id: String,
    }

    impl TestDb {
        fn new(label: &str) -> Self {
            let serial = NEXT_DB.fetch_add(1, Ordering::Relaxed);
            // nanos: cross-run uniqueness under pid reuse
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .subsec_nanos();
            let path = crate::scratch_root().join(format!(
                "alfonso-spec-decision-{label}-{}-{nanos}-{serial}.sqlite",
                std::process::id()
            ));
            Self {
                path,
                module_id: format!(
                    "prefrontal-core-spec-decision-{label}-{}-{serial}",
                    std::process::id()
                ),
            }
        }

        fn open(&self) -> AlfonsoCoreStore {
            open_migrated_for_tests(&dev_descriptor(
                &self.module_id,
                self.path.to_string_lossy(),
            ))
            .unwrap()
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

    fn campaign_input(
        campaign_id: &str,
    ) -> crate::work_graph_fixtures::spec_test::SpecCampaignFixture {
        crate::work_graph_fixtures::spec_test::SpecCampaignFixture {
            campaign_id: campaign_id.to_string(),
            caller_kind: "task".to_string(),
            caller_session: Some("parent".to_string()),
            caller_directory: "/tmp/project".to_string(),
            prompt_json: "{}".to_string(),
            resolved_scope_json: "{}".to_string(),
            roster_json: "[]".to_string(),
            selection_mode: "roster".to_string(),
            effective_config_json: None,
            available_models_json: "[]".to_string(),
            exclude_route_keys_json: "[]".to_string(),
            subscription_keys_json: "[]".to_string(),
            caller_provider_id: "provider".to_string(),
            panel_context: None,
            caller_harness: None,
            caller_identity: Some(crate::ProjectIdentitySnapshot {
                origin_dir: "/tmp/project".to_string(),
                project_id: "fixture-project".into(),
                provisional: false,
                provisional_since: None,
            }),
        }
    }

    fn decision(
        campaign_id: &str,
        round_index: i64,
        kind: SpecDecisionKind,
        created_at_ms: i64,
    ) -> InsertSpecDecisionInput {
        InsertSpecDecisionInput {
            campaign_id: campaign_id.to_string(),
            round_index,
            kind,
            verdict: None,
            trigger: None,
            trajectory_json: "[3,2]".to_string(),
            novelty_rate: None,
            chair_supply_ids_json: "[]".to_string(),
            section_citations_json: "[]".to_string(),
            payload_text: format!("{} at round {round_index}", kind.token()),
            actor: "aggregator".to_string(),
            created_at_ms,
        }
    }

    fn seeded_store(label: &str, campaign_id: &str) -> (TestDb, AlfonsoCoreStore) {
        let db = TestDb::new(label);
        let store = db.open();
        store
            .seed_spec_campaign(&campaign_input(campaign_id), NOW_MS)
            .unwrap();
        (db, store)
    }

    #[test]
    fn owner_mint_pending_requires_an_answer_after_the_round_escalation() {
        for with_verdict in [true, false] {
            for answer in [
                SpecDecisionVerdict::FoldAndMint,
                SpecDecisionVerdict::Escalate,
            ] {
                let id = "ct_mint_only_owner_ask";
                let (_db, store) = seeded_store("mint-only-owner-ask", id);
                store.with_conn(|conn| {
                    conn.execute("UPDATE campaign SET phase='fanout',round_cursor=1,holding_reason='escalation_parked' WHERE campaign_id=?1", [id])?;
                    conn.execute("UPDATE consult SET phase='fanout',round=1,consult_kind='spec' WHERE consult_id=?1", [id])?;
                    Ok(())
                }).unwrap();
                assert!(store
                    .get_campaign(id)
                    .unwrap()
                    .unwrap()
                    .is_escalation_parked());
                let fire = store
                    .insert_spec_decision(&InsertSpecDecisionInput {
                        verdict: Some(SpecDecisionVerdict::FoldAndMint),
                        trigger: Some(format!("{SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX}ct_source")),
                        actor: "campaign_owner".into(),
                        payload_text: json!({"decision": "fold_and_mint"}).to_string(),
                        ..decision(id, 0, SpecDecisionKind::OwnerAnswer, NOW_MS)
                    })
                    .unwrap();
                assert_eq!(fire.seq, 0);
                for kind in [SpecDecisionKind::Assessment, SpecDecisionKind::Verdict] {
                    if kind == SpecDecisionKind::Verdict && !with_verdict {
                        continue;
                    }
                    store.insert_spec_decision(&InsertSpecDecisionInput {
                        verdict: Some(SpecDecisionVerdict::Escalate),
                        actor: if kind == SpecDecisionKind::Verdict { "module" } else { "aggregator" }.into(),
                        payload_text: if kind == SpecDecisionKind::Verdict {
                            "ESCALATE".into()
                        } else {
                            json!({"trajectory": [], "novelty_rate": 0.0, "verdict": "ESCALATE",
                                "continue_rounds": 1, "read": "The candidate is ready for owner inspection before mint."}).to_string()
                        },
                        ..decision(id, 0, kind, NOW_MS + 287_000)
                    }).unwrap();
                }
                assert_eq!(
                    store
                        .with_read(|conn| newest_own_owner_answer_verdict(conn, id))
                        .unwrap(),
                    Some(Some(SpecDecisionVerdict::FoldAndMint)),
                    "the mint-only fire remains the campaign's own answer"
                );
                assert!(
                    !store.spec_owner_mint_pending(id).unwrap(),
                    "with_verdict={with_verdict}"
                );
                store
                    .insert_spec_decision(&InsertSpecDecisionInput {
                        verdict: Some(answer),
                        actor: "campaign_owner".into(),
                        payload_text:
                            json!({"decision": if answer == SpecDecisionVerdict::FoldAndMint {
                        "fold_and_mint"
                    } else { "park" }})
                            .to_string(),
                        ..decision(id, 0, SpecDecisionKind::OwnerAnswer, NOW_MS + 347_000)
                    })
                    .unwrap();
                assert_eq!(
                    store.spec_owner_mint_pending(id).unwrap(),
                    answer == SpecDecisionVerdict::FoldAndMint,
                    "with_verdict={with_verdict}, answer={answer:?}"
                );
            }
        }
    }

    #[test]
    fn owner_mint_pending_preserves_missing_escalation_decision_fallback() {
        let id = "ct_owner_mint_without_escalation_rows";
        let (_db, store) = seeded_store("owner-mint-without-escalation-rows", id);
        store.with_conn(|conn| {
            conn.execute("UPDATE campaign SET phase='fanout',round_cursor=1,holding_reason='escalation_parked' WHERE campaign_id=?1", [id])?;
            conn.execute("UPDATE consult SET phase='fanout',round=1,consult_kind='spec' WHERE consult_id=?1", [id])?;
            Ok(())
        }).unwrap();
        assert!(store
            .get_campaign(id)
            .unwrap()
            .unwrap()
            .is_escalation_parked());
        store
            .insert_spec_decision(&InsertSpecDecisionInput {
                verdict: Some(SpecDecisionVerdict::FoldAndMint),
                actor: "campaign_owner".into(),
                payload_text: json!({"decision": "fold_and_mint"}).to_string(),
                ..decision(id, 0, SpecDecisionKind::OwnerAnswer, NOW_MS)
            })
            .unwrap();
        // When escalation rows are missing, keep an accepted mint pending so
        // campaign recovery cannot resume review before minting finishes.
        assert!(store.spec_owner_mint_pending(id).unwrap());
    }

    #[test]
    fn spec_decision_point_reads_seek_the_round_kind_index() {
        use rusqlite::types::Value;
        let id = "ct_point_decision_plan";
        let (_db, store) = seeded_store("point-decision-plan", id);
        let round_and_kind = vec![
            Value::Text(id.into()),
            Value::Text("assessment".into()),
            Value::Integer(7),
        ];
        let mut exact = round_and_kind.clone();
        exact.extend([
            Value::Null,
            Value::Null,
            Value::Text("[]".into()),
            Value::Null,
            Value::Text("[]".into()),
            Value::Text("[]".into()),
            Value::Text("payload".into()),
            Value::Text("module".into()),
        ]);
        store.with_read(|conn| {
            for (sql, arguments) in [
                (format!("{SELECT_SPEC_DECISION} {MATCHING_DECISION_FILTER}"), exact),
                (format!("{SELECT_SPEC_DECISION} {LATEST_ROUND_DECISION_FILTER}"), round_and_kind),
                (PRECEDING_ASSESSMENT_TRAJECTORY_SQL.to_owned(), vec![Value::Text(id.into()), Value::Integer(7)]),
            ] {
                let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(arguments), |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(plan.len(), 1, "{plan:?}");
                assert!(plan[0].starts_with("SEARCH spec_decision USING INDEX idx_spec_decision_campaign_kind_latest"), "{plan:?}");
                assert!(plan[0].contains("campaign_id=? AND kind=? AND round_index"), "{plan:?}");
            }
            Ok(())
        }).unwrap();
    }

    #[test]
    fn spec_decision_point_reads_match_exact_content_and_choose_sequence_within_round() {
        let id = "ct_point_decision_rows";
        let (_db, store) = seeded_store("point-decision-rows", id);
        for round in 0..12 {
            store
                .insert_spec_decision(&decision(id, round, SpecDecisionKind::Verdict, NOW_MS))
                .unwrap();
        }
        let input = decision(id, 4, SpecDecisionKind::Assessment, NOW_MS);
        let first = store.insert_spec_decision(&input).unwrap();
        let newest = store
            .insert_spec_decision(&InsertSpecDecisionInput {
                payload_text: "new assessment edition".into(),
                trajectory_json: "[4,2]".into(),
                created_at_ms: NOW_MS - 1,
                ..input.clone()
            })
            .unwrap();
        store
            .insert_spec_decision(&decision(id, 5, SpecDecisionKind::Assessment, NOW_MS))
            .unwrap();
        let (lists, rows) = store.spec_decision_read_counts_for_tests();
        assert_eq!(
            store
                .latest_spec_round_decision(id, 4, SpecDecisionKind::Assessment)
                .unwrap(),
            Some(newest)
        );
        assert_eq!(
            store
                .latest_spec_round_decision(id, 3, SpecDecisionKind::Assessment)
                .unwrap(),
            None
        );
        assert_eq!(
            store
                .matching_spec_decision(&InsertSpecDecisionInput {
                    created_at_ms: NOW_MS + 1,
                    ..input.clone()
                })
                .unwrap(),
            Some(first)
        );
        // The edition hash ignores the trajectory; an exact replay still compares it.
        let different = InsertSpecDecisionInput {
            trajectory_json: "[7]".into(),
            ..input
        };
        assert_eq!(store.matching_spec_decision(&different).unwrap(), None);
        assert_eq!(
            store
                .preceding_spec_assessment_trajectory(id, 5)
                .unwrap()
                .as_deref(),
            Some("[4,2]")
        );
        assert_eq!(
            store.spec_decision_read_counts_for_tests(),
            (lists, rows + 2)
        );
    }

    #[test]
    fn owner_park_wait_lookups_seek_campaign_and_round_keys() {
        let id = "ct_owner_park_query_plan";
        let (_db, store) = seeded_store("owner-park-query-plan", id);
        store
            .with_read(|conn| {
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {}", owner_park_wait_sql()))?
                    .query_map([id], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for table in ["cp", "spec_decision", "r", "ask"] {
                    assert!(
                        plan.iter()
                            .any(|line| line.contains(&format!("SEARCH {table} USING"))),
                        "{plan:?}"
                    );
                    assert!(
                        !plan
                            .iter()
                            .any(|line| line.contains(&format!("SCAN {table}"))),
                        "{plan:?}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn append_only_seq_is_assigned_in_transaction_under_concurrent_shaped_interleaving() {
        let campaign_id = "ct_spec_decision_append_only";
        let (_db, store) = seeded_store("append-only-seq", campaign_id);
        let store = Arc::new(store);
        let start = Arc::new(Barrier::new(2));
        let left_store = Arc::clone(&store);
        let left_start = Arc::clone(&start);
        let left = std::thread::spawn(move || {
            left_start.wait();
            left_store.insert_spec_decision(&InsertSpecDecisionInput {
                payload_text: "left decision at round 3".to_string(),
                ..decision(campaign_id, 3, SpecDecisionKind::Assessment, NOW_MS)
            })
        });
        let right_store = Arc::clone(&store);
        let right_start = Arc::clone(&start);
        let right = std::thread::spawn(move || {
            right_start.wait();
            right_store.insert_spec_decision(&InsertSpecDecisionInput {
                payload_text: "right decision at round 3".to_string(),
                ..decision(campaign_id, 3, SpecDecisionKind::Assessment, NOW_MS)
            })
        });

        let mut inserted = [
            left.join().unwrap().unwrap(),
            right.join().unwrap().unwrap(),
        ];
        inserted.sort_by_key(|record| record.seq);
        assert_eq!(inserted[0].seq, 0);
        assert_eq!(inserted[1].seq, 1);
        assert_eq!(
            store
                .list_spec_decisions(campaign_id)
                .unwrap()
                .into_iter()
                .map(|record| record.seq)
                .collect::<Vec<_>>(),
            vec![0, 1]
        );
    }

    /// A retry-shaped duplicate insert -
    /// same canonicalized content, later clock - is a noop that returns the ORIGINAL
    /// seq, and the table holds ONE row. Mutation: dropping the
    /// UNIQUE(campaign_id, round_index, kind, edition) constraint reddens this (the
    /// ON CONFLICT target no longer matches any constraint, and without it the retry
    /// would append a second row).
    #[test]
    fn duplicate_spec_decision_insert_returns_original_seq_and_keeps_one_row() {
        let campaign_id = "ct_spec_decision_idempotent";
        let (_db, store) = seeded_store("idempotent-insert", campaign_id);
        let input = InsertSpecDecisionInput {
            verdict: Some(SpecDecisionVerdict::Continue),
            trigger: Some("assessment_verdict".to_string()),
            novelty_rate: Some(0.25),
            ..decision(campaign_id, 1, SpecDecisionKind::Assessment, NOW_MS)
        };
        let original = store.insert_spec_decision(&input).unwrap();

        // Sequential retry: identical content, a later clock reading. created_at_ms
        // is deliberately not part of the edition, so this must deduplicate.
        let retry = store
            .insert_spec_decision(&InsertSpecDecisionInput {
                created_at_ms: NOW_MS + 5_000,
                ..input.clone()
            })
            .unwrap();
        assert_eq!(retry.seq, original.seq);
        assert_eq!(retry.edition, original.edition);
        assert_eq!(retry.created_at_ms, NOW_MS);

        // Concurrent identical retries converge on the same row.
        let store = Arc::new(store);
        let start = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let thread_store = Arc::clone(&store);
            let thread_start = Arc::clone(&start);
            let thread_input = input.clone();
            handles.push(std::thread::spawn(move || {
                thread_start.wait();
                thread_store.insert_spec_decision(&thread_input)
            }));
        }
        for handle in handles {
            let record = handle.join().unwrap().unwrap();
            assert_eq!(record.seq, original.seq);
        }

        let rows = store.list_spec_decisions(campaign_id).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, original.seq);
        assert_eq!(rows[0].payload_text, input.payload_text);
    }

    /// Append-only is enforced by
    /// constraint, not convention - UPDATE and DELETE on a decision row abort.
    /// Mutation: dropping either denial trigger reddens the matching arm.
    #[test]
    fn spec_decision_update_and_delete_are_denied_by_triggers() {
        let campaign_id = "ct_spec_decision_immutable";
        let (_db, store) = seeded_store("immutable-rows", campaign_id);
        let original = store
            .insert_spec_decision(&decision(campaign_id, 0, SpecDecisionKind::Verdict, NOW_MS))
            .unwrap();

        let update = store.with_conn(|conn| {
            conn.execute(
                "UPDATE spec_decision SET payload_text = 'tampered' WHERE campaign_id = ?1",
                params![campaign_id],
            )
        });
        let update_error = update
            .expect_err("UPDATE must be denied by trigger")
            .to_string();
        assert!(
            update_error.contains("append-only"),
            "unexpected update error: {update_error}"
        );

        let delete = store.with_conn(|conn| {
            conn.execute(
                "DELETE FROM spec_decision WHERE campaign_id = ?1",
                params![campaign_id],
            )
        });
        let delete_error = delete
            .expect_err("DELETE must be denied by trigger")
            .to_string();
        assert!(
            delete_error.contains("append-only"),
            "unexpected delete error: {delete_error}"
        );

        // The row survived both attempts, byte-identical.
        assert_eq!(
            store.list_spec_decisions(campaign_id).unwrap(),
            vec![original]
        );
    }

    /// Array-shaped decision columns reject scalars and objects so callers cannot
    /// silently change the meaning of trajectory, chair-supply, or citation ledgers.
    #[test]
    fn spec_decision_json_columns_reject_non_array_shapes() {
        let campaign_id = "ct_spec_decision_array_shapes";
        let (_db, store) = seeded_store("array-shapes", campaign_id);
        let insert_with =
            |trajectory_json: &str, chair_supply_ids_json: &str, section_citations_json: &str| {
                store.with_conn(|conn| {
                    conn.execute(
                        "INSERT INTO spec_decision
                         (campaign_id, round_index, seq, kind, edition, verdict, trigger,
                          trajectory_json, novelty_rate, chair_supply_ids_json,
                          section_citations_json, payload_text, actor, created_at_ms)
                         VALUES (?1, 0, 0, 'assessment', 'aaaaaaaaaaaaaaaa', NULL, NULL,
                                 ?2, NULL, ?3, ?4, 'payload', 'test', 1)",
                        params![
                            campaign_id,
                            trajectory_json,
                            chair_supply_ids_json,
                            section_citations_json
                        ],
                    )
                })
            };

        let scalar_trajectory = insert_with("3", "[]", "[]")
            .expect_err("scalar trajectory_json must be rejected by CHECK");
        assert!(scalar_trajectory.to_string().contains("CHECK"));
        let object_chair_supply = insert_with("[3]", "{\"finding-1\":true}", "[]")
            .expect_err("object chair_supply_ids_json must be rejected by CHECK");
        assert!(object_chair_supply.to_string().contains("CHECK"));
        let scalar_citations = insert_with("[3]", "[]", "\"constraints\"")
            .expect_err("scalar section_citations_json must be rejected by CHECK");
        assert!(scalar_citations.to_string().contains("CHECK"));

        insert_with("[3,2]", "[]", "[\"constraints\"]").expect("array shapes satisfy the CHECKs");
        let decisions = store.list_spec_decisions(campaign_id).unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].section_citations_json, "[\"constraints\"]");
    }

    #[test]
    fn list_spec_decisions_orders_by_round_index_then_seq_even_at_same_millisecond() {
        let campaign_id = "ct_spec_decision_ordering";
        let (_db, store) = seeded_store("list-ordering", campaign_id);
        store
            .insert_spec_decision(&decision(
                campaign_id,
                1,
                SpecDecisionKind::Assessment,
                NOW_MS,
            ))
            .unwrap();
        store
            .insert_spec_decision(&decision(campaign_id, 0, SpecDecisionKind::Verdict, NOW_MS))
            .unwrap();
        store
            .insert_spec_decision(&decision(
                campaign_id,
                1,
                SpecDecisionKind::Override,
                NOW_MS,
            ))
            .unwrap();

        assert_eq!(
            store
                .list_spec_decisions(campaign_id)
                .unwrap()
                .into_iter()
                .map(|record| (record.round_index, record.seq))
                .collect::<Vec<_>>(),
            vec![(0, 0), (1, 0), (1, 1)]
        );
    }

    #[test]
    fn historical_budget_trigger_decision_row_remains_readable() {
        let campaign_id = "ct_spec_decision_historical_trigger";
        let (_db, store) = seeded_store("historical-trigger", campaign_id);
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO spec_decision
                     (campaign_id, round_index, seq, kind, edition, verdict, trigger,
                      trajectory_json, novelty_rate, chair_supply_ids_json, payload_text,
                      actor, created_at_ms)
                     VALUES (?1, 1, 0, 'override', 'aaaaaaaaaaaaaaaa', 'ESCALATE',
                             'budget_backstop', '[3,2]', NULL, '[]', 'historical row',
                             'module', ?2)",
                    params![campaign_id, NOW_MS],
                )
            })
            .unwrap();

        let decisions = store.list_spec_decisions(campaign_id).unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].trigger.as_deref(), Some("budget_backstop"));
    }
    #[test]
    fn latest_spec_decision_returns_newest_matching_kind_or_none() {
        let campaign_id = "ct_spec_decision_latest";
        let (_db, store) = seeded_store("latest-by-kind", campaign_id);
        store
            .insert_spec_decision(&decision(campaign_id, 0, SpecDecisionKind::Verdict, NOW_MS))
            .unwrap();
        let newest = store
            .insert_spec_decision(&InsertSpecDecisionInput {
                verdict: Some(SpecDecisionVerdict::Escalate),
                trigger: Some("chair_supply_majority".to_string()),
                novelty_rate: Some(0.25),
                ..decision(campaign_id, 2, SpecDecisionKind::Verdict, NOW_MS)
            })
            .unwrap();
        let owner_answer = store
            .insert_spec_decision(&decision(
                campaign_id,
                2,
                SpecDecisionKind::OwnerAnswer,
                NOW_MS,
            ))
            .unwrap();

        assert_eq!(
            store
                .latest_spec_decision(campaign_id, SpecDecisionKind::Verdict)
                .unwrap(),
            Some(newest)
        );
        assert_eq!(
            store
                .latest_spec_decision(campaign_id, SpecDecisionKind::Override)
                .unwrap(),
            None
        );
        let persisted_owner_answer = store
            .latest_spec_decision(campaign_id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        assert_eq!(persisted_owner_answer.seq, owner_answer.seq);
        assert_eq!(persisted_owner_answer.verdict, None);
        assert_eq!(persisted_owner_answer.trigger, None);
        assert_eq!(persisted_owner_answer.novelty_rate, None);
    }

    #[test]
    fn latest_spec_decision_ranks_a_later_answer_above_a_copied_higher_round_one() {
        let campaign_id = "ct_spec_decision_latest_copied";
        let (_db, store) = seeded_store("latest-copied", campaign_id);
        // A refire's copy of its source's decision keeps the source's round 3.
        store
            .insert_spec_decision(&InsertSpecDecisionInput {
                verdict: Some(SpecDecisionVerdict::FoldAndMint),
                trigger: Some("refire_from:ct_source".to_string()),
                payload_text: r#"{"decision":"fold_and_mint"}"#.to_string(),
                ..decision(campaign_id, 3, SpecDecisionKind::OwnerAnswer, NOW_MS)
            })
            .unwrap();
        // The owner later parks the refire at its own round 1.
        let park = store
            .insert_spec_decision(&InsertSpecDecisionInput {
                verdict: Some(SpecDecisionVerdict::Escalate),
                payload_text: r#"{"decision":"park"}"#.to_string(),
                ..decision(
                    campaign_id,
                    1,
                    SpecDecisionKind::OwnerAnswer,
                    NOW_MS + 5_000,
                )
            })
            .unwrap();

        let latest = store
            .latest_spec_decision(campaign_id, SpecDecisionKind::OwnerAnswer)
            .unwrap()
            .unwrap();
        assert_eq!(latest.round_index, park.round_index);
        assert_eq!(latest.verdict, Some(SpecDecisionVerdict::Escalate));
    }

    #[test]
    fn foreign_caller_consumable_owner_answer_stamps_resolution_atomically_mutation_proof() {
        use prefrontal_core::ask::{
            store::AskStore,
            types::{AskRecipientKind, RecordAskInput},
        };

        let campaign_id = "ct_foreign_owner_answer";
        let (_db, store) = seeded_store("foreign-owner-answer", campaign_id);
        let ask_id = format!("owner-loop-{campaign_id}-r5");
        AskStore::record(
            &store,
            &RecordAskInput {
                request_id: Some(ask_id.clone()),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: campaign_id.to_string(),
                task_id: Some(campaign_id.to_string()),
                parent_session_id: Some("ses_aft_owner".to_string()),
                owner_instance_id: Some("broca".to_string()),
                question: "Continue the foreign-project campaign?".to_string(),
                context: Some("Campaign caller directory is /projects/aft".to_string()),
                why_it_matters: None,
                reversibility: Some(0.8),
                scope: Some("spec convergence decision".to_string()),
                material_damage: Some(false),
                refs: None,
                default_decision: Some("park for chair rulings".to_string()),
                silence_policy: None,
                options: None,
                answer_kind: None,
                urgency: None,
                blocking: Some(true),
                asked_at: Some(NOW_MS - 1_000),
            },
        )
        .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET answer=?1 WHERE request_id=?2",
                    params!["continue 1 more rounds", ask_id],
                )
            })
            .unwrap();

        store
            .consume_spec_owner_answer(
                &InsertSpecDecisionInput {
                    verdict: Some(SpecDecisionVerdict::Continue),
                    payload_text: r#"{"decision":"continue","rounds":1}"#.to_string(),
                    actor: "campaign_owner".to_string(),
                    ..decision(campaign_id, 5, SpecDecisionKind::OwnerAnswer, NOW_MS)
                },
                &ask_id,
                "continue 1 more rounds",
                Some("ses_aft_owner"),
                NOW_MS,
            )
            .unwrap();

        let ask = AskStore::get(&store, &ask_id).unwrap().unwrap();
        assert_eq!(ask.answer.as_deref(), Some("continue 1 more rounds"));
        assert_eq!(ask.answered_at, Some(NOW_MS));
        assert_eq!(ask.answered_by.as_deref(), Some("ses_aft_owner"));
        assert_eq!(ask.consumed_at, Some(NOW_MS));
        assert_eq!(
            store
                .latest_spec_decision(campaign_id, SpecDecisionKind::OwnerAnswer)
                .unwrap()
                .unwrap()
                .verdict,
            Some(SpecDecisionVerdict::Continue)
        );

        let conflict = store.consume_spec_owner_answer(
            &InsertSpecDecisionInput {
                round_index: 6,
                payload_text: r#"{"decision":"fold_and_mint"}"#.to_string(),
                verdict: Some(SpecDecisionVerdict::FoldAndMint),
                ..decision(campaign_id, 6, SpecDecisionKind::OwnerAnswer, NOW_MS + 1)
            },
            &ask_id,
            "fold and mint as-is",
            Some("ses_aft_owner"),
            NOW_MS + 1,
        );
        assert!(conflict.is_err());
        assert_eq!(store.list_spec_decisions(campaign_id).unwrap().len(), 1);
        let ask = AskStore::get(&store, &ask_id).unwrap().unwrap();
        assert_eq!(ask.answer.as_deref(), Some("continue 1 more rounds"));
        assert_eq!(ask.answered_at, Some(NOW_MS));
    }

    #[test]
    fn answer_time_ruling_projection_survives_owner_answer_consumption() {
        use prefrontal_core::ask::{
            store::AskStore,
            types::{AskRecipientKind, RecordAskInput},
        };

        let campaign_id = "ct_answer_time_ruling_projection";
        let (_db, store) = seeded_store("answer-time-ruling", campaign_id);
        let ask_id = format!("owner-loop-{campaign_id}-r0");
        AskStore::record(
            &store,
            &RecordAskInput {
                request_id: Some(ask_id.clone()),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: campaign_id.to_string(),
                task_id: Some(campaign_id.to_string()),
                parent_session_id: Some("owner-session".to_string()),
                owner_instance_id: Some("broca".to_string()),
                question: "Park for chair rulings?".to_string(),
                context: None,
                why_it_matters: None,
                reversibility: Some(0.8),
                scope: Some("spec convergence decision".to_string()),
                material_damage: Some(false),
                refs: None,
                default_decision: Some("park for chair rulings".to_string()),
                silence_policy: None,
                options: None,
                answer_kind: None,
                urgency: None,
                blocking: Some(true),
                asked_at: Some(NOW_MS),
            },
        )
        .unwrap();
        let ruling = "R17 — Keep the durable answer at answer time.";
        store
            .consume_spec_owner_answer_with_ruling(
                &InsertSpecDecisionInput {
                    payload_text:
                        json!({"decision":"park","answer":format!("Park.\\n\\n{ruling}")})
                            .to_string(),
                    verdict: Some(SpecDecisionVerdict::Escalate),
                    actor: "campaign_owner".to_string(),
                    ..decision(campaign_id, 0, SpecDecisionKind::OwnerAnswer, NOW_MS)
                },
                &ask_id,
                &format!("Park.\\n\\n{ruling}"),
                Some("owner-session"),
                NOW_MS,
                Some(ruling),
                OWNER_LOOP_ANSWER_RULING_SOURCE,
            )
            .unwrap();

        let decisions = store.list_spec_decisions(campaign_id).unwrap();
        assert_eq!(decisions.len(), 2);
        assert!(decisions.iter().any(|decision| {
            decision.kind == SpecDecisionKind::SuppliedRuling
                && decision.payload_text == ruling
                && decision
                    .trigger
                    .as_deref()
                    .is_some_and(|trigger| trigger.contains("answer_time"))
        }));
    }

    #[test]
    fn owner_answer_consumption_during_refire_only_drains_a_matching_park_answer() {
        use prefrontal_core::ask::store::AskStore;

        for (persisted, answer, choice, verdict, allowed) in [
            (
                None,
                "park for chair rulings",
                "park",
                SpecDecisionVerdict::Escalate,
                false,
            ),
            (
                Some("park for chair rulings"),
                "park for chair rulings",
                "park",
                SpecDecisionVerdict::Escalate,
                true,
            ),
            (
                Some("continue 1 more rounds"),
                "park for chair rulings",
                "park",
                SpecDecisionVerdict::Escalate,
                false,
            ),
            (
                Some("continue 1 more rounds"),
                "continue 1 more rounds",
                "continue",
                SpecDecisionVerdict::Continue,
                false,
            ),
            (
                Some("fold and mint as-is"),
                "fold and mint as-is",
                "fold_and_mint",
                SpecDecisionVerdict::FoldAndMint,
                false,
            ),
            (
                Some("park for chair rulings"),
                "park for chair rulings",
                "split_campaign",
                SpecDecisionVerdict::Escalate,
                false,
            ),
        ] {
            let source = "ct_owner_answer_before_refire";
            let successor = "ct_owner_answer_successor";
            let (_db, store) = seeded_store("owner-answer-refire-drain", source);
            let ask_id = format!("owner-loop-{source}-r0");
            store
                .with_conn(|conn| {
                    conn.execute(
                        "INSERT INTO ask_requests
                    (request_id,recipient_kind,asker_session_id,question,blocking,asked_at)
                    VALUES (?1,'parent_session',?2,'Continue or park?',1,?3)",
                        params![ask_id, source, NOW_MS],
                    )?;
                    Ok(())
                })
                .unwrap();
            if let Some(answer) = persisted {
                AskStore::persist_answer(&store, &ask_id, answer, NOW_MS + 1).unwrap();
            }
            let mut input = campaign_input(successor);
            input.prompt_json = json!({"refiredFrom": source}).to_string();
            store.seed_spec_campaign(&input, NOW_MS + 2).unwrap();
            assert_eq!(
                store.live_spec_refire_successor(source).unwrap().as_deref(),
                Some(successor)
            );
            let result = store.consume_spec_owner_answer(
                &InsertSpecDecisionInput {
                    payload_text: json!({"decision": choice}).to_string(),
                    verdict: Some(verdict),
                    actor: "campaign_owner".into(),
                    ..decision(source, 0, SpecDecisionKind::OwnerAnswer, NOW_MS + 3)
                },
                &ask_id,
                answer,
                None,
                NOW_MS + 3,
            );
            let ask = AskStore::get(&store, &ask_id).unwrap().unwrap();
            if allowed {
                result.expect("the predecessor must finish its already-accepted answer");
                assert_eq!(ask.consumed_at, Some(NOW_MS + 3));
                assert_eq!(ask.answered_at, Some(NOW_MS + 1));
                assert_eq!(store.list_spec_decisions(source).unwrap().len(), 1);
            } else {
                let error = result.expect_err("new or conflicting answers stay fenced");
                assert!(
                    error.contains(crate::ask::ASK_SPEC_REFIRE_PENDING),
                    "{error}"
                );
                assert_eq!(ask.consumed_at, None);
                assert_eq!(ask.answer.as_deref(), persisted);
                assert!(store.list_spec_decisions(source).unwrap().is_empty());
                if persisted.is_none() {
                    let error = AskStore::persist_answer(
                        &store,
                        &ask_id,
                        "park for chair rulings",
                        NOW_MS + 4,
                    )
                    .unwrap_err();
                    assert!(
                        error
                            .to_string()
                            .contains(crate::ask::ASK_SPEC_REFIRE_PENDING),
                        "{error}"
                    );
                }
            }
        }
    }

    /// The engine is the only reader of an owner-loop answer, so consuming it
    /// is its delivery. Before, the consumed ask kept `delivered_at` NULL and
    /// stayed in every answered-and-undelivered listing forever.
    #[test]
    fn owner_answer_consumption_marks_the_ask_delivered() {
        use prefrontal_core::ask::{
            store::AskStore,
            types::{AskRecipientKind, RecordAskInput},
        };

        let campaign_id = "ct_owner_answer_delivered";
        let (_db, store) = seeded_store("owner-answer-delivered", campaign_id);
        let ask_id = format!("owner-loop-{campaign_id}-r0");
        AskStore::record(
            &store,
            &RecordAskInput {
                request_id: Some(ask_id.clone()),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: campaign_id.to_string(),
                task_id: Some(campaign_id.to_string()),
                parent_session_id: Some("owner-session".to_string()),
                owner_instance_id: Some("broca".to_string()),
                question: "Continue?".to_string(),
                context: None,
                why_it_matters: None,
                reversibility: Some(0.8),
                scope: None,
                material_damage: Some(false),
                refs: None,
                default_decision: None,
                silence_policy: None,
                options: None,
                answer_kind: None,
                urgency: None,
                blocking: Some(true),
                asked_at: Some(NOW_MS),
            },
        )
        .unwrap();
        AskStore::persist_answer(&store, &ask_id, "continue 1 more rounds", NOW_MS + 1).unwrap();
        assert!(AskStore::list_answered_unconsumed(&store, Some("broca"))
            .unwrap()
            .iter()
            .any(|ask| ask.request_id == ask_id));

        store
            .consume_spec_owner_answer_with_ruling(
                &InsertSpecDecisionInput {
                    payload_text: json!({"decision":"continue"}).to_string(),
                    verdict: Some(SpecDecisionVerdict::Continue),
                    actor: "campaign_owner".to_string(),
                    ..decision(campaign_id, 0, SpecDecisionKind::OwnerAnswer, NOW_MS + 2)
                },
                &ask_id,
                "continue 1 more rounds",
                Some("owner-session"),
                NOW_MS + 2,
                None,
                OWNER_LOOP_ANSWER_RULING_SOURCE,
            )
            .unwrap();

        let stamps: (Option<i64>, Option<i64>, Option<i64>) = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT consumed_at, delivered_at, resolution_at FROM ask_requests
                     WHERE request_id=?1",
                    rusqlite::params![ask_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
            })
            .unwrap();
        assert_eq!(stamps.0, Some(NOW_MS + 2));
        assert_eq!(stamps.1, Some(NOW_MS + 2));
        assert_eq!(
            stamps.2, None,
            "a parked campaign re-reads its owner ask; resolving it would start retention"
        );
        assert!(!AskStore::list_answered_unconsumed(&store, Some("broca"))
            .unwrap()
            .iter()
            .any(|ask| ask.request_id == ask_id));
    }

    #[test]
    fn assessment_reask_override_and_owner_answer_all_traverse_decision_rows() {
        let campaign_id = "ct_spec_decision_owner_loop_paths";
        let (_db, store) = seeded_store("owner-loop-paths", campaign_id);
        // The two override rows carry distinct payloads: identical content would be
        // the same decision edition and the second insert would noop into the first.
        let kinds_and_payloads = [
            (SpecDecisionKind::Assessment, "assessment at round 3"),
            (SpecDecisionKind::Verdict, "verdict at round 3"),
            (SpecDecisionKind::Override, "reask override at round 3"),
            (SpecDecisionKind::Override, "mechanical override at round 3"),
            (SpecDecisionKind::OwnerAnswer, "owner answer at round 3"),
        ];
        for (kind, payload) in kinds_and_payloads {
            store
                .insert_spec_decision(&InsertSpecDecisionInput {
                    payload_text: payload.to_string(),
                    ..decision(campaign_id, 3, kind, NOW_MS)
                })
                .unwrap();
        }

        assert_eq!(
            store
                .list_spec_decisions(campaign_id)
                .unwrap()
                .into_iter()
                .map(|row| row.kind)
                .collect::<Vec<_>>(),
            vec![
                SpecDecisionKind::Assessment,
                SpecDecisionKind::Verdict,
                SpecDecisionKind::Override,
                SpecDecisionKind::Override,
                SpecDecisionKind::OwnerAnswer,
            ]
        );
    }
}

#[cfg(test)]
use crate::work_graph_fixtures::spec_test::SeedSpecCampaign as _;
