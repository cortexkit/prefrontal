//! Durable outcome of the targeted gather a spec campaign runs between panel
//! rounds for the questions its members filed as `needs_evidence` findings.

use std::collections::{HashMap, HashSet};

use prefrontal_core::consult::types::PromotionOutcome;
use prefrontal_core::evidence::types::{
    EvidencePayload, EvidenceUnit, LineRange, REPLY_SNIPPET_ID_KEY, REPLY_SNIPPET_PART_OF_KEY,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::consult::GATHERER_SOURCE_TOOL;
use crate::AlfonsoCoreStore;

/// Subject of the targeted gather attempt. It runs in the fanout phase of the round
/// that will read its evidence, before any panel seat is prepared, and is never a
/// panel seat itself.
pub const SPEC_EVIDENCE_REGATHER_SUBJECT: &str = "spec-evidence-regather";

/// One question the targeted gather was asked. `id` is the asking finding's
/// ledger coordinate (`r<round>#<index>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpecRegatherQuestion {
    pub id: String,
    pub question: String,
    #[serde(default)]
    pub where_to_look: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpecRegatherAnswer {
    pub id: String,
    pub statement: String,
    #[serde(default)]
    pub citations: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpecRegatherUnanswered {
    pub id: String,
    pub reason: String,
}

/// A merged pointer as staged, and the original reply IDs and ranges it represents.
pub struct SpecRegatherSnippetSource {
    pub path: String,
    pub merged_id: String,
    pub merged_range: LineRange,
    pub originals: Vec<(String, LineRange)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecEvidenceRegatherRecord {
    pub campaign_id: String,
    /// The round whose findings asked the questions; the gather feeds the next one.
    pub source_round: i64,
    pub attempt_id: Option<String>,
    /// `gathered`, `failed`, or `budget_spent`.
    pub outcome: String,
    pub questions: Vec<SpecRegatherQuestion>,
    pub answered: Vec<SpecRegatherAnswer>,
    pub unanswered: Vec<SpecRegatherUnanswered>,
    pub unit_ids: Vec<String>,
    pub reason: Option<String>,
    pub created_at_ms: i64,
}

/// What a harvest of the targeted gather reply stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpecEvidenceRegatherSettle {
    /// Units were promoted (possibly none) and the outcome row written.
    Recorded(Vec<String>),
    /// An outcome row already existed; nothing changed.
    AlreadyRecorded,
    /// The attempt no longer owns the round (a newer attempt, a phase change).
    Fenced,
    /// A tool call's outcome is unknown; the harvest must be retried later.
    Ambiguous,
}

fn read_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<SpecEvidenceRegatherRecord> {
    fn list<T: for<'de> Deserialize<'de>>(text: String) -> Vec<T> {
        serde_json::from_str(&text).unwrap_or_default()
    }
    Ok(SpecEvidenceRegatherRecord {
        campaign_id: row.get(0)?,
        source_round: row.get(1)?,
        attempt_id: row.get(2)?,
        outcome: row.get(3)?,
        questions: list(row.get(4)?),
        answered: list(row.get(5)?),
        unanswered: list(row.get(6)?),
        unit_ids: list(row.get(7)?),
        reason: row.get(8)?,
        created_at_ms: row.get(9)?,
    })
}

const SELECT_REGATHER: &str = "SELECT campaign_id,source_round,attempt_id,outcome,questions_json,
       answered_json,unanswered_json,unit_ids_json,reason,created_at_ms
  FROM spec_evidence_regather";

fn get_regather(
    connection: &Connection,
    campaign_id: &str,
    source_round: i64,
) -> rusqlite::Result<Option<SpecEvidenceRegatherRecord>> {
    connection
        .query_row(
            &format!("{SELECT_REGATHER} WHERE campaign_id=?1 AND source_round=?2"),
            params![campaign_id, source_round],
            read_record,
        )
        .optional()
}

fn to_json<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn published_citations<'a>(
    connection: &Connection,
    campaign_id: &str,
    unit_ids: &'a [String],
    sources: &'a [SpecRegatherSnippetSource],
) -> rusqlite::Result<HashMap<&'a str, Vec<&'a str>>> {
    let mut citations = HashMap::<&str, Vec<&str>>::new();
    if sources.is_empty() || unit_ids.is_empty() {
        return Ok(citations);
    }
    let sources: HashMap<_, _> = sources
        .iter()
        .map(|source| {
            let key = (
                source.merged_id.as_str(),
                source.path.as_str(),
                u64::from(source.merged_range.start_line),
                u64::from(source.merged_range.end_line),
            );
            (key, &source.originals)
        })
        .collect();
    let mut snippet = connection.prepare_cached(
        "SELECT unit_json FROM consult_evidence WHERE consult_id=?1 AND unit_id=?2 AND kind='snippet'",
    )?;
    for unit_id in unit_ids {
        let stored: Option<String> = snippet
            .query_row(params![campaign_id, unit_id], |row| row.get(0))
            .optional()?;
        let Some(stored) = stored else { continue };
        let unit: EvidenceUnit = serde_json::from_str(&stored).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
        let EvidencePayload::Snippet(snippet) = unit.payload else {
            continue;
        };
        let args = &unit.source.args;
        if unit.source.tool != GATHERER_SOURCE_TOOL || args["authoredBy"] != "model" {
            continue;
        }
        // A split part has its own reply label but retains the original merged pointer.
        let Some(merged_id) = args[REPLY_SNIPPET_PART_OF_KEY]
            .as_str()
            .or_else(|| args[REPLY_SNIPPET_ID_KEY].as_str())
        else {
            continue;
        };
        let (Some(path), Some(start), Some(end)) = (
            args["path"].as_str(),
            args["startLine"].as_u64(),
            args["endLine"].as_u64(),
        ) else {
            continue;
        };
        let Some(&originals) = sources.get(&(merged_id, path, start, end)) else {
            continue;
        };
        for (id, range) in originals.iter() {
            // A merged range can extend beyond EOF, and the evidence budget can
            // drop split parts. Credit a citation only for lines that were published.
            if !id.trim().is_empty()
                && range.start_line <= snippet.end_line
                && range.end_line >= snippet.start_line
            {
                citations
                    .entry(id.as_str())
                    .or_default()
                    .push(unit_id.as_str());
            }
        }
    }
    Ok(citations)
}

fn settle_answers(
    answered: &[SpecRegatherAnswer],
    unanswered: &[SpecRegatherUnanswered],
    published: &HashMap<&str, Vec<&str>>,
) -> (Vec<SpecRegatherAnswer>, Vec<SpecRegatherUnanswered>) {
    let mut supported = Vec::new();
    let mut open = unanswered.to_vec();
    for answer in answered {
        let mut distinct = HashSet::new();
        let citations: Vec<String> = answer
            .citations
            .iter()
            .flat_map(|id| published.get(id.as_str()).into_iter().flatten().copied())
            .filter(|unit_id| distinct.insert(*unit_id))
            .map(str::to_owned)
            .collect();
        if citations.is_empty() {
            open.push(SpecRegatherUnanswered {
                id: answer.id.clone(),
                reason: "The answer's cited evidence couldn't be read from the repository, so the question stays open.".into(),
            });
        } else {
            supported.push(SpecRegatherAnswer {
                id: answer.id.clone(),
                statement: answer.statement.clone(),
                citations,
            });
        }
    }
    (supported, open)
}

/// Insert the outcome row and, while the fed round has no panel seat yet, move
/// that round's evidence watermark to the newest unit so its members read what the
/// gather added. Members render evidence up to their panel round's watermark, and
/// the watermark was fixed when the previous merge opened the round.
#[allow(clippy::too_many_arguments)]
fn insert_regather(
    connection: &Connection,
    campaign_id: &str,
    source_round: i64,
    attempt_id: Option<&str>,
    outcome: &str,
    questions: &[SpecRegatherQuestion],
    answered: &[SpecRegatherAnswer],
    unanswered: &[SpecRegatherUnanswered],
    unit_ids: &[String],
    reason: Option<&str>,
    now: i64,
) -> rusqlite::Result<bool> {
    let inserted = connection.execute(
        "INSERT OR IGNORE INTO spec_evidence_regather
         (campaign_id,source_round,attempt_id,outcome,questions_json,answered_json,
          unanswered_json,unit_ids_json,reason,created_at_ms)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        params![
            campaign_id,
            source_round,
            attempt_id,
            outcome,
            to_json(&questions)?,
            to_json(&answered)?,
            to_json(&unanswered)?,
            to_json(&unit_ids)?,
            reason,
            now
        ],
    )?;
    if inserted == 1 {
        connection.execute(
            "UPDATE panel_round
             SET evidence_watermark=(SELECT next_unit_seq-1 FROM consult WHERE consult_id=?1)
             WHERE consult_id=?1 AND round=?2
               AND evidence_watermark IS NOT (SELECT next_unit_seq-1 FROM consult WHERE consult_id=?1)
               AND NOT EXISTS (
                 SELECT 1 FROM llm_attempt
                 WHERE consult_id=?1 AND phase='fanout' AND round=?2 AND subject_key LIKE 'slot%'
               )",
            params![campaign_id, source_round + 1],
        )?;
    }
    Ok(inserted == 1)
}

impl AlfonsoCoreStore {
    pub fn get_spec_evidence_regather(
        &self,
        campaign_id: &str,
        source_round: i64,
    ) -> Result<Option<SpecEvidenceRegatherRecord>, String> {
        self.with_conn(|connection| get_regather(connection, campaign_id, source_round))
            .map_err(|error| error.to_string())
    }

    pub fn list_spec_evidence_regathers(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<SpecEvidenceRegatherRecord>, String> {
        self.with_conn(|connection| {
            let mut statement = connection.prepare(&format!(
                "{SELECT_REGATHER} WHERE campaign_id=?1 ORDER BY source_round"
            ))?;
            let rows = statement
                .query_map(params![campaign_id], read_record)?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
        .map_err(|error| error.to_string())
    }

    /// Record an outcome that promoted no evidence: the gather failed, or the
    /// campaign's re-gather budget stopped it. Every question is carried as
    /// unanswered with `reason`. An existing row wins; returns whether this call
    /// wrote it.
    pub fn record_spec_evidence_regather_without_evidence(
        &self,
        campaign_id: &str,
        source_round: i64,
        attempt_id: Option<&str>,
        outcome: &str,
        questions: &[SpecRegatherQuestion],
        reason: &str,
        now: i64,
    ) -> Result<bool, String> {
        if !matches!(outcome, "failed" | "budget_spent") || reason.trim().is_empty() {
            return Err(format!(
                "a spec re-gather without evidence needs outcome failed or budget_spent and a reason, got {outcome}"
            ));
        }
        let unanswered = questions
            .iter()
            .map(|question| SpecRegatherUnanswered {
                id: question.id.clone(),
                reason: reason.to_string(),
            })
            .collect::<Vec<_>>();
        self.with_conn(|connection| {
            insert_regather(
                connection,
                campaign_id,
                source_round,
                attempt_id,
                outcome,
                questions,
                &[],
                &unanswered,
                &[],
                Some(reason),
                now,
            )
        })
        .map_err(|error| error.to_string())
    }

    /// Promote the targeted gather's staged evidence and store its outcome in one
    /// transaction, so the answered findings leave the ledger exactly when their
    /// evidence becomes visible to the next round.
    #[allow(clippy::too_many_arguments)]
    pub fn settle_spec_evidence_regather(
        &self,
        attempt_id: &str,
        source_round: i64,
        questions: &[SpecRegatherQuestion],
        answered: &[SpecRegatherAnswer],
        unanswered: &[SpecRegatherUnanswered],
        snippet_sources: &[SpecRegatherSnippetSource],
        now: i64,
    ) -> Result<SpecEvidenceRegatherSettle, String> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let attempt = crate::consult::get_attempt_conn(&tx, attempt_id)?.ok_or_else(|| {
                rusqlite::Error::ToSqlConversionFailure("regather attempt does not exist".into())
            })?;
            if get_regather(&tx, &attempt.consult_id, source_round)?.is_some() {
                return Ok(SpecEvidenceRegatherSettle::AlreadyRecorded);
            }
            let producer_key = format!("{SPEC_EVIDENCE_REGATHER_SUBJECT}-r{source_round}");
            let (unit_ids, reason) =
                match crate::consult::promote_tx(&tx, &attempt, &producer_key, now)? {
                    PromotionOutcome::Published(ids) | PromotionOutcome::AlreadyPublished(ids) => {
                        (ids, None)
                    }
                    PromotionOutcome::BudgetUnmeetable => (
                        Vec::new(),
                        Some("the evidence package budget could not fit the gathered units"),
                    ),
                    PromotionOutcome::Fenced => return Ok(SpecEvidenceRegatherSettle::Fenced),
                    PromotionOutcome::AmbiguousToolCalls => {
                        return Ok(SpecEvidenceRegatherSettle::Ambiguous)
                    }
                };
            let (answered, unanswered) = match reason {
                // Nothing reached the package, so no answer can cite it.
                Some(reason) => (
                    Vec::new(),
                    questions
                        .iter()
                        .map(|question| SpecRegatherUnanswered {
                            id: question.id.clone(),
                            reason: reason.to_string(),
                        })
                        .collect(),
                ),
                None => {
                    let published =
                        published_citations(&tx, &attempt.consult_id, &unit_ids, snippet_sources)?;
                    settle_answers(answered, unanswered, &published)
                }
            };
            insert_regather(
                &tx,
                &attempt.consult_id,
                source_round,
                Some(attempt_id),
                "gathered",
                questions,
                &answered,
                &unanswered,
                &unit_ids,
                None,
                now,
            )?;
            tx.commit()?;
            Ok(SpecEvidenceRegatherSettle::Recorded(unit_ids))
        })
        .map_err(|error| error.to_string())
    }
}
