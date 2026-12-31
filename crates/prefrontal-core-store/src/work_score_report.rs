use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Clone, Debug, Deserialize)]
pub struct ScoreReportQuery {
    pub from_ms: i64,
    pub to_ms: i64,
    pub split_effort: bool,
    pub project_id: Option<String>,
    pub iq_min: Option<u8>,
    pub iq_max: Option<u8>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ScoreModel {
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<String>,
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    variant: Option<String>,
}

impl ScoreModel {
    fn from_value(value: &Value) -> Option<Self> {
        let provider = value.get("provider").or_else(|| value.get("providerID"))?;
        let model = value.get("model").or_else(|| value.get("modelID"))?;
        let nonempty = |value: &Value| {
            value
                .as_str()
                .filter(|s| !s.trim().is_empty())
                .map(str::to_owned)
        };
        Some(Self {
            provider: Some(nonempty(provider)?),
            model: nonempty(model)?,
            variant: value.get("variant").and_then(nonempty),
        })
    }

    fn unknown() -> Self {
        Self {
            provider: None,
            model: "unknown".into(),
            variant: None,
        }
    }

    fn for_report(model: Option<Self>, split_effort: bool) -> Self {
        let mut model = model.unwrap_or_else(Self::unknown);
        if !split_effort {
            model.variant = None;
        }
        model
    }
}

#[derive(Debug, Serialize)]
pub struct ScoreReportRow {
    scorer: ScoreModel,
    worker: ScoreModel,
    count: usize,
    rejected: usize,
    min: i64,
    max: i64,
    median: f64,
}

#[derive(Debug, Default, Serialize)]
pub struct ScoreReport {
    rows: Vec<ScoreReportRow>,
    scored_total: usize,
    unknown_scorer_count: usize,
    unknown_worker_count: usize,
    unknown_iq_count: usize,
}

/// Read from the small table once it holds the whole period. Its columns come in the order
/// and with the meaning of [`SOURCE_SQL`].
const REPORT_SQL: &str = "SELECT scorer_json,worker_json,work_quality,rejected,iq
    FROM work_score WHERE created_at >= ?1 AND created_at < ?2 AND (?3 IS NULL OR project_id = ?3)";

/// The same out of the evaluations, until the background pass got that far.
const SOURCE_SQL: &str = "SELECT scorer_json,worker_json,work_quality,rejected,iq
    FROM work_score_source WHERE created_at >= ?1 AND created_at < ?2 AND (?3 IS NULL OR project_id = ?3)";

/// The start of the next piece: rows with the same time stay together.
const FILL_FROM_SQL: &str = "SELECT created_at
    FROM manager_task_evaluation INDEXED BY manager_task_evaluation_scored_time
    WHERE work_quality IS NOT NULL AND outcome IN ('finalized', 'rejected') AND created_at < ?1
    ORDER BY created_at DESC LIMIT 1 OFFSET ?2";
const FILL_SQL: &str = "SELECT * FROM work_score_source WHERE created_at >= ?1 AND created_at < ?2";

fn filled_from(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row("SELECT from_ms FROM work_score_fill", [], |row| row.get(0))
}

fn report(conn: &Connection, query: &ScoreReportQuery) -> rusqlite::Result<ScoreReport> {
    let iq_range = query.iq_min.unwrap_or(0)..=query.iq_max.unwrap_or(100);
    let any_iq = iq_range == (0..=100);
    let mut statement = conn.prepare_cached(if filled_from(conn)? <= query.from_ms {
        REPORT_SQL
    } else {
        SOURCE_SQL
    })?;
    let mut records = statement.query(params![query.from_ms, query.to_ms, query.project_id])?;
    let mut groups = BTreeMap::<_, (Vec<i64>, usize)>::new();
    let mut report = ScoreReport::default();
    while let Some(row) = records.next()? {
        if !any_iq {
            let iq = row
                .get::<_, Option<i64>>(4)?
                .and_then(|iq| u8::try_from(iq).ok())
                .filter(|iq| *iq <= 100);
            match iq {
                Some(iq) if iq_range.contains(&iq) => {}
                Some(_) => continue,
                None => {
                    report.unknown_iq_count += 1;
                    continue;
                }
            }
        }
        let parse = |idx| -> rusqlite::Result<Option<Value>> {
            Ok(row
                .get::<_, Option<String>>(idx)?
                .and_then(|raw| serde_json::from_str(&raw).ok()))
        };
        let scorer = parse(0)?.as_ref().and_then(ScoreModel::from_value);
        let worker = parse(1)?.as_ref().and_then(ScoreModel::from_value);
        report.scored_total += 1;
        report.unknown_scorer_count += usize::from(scorer.is_none());
        report.unknown_worker_count += usize::from(worker.is_none());
        let (scores, rejected) = groups
            .entry((
                ScoreModel::for_report(scorer, query.split_effort),
                ScoreModel::for_report(worker, query.split_effort),
            ))
            .or_default();
        scores.push(row.get(2)?);
        *rejected += usize::from(row.get::<_, bool>(3)?);
    }
    report.rows = groups
        .into_iter()
        .map(|((scorer, worker), (mut scores, rejected))| {
            scores.sort_unstable();
            let count = scores.len();
            // On an odd count both indexes name the middle score.
            let median = (scores[(count - 1) / 2] as f64 + scores[count / 2] as f64) / 2.0;
            ScoreReportRow {
                scorer,
                worker,
                count,
                rejected,
                min: scores[0],
                max: scores[count - 1],
                median,
            }
        })
        .collect();
    report.rows.sort_by(|a, b| {
        a.scorer
            .cmp(&b.scorer)
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.worker.cmp(&b.worker))
    });
    Ok(report)
}

impl AlfonsoCoreStore {
    pub fn work_score_report(
        &self,
        query: &ScoreReportQuery,
    ) -> Result<ScoreReport, CoreStoreError> {
        self.with_read(|conn| report(conn, query))
    }

    /// Take over up to about `limit` older evaluations into the report's table. Returns false
    /// once all are in. The wide rows are read before the write lock is taken.
    pub fn fill_work_scores(&self, limit: u32) -> Result<bool, CoreStoreError> {
        let (from, to, rows) = self.with_read(|conn| {
            let to = filled_from(conn)?;
            let from = conn
                .query_row(FILL_FROM_SQL, params![to, limit], |row| row.get(0))
                .optional()?
                .unwrap_or(i64::MIN);
            let mut query = conn.prepare(FILL_SQL)?;
            let rows = query
                .query_map([from, to], |row| {
                    (0..8)
                        .map(|column| row.get::<_, rusqlite::types::Value>(column))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((from, to, rows))
        })?;
        if to == i64::MIN {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            {
                // An evaluation that changed since the read is in the table already.
                let mut insert = tx.prepare(
                    "INSERT OR IGNORE INTO work_score SELECT ?1,?2,?3,?4,?5,?6,?7,?8
                     WHERE EXISTS(SELECT 1 FROM manager_task_evaluation
                       WHERE background_task_id=?2 AND created_at=?1 AND work_quality=?5)",
                )?;
                for row in rows {
                    insert.execute(rusqlite::params_from_iter(row))?;
                }
            }
            tx.execute("UPDATE work_score_fill SET from_ms=?1", [from])?;
            tx.commit()
        })?;
        Ok(from != i64::MIN)
    }
}

/// Read under the score transaction so the review and the binding it names
/// cannot be separated by a concurrent head model change.
pub(crate) fn scorer_binding(
    conn: &Connection,
    agent_id: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    let Some(agent_id) = agent_id else {
        return Ok(None);
    };
    let raw: Option<String> = conn.query_row(
        // The observed cursor takes precedence over the last resolvable plan reference.
        // The binding's accepted bytes can stand in only for that same applied plan.
        "SELECT COALESCE(
            CASE WHEN json_valid(CAST(p.body AS TEXT)) THEN CAST(p.body AS TEXT) -> '$.model' END,
            CASE WHEN j.plan_identity=b.plan_identity AND json_valid(b.plan_json) THEN b.plan_json -> '$.model' END
         )
         FROM runner_head_binding b
         JOIN runner_head_state s ON s.agent_id=b.agent_id
         JOIN runner_head_journal j ON j.agent_id=b.agent_id AND j.generation=COALESCE(s.baseline_applied,s.applied_ref)
         LEFT JOIN runner_head_plan p ON p.content_key=j.plan_key
         WHERE b.agent_id=?1 AND j.outcome IN ('accepted','unknown')
           AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=b.agent_id AND a.terminal_reason IS NOT NULL)",
        [agent_id],
        |row| row.get(0),
    ).optional()?.flatten();
    Ok(decode_plan_model(raw).map(encode_model))
}

fn decode_plan_model(raw: Option<String>) -> Option<ScoreModel> {
    raw.and_then(|raw| serde_json::from_str(&raw).ok())
        .as_ref()
        .and_then(ScoreModel::from_value)
}

fn encode_model(model: ScoreModel) -> String {
    serde_json::to_string(&model).expect("score model serializes")
}

#[cfg(test)]
#[path = "work_score_report_tests.rs"]
mod tests;
