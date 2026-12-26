//! Canonical terminal usage compaction and validation.
//!
//! The summary is deliberately derived in the same transaction as the consult
//! phase CAS. This module contains no report-specific formulas: every consumer
//! reads the one `consult-usage-aggregation-v2` contract materialized here.
//!
//! A token component no attempt reported stays unknown (`None`), never a
//! measured zero; a present sum adds only reported values, so it is a lower
//! bound when some rows omitted that component.

use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::Value;

use prefrontal_core::consult::store::ConsultStoreError;

use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) const AGGREGATION_VERSION: &str = "consult-usage-aggregation-v2";
/// The v1 rule string, kept so historical summaries still validate their own
/// raw attempts for pruning (see [`aggregate_attempts_legacy_v1`]): v1
/// zero-filled absent or null fields instead of leaving them unknown.
/// Only newly materialized summaries are v2.
pub(crate) const AGGREGATION_VERSION_V1: &str = "consult-usage-aggregation-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultUsageSummary {
    pub consult_id: String,
    pub attempt_count: i64,
    pub total_elapsed_ms: i64,
    pub terminal_at: i64,
    pub aggregation_version: String,
    pub anomaly_rows: i64,
    pub models: Vec<ConsultUsageModel>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultUsageModel {
    pub model_key: String,
    pub calls: i64,
    pub unmeasured: i64,
    /// Each token component is the sum of the rows that reported it, or
    /// `None` when no row did. An absent or null provider field is unknown,
    /// never a measured zero, mirroring the llm-runner usage rule that an
    /// absent total means "not known".
    pub input_tokens: Option<i64>,
    pub cached_input: Option<i64>,
    pub cache_write: Option<i64>,
    pub output_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub retries_used: i64,
}

/// What is still known about the spend of a consult whose calls were deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeptConsultUsage {
    pub calls: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

#[derive(Default)]
struct ModelTotals {
    calls: i64,
    unmeasured: i64,
    input_tokens: Option<i64>,
    cached_input: Option<i64>,
    cache_write: Option<i64>,
    output_tokens: Option<i64>,
    reasoning_tokens: Option<i64>,
    retries_used: i64,
}

fn saturated_add(value: &mut i64, amount: i64) -> bool {
    let amount = amount.max(0);
    let overflowed = value.checked_add(amount).is_none();
    *value = value.saturating_add(amount);
    overflowed
}

fn json_nonnegative_i64(object: Option<&serde_json::Map<String, Value>>, key: &str) -> (i64, bool) {
    let Some(value) = object.and_then(|object| object.get(key)) else {
        return (0, false);
    };
    if value.is_null() {
        return (0, false);
    }
    match value {
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                if value < 0 {
                    (0, true)
                } else {
                    // The contract treats the saturation boundary as an
                    // anomalous provider value even though it fits in i64.
                    (value, value == i64::MAX)
                }
            } else if let Some(value) = number.as_u64() {
                (value.min(i64::MAX as u64) as i64, value > i64::MAX as u64)
            } else {
                (0, true)
            }
        }
        _ => (0, true),
    }
}

/// One provider-reported token component of a row's usage: `None` when the
/// row did not report it (the field is absent or null), which is unknown
/// rather than a measured zero. `invalid` marks a present-but-unusable value
/// (negative, fractional, out of range, or a wrong type), which taints the
/// row instead of adding to the sum. The saturation boundary keeps its old
/// meaning: a component that does not fit in i64 clamps the aggregate and
/// taints the row.
fn json_token_component(
    object: Option<&serde_json::Map<String, Value>>,
    key: &str,
) -> (Option<i64>, bool) {
    let Some(value) = object.and_then(|object| object.get(key)) else {
        return (None, false);
    };
    if value.is_null() {
        return (None, false);
    }
    match value {
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                if value < 0 {
                    (None, true)
                } else {
                    // The contract treats the saturation boundary as an
                    // anomalous provider value even though it fits in i64.
                    (Some(value), value == i64::MAX)
                }
            } else if let Some(value) = number.as_u64() {
                (
                    Some(value.min(i64::MAX as u64) as i64),
                    value > i64::MAX as u64,
                )
            } else {
                (None, true)
            }
        }
        _ => (None, true),
    }
}

fn json_token_component_alias(
    object: Option<&serde_json::Map<String, Value>>,
    key: &str,
    alias: &str,
) -> (Option<i64>, bool) {
    if object.is_some_and(|object| object.contains_key(key)) {
        return json_token_component(object, key);
    }
    json_token_component(object, alias)
}

fn aggregate_attempts(
    tx: &Connection,
    consult_id: &str,
    terminal_at: i64,
) -> rusqlite::Result<(i64, i64, i64, BTreeMap<String, ModelTotals>)> {
    aggregate_attempts_inner(tx, consult_id, terminal_at, false)
}

#[cfg(test)]
mod cache_write_split_tests {
    use super::*;

    #[test]
    fn cache_write_split_compact_consult_summary_preserves_totals() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/broca-cache-write-split-v1");
        for storage in ["legacy", "store"] {
            for (case, input, cache_write, output) in
                [("complete", 20, 100, 10), ("incomplete", 30, 130, 15)]
            {
                for surface in ["run.status.json", "run.result.json"] {
                    let mut summaries = Vec::new();
                    for phase in ["before", "after"] {
                        let raw =
                            std::fs::read(root.join(phase).join(storage).join(case).join(surface))
                                .unwrap();
                        let body: Value = serde_json::from_slice(&raw).unwrap();
                        let conn = Connection::open_in_memory().unwrap();
                        conn.execute_batch(
                            "CREATE TABLE llm_attempt (
                            consult_id TEXT, attempt_id TEXT, model_key TEXT,
                            usage_json TEXT, created_at INTEGER);",
                        )
                        .unwrap();
                        conn.execute("INSERT INTO llm_attempt VALUES ('consult', 'attempt', 'stub/claude-sonnet', ?1, 0)",
                            [body["usage"].to_string()]).unwrap();
                        let (attempts, elapsed, anomalies, models) =
                            aggregate_attempts(&conn, "consult", 1).unwrap();
                        assert_eq!((attempts, elapsed, anomalies), (1, 1, 0));
                        let models: Vec<_> = models
                            .into_iter()
                            .map(|(model_key, row)| ConsultUsageModel {
                                model_key,
                                calls: row.calls,
                                unmeasured: row.unmeasured,
                                input_tokens: row.input_tokens,
                                cached_input: row.cached_input,
                                cache_write: row.cache_write,
                                output_tokens: row.output_tokens,
                                reasoning_tokens: row.reasoning_tokens,
                                retries_used: row.retries_used,
                            })
                            .collect();
                        assert_eq!(models.len(), 1);
                        assert_eq!(models[0].calls, 1);
                        assert_eq!(models[0].unmeasured, 0);
                        assert_eq!(models[0].input_tokens, Some(input));
                        assert_eq!(models[0].cache_write, Some(cache_write));
                        assert_eq!(models[0].output_tokens, Some(output));
                        assert_eq!(models[0].cached_input, None);
                        assert_eq!(models[0].reasoning_tokens, None);
                        summaries.push(models);
                    }
                    assert_eq!(summaries[0], summaries[1], "{storage}/{case}/{surface}");
                }
            }
        }
    }
}

/// The v1 aggregation for validating historical summaries: identical except
/// that absent or null components zero-fill instead of staying unknown.
fn aggregate_attempts_legacy_v1(
    tx: &Connection,
    consult_id: &str,
    terminal_at: i64,
) -> rusqlite::Result<(i64, i64, i64, BTreeMap<String, ModelTotals>)> {
    aggregate_attempts_inner(tx, consult_id, terminal_at, true)
}

fn aggregate_attempts_inner(
    tx: &Connection,
    consult_id: &str,
    terminal_at: i64,
    zero_fill_absent: bool,
) -> rusqlite::Result<(i64, i64, i64, BTreeMap<String, ModelTotals>)> {
    let mut statement = tx.prepare(
        "SELECT model_key,usage_json,created_at
         FROM llm_attempt WHERE consult_id=?1 ORDER BY created_at,attempt_id",
    )?;
    let mut attempt_count = 0i64;
    let mut total_elapsed_ms = 0i64;
    let mut anomaly_rows = 0i64;
    let mut models = BTreeMap::<String, ModelTotals>::new();
    let rows = statement.query_map(params![consult_id], |row| {
        Ok((
            row.get::<_, Option<String>>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, i64>(2)?,
        ))
    })?;
    for row in rows {
        let (model_key, usage_json, created_at) = row?;
        attempt_count = attempt_count.saturating_add(1);
        let mut row_anomaly = false;
        let elapsed = terminal_at.checked_sub(created_at);
        match elapsed {
            Some(value) if value >= 0 => {
                if saturated_add(&mut total_elapsed_ms, value) {
                    row_anomaly = true;
                }
            }
            Some(_) => row_anomaly = true,
            None => {
                total_elapsed_ms = i64::MAX;
                row_anomaly = true;
            }
        }

        let usage = usage_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<Value>(json).ok());
        let object = usage.as_ref().and_then(Value::as_object);
        let key = model_key
            .filter(|key| !key.is_empty())
            .unwrap_or_else(|| "(unknown)".to_owned());
        let totals = models.entry(key).or_default();
        totals.calls = totals.calls.saturating_add(1);
        let mut usage_invalid = usage_json.is_some() && usage.is_none();
        for (field, target) in [
            ("input_tokens", &mut totals.input_tokens),
            ("cached_input", &mut totals.cached_input),
            ("cache_write", &mut totals.cache_write),
            ("output_tokens", &mut totals.output_tokens),
            ("reasoning_tokens", &mut totals.reasoning_tokens),
        ] {
            let (value, invalid) = match field {
                "cached_input" => json_token_component_alias(object, field, "cached_input_tokens"),
                "cache_write" => json_token_component_alias(object, field, "cache_write_tokens"),
                _ => json_token_component(object, field),
            };
            // The v1 rule zero-filled absent components; v2 leaves them
            // unknown. Present-but-invalid values taint the row under both.
            let value = match (value, invalid) {
                (None, false) if zero_fill_absent => Some(0),
                (value, _) => value,
            };
            if invalid {
                usage_invalid = true;
                row_anomaly = true;
            }
            // An unreported component leaves the aggregate unknown; only
            // reported values add, so a present sum is the sum of what the
            // provider reported for that component.
            if invalid && value == Some(i64::MAX) {
                *target = Some(i64::MAX);
            } else if let Some(amount) = value {
                match target {
                    None => *target = Some(amount),
                    Some(slot) => {
                        if saturated_add(slot, amount) {
                            row_anomaly = true;
                        }
                    }
                }
            }
        }
        let (retries_used, retries_invalid) = json_nonnegative_i64(object, "retries_used");
        if retries_invalid {
            usage_invalid = true;
            row_anomaly = true;
        } else if saturated_add(&mut totals.retries_used, retries_used) {
            row_anomaly = true;
        }
        if usage_json.is_none() || usage_invalid {
            totals.unmeasured = totals.unmeasured.saturating_add(1);
        }
        if row_anomaly {
            anomaly_rows = anomaly_rows.saturating_add(1);
        }
    }
    Ok((attempt_count, total_elapsed_ms, anomaly_rows, models))
}

/// Whether the owner re-armed a slice of this campaign at or after `closed_at`.
/// Only a partial close can be reopened that way, and the reopened campaign ends
/// a second time under the same id.
fn campaign_rearmed_since(
    conn: &Connection,
    campaign_id: &str,
    closed_at: i64,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM work_items item
           JOIN work_rearm_saga rearm ON rearm.item_id=item.id
          WHERE item.campaign_id=?1 AND rearm.rearm_at>=?2)",
        params![campaign_id, closed_at],
        |row| row.get(0),
    )
}

pub(crate) fn materialize_terminal_usage(
    tx: &Transaction<'_>,
    consult_id: &str,
    terminal_phase: &str,
    terminal_reason: &str,
    terminal_at: i64,
) -> rusqlite::Result<()> {
    if !matches!(terminal_phase, "done" | "failed" | "superseded")
        || terminal_reason.trim().is_empty()
    {
        return Err(rusqlite::Error::InvalidParameterName(
            "invalid terminal proof".to_owned(),
        ));
    }
    let existing_version = tx
        .query_row(
            "SELECT aggregation_version FROM consult_usage_summary WHERE consult_id=?1",
            params![consult_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    // A historical summary revalidates under the rule it was computed with
    // (v1 zero-filled absent fields); only summaries written now are v2.
    if let Some(version) = &existing_version {
        if version != AGGREGATION_VERSION && version != AGGREGATION_VERSION_V1 {
            return Err(rusqlite::Error::InvalidParameterName(
                "complete usage summary has an unsupported version".to_owned(),
            ));
        }
    }
    let (attempt_count, total_elapsed_ms, anomaly_rows, models) =
        if existing_version.as_deref() == Some(AGGREGATION_VERSION_V1) {
            aggregate_attempts_legacy_v1(tx, consult_id, terminal_at)?
        } else {
            aggregate_attempts(tx, consult_id, terminal_at)?
        };

    if let Some((phase, reason, existing_at)) = tx
        .query_row(
            "SELECT terminal_phase,terminal_reason,terminal_at
             FROM consult_terminal_tombstone WHERE consult_id=?1",
            params![consult_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?
    {
        if phase != terminal_phase || reason != terminal_reason || existing_at != terminal_at {
            if phase == "done"
                && reason == "partial"
                && campaign_rearmed_since(tx, consult_id, existing_at)?
            {
                // The first proof and its usage stay as they were written: its raw
                // attempts may be gone already. The live campaign row holds the new
                // outcome and its time.
                return Ok(());
            }
            return Err(rusqlite::Error::InvalidParameterName(
                "terminal proof differs from durable tombstone".to_owned(),
            ));
        }
    } else {
        tx.execute(
            "INSERT INTO consult_terminal_tombstone
             (consult_id,terminal_phase,terminal_reason,terminal_at,created_at)
             VALUES (?1,?2,?3,?4,?4)",
            params![consult_id, terminal_phase, terminal_reason, terminal_at],
        )?;
    }

    if let Some(version) = existing_version {
        if version != AGGREGATION_VERSION && version != AGGREGATION_VERSION_V1 {
            return Err(rusqlite::Error::InvalidParameterName(
                "complete usage summary has an unsupported version".to_owned(),
            ));
        }
        let stored = load_summary_tx(tx, consult_id)?.ok_or_else(|| {
            rusqlite::Error::InvalidParameterName("usage summary header is incomplete".to_owned())
        })?;
        let expected = summary_from_parts(
            consult_id,
            attempt_count,
            total_elapsed_ms,
            terminal_at,
            anomaly_rows,
            models,
            &version,
        );
        if stored != expected {
            return Err(rusqlite::Error::InvalidParameterName(
                "complete usage summary differs from canonical aggregation".to_owned(),
            ));
        }
        return Ok(());
    }

    tx.execute(
        "INSERT INTO consult_usage_summary
         (consult_id,attempt_count,total_elapsed_ms,terminal_at,aggregation_version,anomaly_rows)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            consult_id,
            attempt_count,
            total_elapsed_ms,
            terminal_at,
            AGGREGATION_VERSION,
            anomaly_rows
        ],
    )?;
    for (model_key, totals) in models {
        tx.execute(
            "INSERT INTO consult_usage_model
                 (consult_id,model_key,calls,unmeasured,input_tokens,cached_input,cache_write,output_tokens,
               reasoning_tokens,retries_used)
              VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                consult_id,
                 model_key,
                 totals.calls,
                 totals.unmeasured,
                 totals.input_tokens,
                 totals.cached_input,
                 totals.cache_write,
                 totals.output_tokens,
                 totals.reasoning_tokens,
                 totals.retries_used
            ],
        )?;
    }
    Ok(())
}

fn summary_from_parts(
    consult_id: &str,
    attempt_count: i64,
    total_elapsed_ms: i64,
    terminal_at: i64,
    anomaly_rows: i64,
    models: BTreeMap<String, ModelTotals>,
    aggregation_version: &str,
) -> ConsultUsageSummary {
    ConsultUsageSummary {
        consult_id: consult_id.to_owned(),
        attempt_count,
        total_elapsed_ms,
        terminal_at,
        aggregation_version: aggregation_version.to_owned(),
        anomaly_rows,
        models: models
            .into_iter()
            .map(|(model_key, totals)| ConsultUsageModel {
                model_key,
                calls: totals.calls,
                unmeasured: totals.unmeasured,
                input_tokens: totals.input_tokens,
                cached_input: totals.cached_input,
                cache_write: totals.cache_write,
                output_tokens: totals.output_tokens,
                reasoning_tokens: totals.reasoning_tokens,
                retries_used: totals.retries_used,
            })
            .collect(),
    }
}

pub(crate) fn load_summary_tx(
    tx: &Connection,
    consult_id: &str,
) -> rusqlite::Result<Option<ConsultUsageSummary>> {
    let Some((attempt_count, total_elapsed_ms, terminal_at, aggregation_version, anomaly_rows)) =
        tx.query_row(
            "SELECT attempt_count,total_elapsed_ms,terminal_at,aggregation_version,anomaly_rows
             FROM consult_usage_summary WHERE consult_id=?1",
            params![consult_id],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            },
        )
        .optional()?
    else {
        return Ok(None);
    };
    let mut statement = tx.prepare(
        "SELECT model_key,calls,unmeasured,input_tokens,cached_input,cache_write,output_tokens,
                 reasoning_tokens,retries_used
          FROM consult_usage_model WHERE consult_id=?1 ORDER BY model_key",
    )?;
    let models = statement
        .query_map(params![consult_id], |row| {
            Ok(ConsultUsageModel {
                model_key: row.get(0)?,
                calls: row.get(1)?,
                unmeasured: row.get(2)?,
                input_tokens: row.get(3)?,
                cached_input: row.get(4)?,
                cache_write: row.get(5)?,
                output_tokens: row.get(6)?,
                reasoning_tokens: row.get(7)?,
                retries_used: row.get(8)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some(ConsultUsageSummary {
        consult_id: consult_id.to_owned(),
        attempt_count,
        total_elapsed_ms,
        terminal_at,
        aggregation_version,
        anomaly_rows,
        models,
    }))
}

/// Validate within the caller's snapshot, including a pooled read transaction.
pub(crate) fn summary_valid_tx(tx: &Connection, consult_id: &str) -> rusqlite::Result<bool> {
    let Some((phase, reason, terminal_at)) = tx
        .query_row(
            "SELECT terminal_phase,terminal_reason,terminal_at
             FROM consult_terminal_tombstone WHERE consult_id=?1",
            params![consult_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?
    else {
        return Ok(false);
    };
    let Some(stored) = load_summary_tx(tx, consult_id)? else {
        return Ok(false);
    };
    if (stored.aggregation_version != AGGREGATION_VERSION
        && stored.aggregation_version != AGGREGATION_VERSION_V1)
        || stored.terminal_at != terminal_at
    {
        return Ok(false);
    }
    if !matches!(phase.as_str(), "done" | "failed" | "superseded") || reason.is_empty() {
        return Ok(false);
    }
    let raw_count: i64 = tx.query_row(
        "SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1",
        params![consult_id],
        |row| row.get(0),
    )?;
    if raw_count == 0 {
        // Raw attempts are intentionally deletable after validation. Once gone,
        // validate the retained proof structurally instead of recomputing it as
        // an incorrect zero-attempt summary.
        let Some(reconstructed_calls) = stored.models.iter().try_fold(0i64, |total, model| {
            if model.calls < 0
                || model.unmeasured < 0
                || model.input_tokens.is_some_and(|value| value < 0)
                || model.cached_input.is_some_and(|value| value < 0)
                || model.cache_write.is_some_and(|value| value < 0)
                || model.output_tokens.is_some_and(|value| value < 0)
                || model.reasoning_tokens.is_some_and(|value| value < 0)
                || model.retries_used < 0
            {
                return None;
            }
            total.checked_add(model.calls)
        }) else {
            return Ok(false);
        };
        return Ok(reconstructed_calls == stored.attempt_count);
    }
    // A historical summary recomputes under the rule it was stored with, so
    // existing v1 summaries keep proving (and pruning) their raw attempts.
    let (attempt_count, total_elapsed_ms, anomaly_rows, models) =
        if stored.aggregation_version == AGGREGATION_VERSION_V1 {
            aggregate_attempts_legacy_v1(tx, consult_id, terminal_at)?
        } else {
            aggregate_attempts(tx, consult_id, terminal_at)?
        };
    let expected = summary_from_parts(
        consult_id,
        attempt_count,
        total_elapsed_ms,
        terminal_at,
        anomaly_rows,
        models,
        &stored.aggregation_version,
    );
    Ok(stored == expected)
}

/// Terminal consults (live or tombstoned) that have no usage summary yet,
/// oldest terminal time first: (consult id, phase, reason, terminal time).
fn backfill_candidates(
    conn: &Connection,
    limit: usize,
) -> rusqlite::Result<Vec<(String, String, Option<String>, i64)>> {
    conn.prepare_cached(
        "SELECT c.consult_id,c.phase,c.terminal_reason,c.updated_at
         FROM consult c
         LEFT JOIN consult_usage_summary s ON s.consult_id=c.consult_id
          WHERE c.phase IN ('done','failed','superseded') AND s.consult_id IS NULL
         UNION ALL
         SELECT t.consult_id,t.terminal_phase,t.terminal_reason,t.terminal_at
         FROM consult_terminal_tombstone t
         LEFT JOIN consult c ON c.consult_id=t.consult_id
         LEFT JOIN consult_usage_summary s ON s.consult_id=t.consult_id
         WHERE c.consult_id IS NULL AND s.consult_id IS NULL
         ORDER BY 4,1 LIMIT +?1",
    )?
    .query_map(params![limit.max(1) as i64], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    })?
    .collect()
}

pub(crate) const BACKFILL_COMPLETE_SQL: &str =
    "SELECT complete FROM consult_usage_backfill WHERE singleton=1";

fn backfill_complete(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(BACKFILL_COMPLETE_SQL, [], |row| row.get(0))
}

/// Call when recording terminal consult proof without a usage summary, in the
/// same transaction as the proof, so that later backfill can finish the summary.
pub(crate) fn rearm_terminal_usage_backfill(
    tx: &Transaction<'_>,
    consult_id: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE consult_usage_backfill SET complete=0 WHERE singleton=1 AND complete=1
           AND NOT EXISTS (SELECT 1 FROM consult_usage_summary WHERE consult_id=?1)
           AND EXISTS (
             SELECT 1 FROM consult WHERE consult_id=?1 AND phase IN ('done','failed','superseded')
             UNION ALL
             SELECT 1 FROM consult_terminal_tombstone WHERE consult_id=?1
               AND NOT EXISTS (SELECT 1 FROM consult WHERE consult_id=?1)
           )",
        [consult_id],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn get_consult_usage_summary(
        &self,
        consult_id: &str,
    ) -> Result<Option<ConsultUsageSummary>, ConsultStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let summary = load_summary_tx(&tx, consult_id)?;
            tx.commit()?;
            Ok(summary)
        })
        .map_err(|error| ConsultStoreError(error.to_string()))
    }

    pub fn validate_consult_usage_summary(
        &self,
        consult_id: &str,
    ) -> Result<bool, ConsultStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let valid = summary_valid_tx(&tx, consult_id)?;
            tx.commit()?;
            Ok(valid)
        })
        .map_err(|error| ConsultStoreError(error.to_string()))
    }

    /// The usage of a consult whose model calls were deleted: the kept summary
    /// plus the calls that came after it. `None` while the calls are stored, and
    /// for a consult that never made one.
    pub fn kept_consult_usage(
        &self,
        consult_id: &str,
    ) -> Result<Option<KeptConsultUsage>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(summary) = load_summary_tx(conn, consult_id)? else {
                return Ok(None);
            };
            let (sealed, later) = conn.query_row(
                "SELECT COALESCE(SUM(created_at<=?2),0),
                        COALESCE(SUM(created_at>?2),0),
                        MAX(0,COALESCE(SUM(CASE WHEN created_at>?2 AND json_valid(usage_json)
                          THEN CAST(json_extract(usage_json,'$.input_tokens') AS INTEGER) END),0)),
                        MAX(0,COALESCE(SUM(CASE WHEN created_at>?2 AND json_valid(usage_json)
                          THEN CAST(json_extract(usage_json,'$.output_tokens') AS INTEGER) END),0))
                 FROM llm_attempt WHERE consult_id=?1",
                params![consult_id, summary.terminal_at],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        KeptConsultUsage {
                            calls: crate::sql_int::get(row, 1)?,
                            input_tokens: crate::sql_int::get(row, 2)?,
                            output_tokens: crate::sql_int::get(row, 3)?,
                        },
                    ))
                },
            )?;
            // Retention deletes all calls of a consult in one step.
            if sealed > 0 || summary.attempt_count == 0 {
                return Ok(None);
            }
            let sum = |pick: fn(&ConsultUsageModel) -> Option<i64>| {
                summary
                    .models
                    .iter()
                    .filter_map(pick)
                    .fold(0u64, |total, tokens| {
                        total.saturating_add(tokens.max(0) as u64)
                    })
            };
            Ok(Some(KeptConsultUsage {
                calls: later
                    .calls
                    .saturating_add(summary.attempt_count.max(0) as u64),
                input_tokens: later
                    .input_tokens
                    .saturating_add(sum(|model| model.input_tokens)),
                output_tokens: later
                    .output_tokens
                    .saturating_add(sum(|model| model.output_tokens)),
            }))
        })
    }

    /// Backfill at most `limit` legacy terminal consults in one transaction.
    /// Once `consult_usage_backfill.complete` is set, later calls read only
    /// the completion row and skip both consult histories.
    pub fn backfill_terminal_consult_usage(
        &self,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        if self
            .with_read(backfill_complete)
            .map_err(|error| ConsultStoreError(error.to_string()))?
        {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            // Another backfill call may have set completion before we acquired the writer.
            if backfill_complete(&tx)? {
                return Ok(0);
            }
            let rows = backfill_candidates(&tx, limit)?;
            for (consult_id, phase, reason, terminal_at) in &rows {
                materialize_terminal_usage(
                    &tx,
                    consult_id,
                    phase,
                    reason.as_deref().unwrap_or("legacy_terminal"),
                    *terminal_at,
                )?;
            }
            if rows.len() < limit.max(1) {
                tx.execute(
                    "UPDATE consult_usage_backfill SET complete=1 WHERE singleton=1",
                    [],
                )?;
            }
            tx.commit()?;
            Ok(rows.len())
        })
        .map_err(|error| ConsultStoreError(error.to_string()))
    }
}

#[cfg(test)]
mod backfill_tests;
