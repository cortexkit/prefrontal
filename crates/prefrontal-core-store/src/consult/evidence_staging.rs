use super::{attempt_fence, err, get_attempt_conn, invariant, strict_mismatch};
use crate::AlfonsoCoreStore;
use prefrontal_core::consult::store::{ConsultStoreError, ConsultStoreResult};
use prefrontal_core::consult::types::{
    FenceOutcome, LlmAttemptState, StagedEvidenceRecord, WriteOnceOutcome,
};
use rusqlite::Row;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

pub(super) fn append(
    store: &AlfonsoCoreStore,
    attempt_id: &str,
    tool_call_key: &str,
    unit_json: &str,
    now: i64,
) -> ConsultStoreResult<FenceOutcome<WriteOnceOutcome<StagedEvidenceRecord>>> {
    if tool_call_key.is_empty() {
        return Err(ConsultStoreError(
            "staged evidence requires a substrate tool_call_key".into(),
        ));
    }
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let attempt = get_attempt_conn(&tx, attempt_id)?
                .ok_or_else(|| invariant("attempt does not exist"))?;
            let existing = tx
                .query_row(
                    "SELECT attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at
             FROM evidence_staging WHERE attempt_id=?1 AND tool_call_key=?2
             UNION ALL
             SELECT s.attempt_id,s.staging_seq,s.consult_id,s.unit_json,s.tool_call_key,s.created_at
             FROM evidence_staging_alias a JOIN evidence_staging s USING (attempt_id, staging_seq)
             WHERE a.attempt_id=?1 AND a.tool_call_key=?2",
                    params![attempt_id, tool_call_key],
                    staged_row,
                )
                .optional()?;
            if let Some(row) = existing {
                let outcome = if row.unit_json == unit_json {
                    WriteOnceOutcome::ExistingIdentical(row)
                } else {
                    strict_mismatch("evidence_staging", tool_call_key);
                    WriteOnceOutcome::ExistingMismatch(row)
                };
                return Ok(FenceOutcome::Applied(outcome));
            }
            if !matches!(
                attempt.state,
                LlmAttemptState::Sent | LlmAttemptState::Canceling
            ) || !attempt_fence(&tx, &attempt)?
            {
                return Ok(FenceOutcome::Lost);
            }
            let identical = tx
                .query_row(
                    "SELECT attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at
             FROM evidence_staging WHERE attempt_id=?1 AND unit_json=?2 AND retired_at IS NULL
             ORDER BY staging_seq LIMIT 1",
                    params![attempt_id, unit_json],
                    staged_row,
                )
                .optional()?;
            if let Some(row) = identical {
                // Each dispatch key stays write-once even when several keys share a unit.
                tx.execute(
                    "INSERT INTO evidence_staging_alias (attempt_id,tool_call_key,staging_seq)
                 VALUES (?1,?2,?3)",
                    params![attempt_id, tool_call_key, row.staging_seq],
                )?;
                tx.commit()?;
                return Ok(FenceOutcome::Applied(WriteOnceOutcome::ExistingIdentical(
                    row,
                )));
            }
            let next: i64 = tx.query_row(
                "SELECT COALESCE(MAX(staging_seq),0)+1 FROM evidence_staging WHERE attempt_id=?1",
                params![attempt_id],
                |row| row.get(0),
            )?;
            let row = tx.query_row(
                "INSERT INTO evidence_staging
             (attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at)
             VALUES (?1,?2,?3,?4,?5,?6)
             RETURNING attempt_id,staging_seq,consult_id,unit_json,tool_call_key,created_at",
                params![
                    attempt_id,
                    next,
                    attempt.consult_id,
                    unit_json,
                    tool_call_key,
                    now
                ],
                staged_row,
            )?;
            tx.commit()?;
            Ok(FenceOutcome::Applied(WriteOnceOutcome::Inserted(row)))
        })
        .map_err(err)
}

pub(super) fn has_ambiguous_tool_calls(
    conn: &Connection,
    attempt_id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM evidence_tool_call tc
         WHERE tc.attempt_id=?1 AND (
           tc.state='outcome_unknown' OR (
             tc.state='observed' AND NOT EXISTS (
               SELECT 1 FROM evidence_staging s
               WHERE s.attempt_id=tc.attempt_id
                 AND s.tool_call_key=tc.tool_call_key AND s.retired_at IS NULL
             ) AND NOT EXISTS (
               SELECT 1 FROM evidence_staging_alias a JOIN evidence_staging s USING (attempt_id, staging_seq)
               WHERE a.attempt_id=tc.attempt_id
                 AND a.tool_call_key=tc.tool_call_key AND s.retired_at IS NULL
             )
           )
         ))",
        params![attempt_id],
        |row| row.get(0),
    )
}

#[cfg(test)]
mod tests {}

pub(super) fn staged_row(row: &Row<'_>) -> rusqlite::Result<StagedEvidenceRecord> {
    Ok(StagedEvidenceRecord {
        attempt_id: row.get("attempt_id")?,
        staging_seq: row.get("staging_seq")?,
        consult_id: row.get("consult_id")?,
        unit_json: row.get("unit_json")?,
        tool_call_key: row.get("tool_call_key")?,
        created_at: row.get("created_at")?,
    })
}

pub(super) fn unit_matches_existing(
    candidate_json: &str,
    stored_json: &str,
    unit_id: &str,
) -> bool {
    let Ok(mut candidate) = serde_json::from_str::<Value>(candidate_json) else {
        return false;
    };
    if let Some(object) = candidate.as_object_mut() {
        object.insert("id".into(), Value::String(unit_id.to_string()));
    }
    serde_json::from_str::<Value>(stored_json).is_ok_and(|stored| candidate == stored)
}
