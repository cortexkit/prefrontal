//! Synthesis results banked directly from a consult's finished panel.

use super::{
    err, strict_mismatch, AlfonsoCoreStore, ConsultStoreResult, FenceOutcome, SynthesisResultRecord,
};
use rusqlite::params;

pub(super) fn bank_pin_refused(
    store: &AlfonsoCoreStore,
    consult_id: &str,
    expected_epoch: i64,
    result_json: &str,
    now: i64,
) -> ConsultStoreResult<FenceOutcome<()>> {
    store
        .with_conn(|conn| {
            let changed = conn.execute(
                "INSERT OR IGNORE INTO synthesis_result
             (consult_id,attempt_id,result_json,mechanical,created_at)
             SELECT c.consult_id,?3,?4,1,?5 FROM consult c
              WHERE c.consult_id=?1 AND c.consult_kind='verdict'
                AND c.phase='synthesize' AND c.phase_epoch=?2
                AND NOT EXISTS (SELECT 1 FROM llm_attempt a WHERE a.consult_id=c.consult_id
                                 AND a.phase='synthesize' AND a.phase_epoch=c.phase_epoch)",
                params![
                    consult_id,
                    expected_epoch,
                    format!("pin-refused:{consult_id}"),
                    result_json,
                    now
                ],
            )?;
            Ok(if changed == 1 {
                FenceOutcome::Applied(())
            } else {
                FenceOutcome::Lost
            })
        })
        .map_err(err)
}

pub(super) fn record_passthrough(
    store: &AlfonsoCoreStore,
    consult_id: &str,
    expected_epoch: i64,
    member_attempt_id: &str,
    result_json: &str,
    now: i64,
) -> ConsultStoreResult<FenceOutcome<SynthesisResultRecord>> {
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let eligible: i64 = tx.query_row(
                "SELECT COUNT(*) FROM consult c
             JOIN llm_attempt a ON a.consult_id=c.consult_id
             JOIN member_verdict v ON v.attempt_id=a.attempt_id AND v.consult_id=c.consult_id
              WHERE c.consult_id=?1 AND c.consult_kind='verdict'
                AND c.phase='synthesize' AND c.phase_epoch=?2
               AND a.attempt_id=?3 AND a.phase='fanout'
               AND (a.state='replied' OR (a.state IN ('failed','dead')
                    AND v.round=a.round AND v.member_key=a.subject_key
                    AND CASE WHEN json_valid(v.verdict_json)
                        THEN json_extract(v.verdict_json,'$.verdict_status')='partial' END))",
                params![consult_id, expected_epoch, member_attempt_id],
                |row| row.get(0),
            )?;
            if eligible != 1 {
                return Ok(FenceOutcome::Lost);
            }
            tx.execute(
                "INSERT OR IGNORE INTO synthesis_result
             (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?2,?3,0,?4)",
                params![consult_id, member_attempt_id, result_json, now],
            )?;
            let stored = tx.query_row(
            "SELECT attempt_id,result_json,mechanical FROM synthesis_result WHERE consult_id=?1",
            params![consult_id],
            |row| {
                Ok(SynthesisResultRecord {
                    attempt_id: row.get(0)?,
                    result_json: row.get(1)?,
                    mechanical: row.get::<_, i64>(2)? != 0,
                })
            },
        )?;
            if stored.attempt_id != member_attempt_id
                || stored.result_json != result_json
                || stored.mechanical
            {
                strict_mismatch("synthesis_result", consult_id);
            }
            tx.commit()?;
            Ok(FenceOutcome::Applied(stored))
        })
        .map_err(err)
}
