use super::{
    err, review_execution_conn, row_to_score_correction, AlfonsoCoreStore, SettlementCorrector,
};
use crate::now_ms;
use prefrontal_core::work_graph::{
    store::WorkGraphStoreError,
    types::{RescoreWorkItemInput, WorkScoreCorrection},
};
use rusqlite::{params, OptionalExtension};

pub(super) fn rescore_work_item(
    store: &AlfonsoCoreStore,
    input: &RescoreWorkItemInput,
) -> Result<WorkScoreCorrection, WorkGraphStoreError> {
    if !(0..=100).contains(&input.score)
        || input.notes.trim().is_empty()
        || input.caller_session_id.trim().is_empty()
        || input.idempotency_key.trim().is_empty()
    {
        return Err(WorkGraphStoreError(
            "rescore_refused: score 0-100, notes, caller and idempotency_key are required".into(),
        ));
    }
    store.with_conn(|connection| {
        let tx = crate::board_generations::transaction(connection)?;
        let status: String = tx.query_row(
            "SELECT status FROM work_items WHERE id=?1", [&input.item_id], |row| row.get(0),
        )?;
        if status != "done" {
            return Err(rusqlite::Error::InvalidParameterName("rescore_refused: item is not settled".into()));
        }
        let task_id = review_execution_conn(&tx, &input.item_id, None)?
            .ok_or_else(|| rusqlite::Error::InvalidParameterName("rescore_refused: no scored settlement".into()))?;
        let evaluation: Option<(String, Option<i64>)> = tx.query_row(
            "SELECT outcome,work_quality FROM manager_task_evaluation WHERE background_task_id=?1",
            [&task_id], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        let Some((outcome, Some(old_score))) = evaluation else {
            return Err(rusqlite::Error::InvalidParameterName("rescore_refused: no scored settlement".into()));
        };
        if outcome != "finalized" {
            return Err(rusqlite::Error::InvalidParameterName("rescore_refused: rejected or discarded delivery".into()));
        }
        if !SettlementCorrector::for_session(&tx, &input.caller_session_id)?.owns(&tx, &input.item_id)? {
            return Err(rusqlite::Error::InvalidParameterName("rescore_refused: not_owner".into()));
        }
        if let Some(record) = tx.query_row(
            "SELECT correction_id,item_id,background_task_id,old_score,new_score,reason,corrected_by,corrected_at FROM work_score_correction WHERE idempotency_key=?1",
            [&input.idempotency_key], row_to_score_correction,
        ).optional()? {
            if record.item_id != input.item_id || record.new_score != input.score
                || record.reason != input.notes || record.corrected_by != input.caller_session_id
            {
                return Err(rusqlite::Error::InvalidParameterName("rescore_refused: idempotency key reused with different correction".into()));
            }
            return Ok(record);
        }
        let now = now_ms();
        tx.execute(
            "INSERT INTO work_score_correction (idempotency_key,item_id,background_task_id,old_score,new_score,reason,corrected_by,corrected_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![input.idempotency_key,input.item_id,task_id,old_score,input.score,input.notes,input.caller_session_id,now],
        )?;
        let correction_id = tx.last_insert_rowid();
        // Preserve the first review's notes, evaluator and timestamp. Report
        // the current score under the model that issued the correction.
        let scorer = crate::work_score_report::scorer_binding(&tx, input.scorer_agent_id.as_deref())?;
        tx.execute("UPDATE manager_task_evaluation SET work_quality=?2,
                    scorer_agent_id=?3,scorer_model_json=?4,scorer_unresolved=?5
                    WHERE background_task_id=?1",
            params![task_id,input.score,input.scorer_agent_id,scorer,scorer.is_none()])?;
        let record = WorkScoreCorrection {
            correction_id, item_id: input.item_id.clone(), background_task_id: task_id,
            old_score, new_score: input.score, reason: input.notes.clone(),
            corrected_by: input.caller_session_id.clone(), corrected_at: now,
        };
        tx.commit()?;
        Ok(record)
    }).map_err(err)
}
