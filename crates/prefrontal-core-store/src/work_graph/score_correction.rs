use super::correction_outcome::{
    closure_result, correction_result, name_refusal, CorrectionError, Stop,
};
use super::{
    review_execution_conn, row_to_score_correction, AlfonsoCoreStore, SettlementCorrector,
};
use crate::now_ms;
use prefrontal_core::work_graph::types::{RescoreWorkItemInput, WorkScoreCorrection};
use rusqlite::{params, OptionalExtension};

/// Why a score can't be corrected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RescoreRefusal {
    /// The score is out of range, or the notes, caller or key are missing.
    Incomplete,
    UnknownItem,
    NotSettled,
    /// The item was settled without a score, so there is none to correct.
    NoScoredSettlement,
    /// The delivery was rejected or discarded instead of accepted.
    DeliveryNotAccepted,
    NotOwner,
    /// The idempotency key already belongs to a different correction.
    KeyReused,
    /// Several executions delivered, and none was selected. Holds the sentence
    /// that names them.
    AmbiguousDelivery(String),
}

impl std::fmt::Display for RescoreRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let reason = match self {
            Self::Incomplete => {
                "a score from 0 to 100, notes, the caller and an idempotency key are required."
            }
            Self::UnknownItem => "no work item has this id.",
            Self::NotSettled => "the item isn't settled yet. Give the score with settle or reject.",
            Self::NoScoredSettlement => {
                "the item was settled without a score, so there is none to correct."
            }
            Self::DeliveryNotAccepted => "the delivery was rejected or discarded.",
            Self::NotOwner => "only the Fonso that owns the item can do it.",
            Self::KeyReused => "this idempotency key already belongs to another correction.",
            Self::AmbiguousDelivery(text) => return f.write_str(text),
        };
        write!(f, "The score can't be corrected: {reason}")
    }
}

impl AlfonsoCoreStore {
    /// Correct the current evaluation while retaining the original review and an audit row.
    pub fn rescore_work_item(
        &self,
        input: &RescoreWorkItemInput,
    ) -> Result<WorkScoreCorrection, CorrectionError<RescoreRefusal>> {
        if !(0..=100).contains(&input.score)
            || input.notes.trim().is_empty()
            || input.caller_session_id.trim().is_empty()
            || input.idempotency_key.trim().is_empty()
        {
            return Err(CorrectionError::Refused(RescoreRefusal::Incomplete));
        }
        correction_result(self.with_conn(|connection| closure_result(rescore(connection, input))))
    }
}

/// Every return before the commit drops the transaction, which rolls it back.
fn rescore(
    connection: &rusqlite::Connection,
    input: &RescoreWorkItemInput,
) -> Result<WorkScoreCorrection, Stop<RescoreRefusal>> {
    let refused = |refusal| Err(Stop::Refused(refusal));
    let tx = crate::board_generations::transaction(connection)?;
    let status: Option<String> = tx
        .query_row(
            "SELECT status FROM work_items WHERE id=?1",
            [&input.item_id],
            |row| row.get(0),
        )
        .optional()?;
    match status.as_deref() {
        None => return refused(RescoreRefusal::UnknownItem),
        Some("done") => {}
        Some(_) => return refused(RescoreRefusal::NotSettled),
    }
    let Some(task_id) = name_refusal(
        review_execution_conn(&tx, &input.item_id, None),
        RescoreRefusal::AmbiguousDelivery,
    )?
    else {
        return refused(RescoreRefusal::NoScoredSettlement);
    };
    let evaluation: Option<(String, Option<i64>)> = tx
        .query_row(
            "SELECT outcome,work_quality FROM manager_task_evaluation WHERE background_task_id=?1",
            [&task_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((outcome, Some(old_score))) = evaluation else {
        return refused(RescoreRefusal::NoScoredSettlement);
    };
    if outcome != "finalized" {
        return refused(RescoreRefusal::DeliveryNotAccepted);
    }
    if !SettlementCorrector::for_session(&tx, &input.caller_session_id)?
        .owns(&tx, &input.item_id)?
    {
        return refused(RescoreRefusal::NotOwner);
    }
    if let Some(record) = tx
        .query_row(
            "SELECT correction_id,item_id,background_task_id,old_score,new_score,reason,corrected_by,corrected_at FROM work_score_correction WHERE idempotency_key=?1",
            [&input.idempotency_key],
            row_to_score_correction,
        )
        .optional()?
    {
        if record.item_id != input.item_id
            || record.new_score != input.score
            || record.reason != input.notes
            || record.corrected_by != input.caller_session_id
        {
            return refused(RescoreRefusal::KeyReused);
        }
        return Ok(record);
    }
    let now = now_ms();
    tx.execute(
        "INSERT INTO work_score_correction (idempotency_key,item_id,background_task_id,old_score,new_score,reason,corrected_by,corrected_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![input.idempotency_key, input.item_id, task_id, old_score, input.score, input.notes, input.caller_session_id, now],
    )?;
    let correction_id = tx.last_insert_rowid();
    // Preserve the first review's notes, evaluator and timestamp. Report
    // the current score under the model that issued the correction.
    let scorer = crate::work_score_report::scorer_binding(&tx, input.scorer_agent_id.as_deref())?;
    tx.execute(
        "UPDATE manager_task_evaluation SET work_quality=?2,
         scorer_agent_id=?3,scorer_model_json=?4,scorer_unresolved=?5
         WHERE background_task_id=?1",
        params![
            task_id,
            input.score,
            input.scorer_agent_id,
            scorer,
            scorer.is_none()
        ],
    )?;
    let record = WorkScoreCorrection {
        correction_id,
        item_id: input.item_id.clone(),
        background_task_id: task_id,
        old_score,
        new_score: input.score,
        reason: input.notes.clone(),
        corrected_by: input.caller_session_id.clone(),
        corrected_at: now,
    };
    tx.commit()?;
    Ok(record)
}
