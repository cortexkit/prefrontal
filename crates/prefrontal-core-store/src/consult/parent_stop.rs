//! What an attempt's row says once its consult has ended without it, and which runs are then
//! still owed a stop.

use super::*;

/// The code goes on top because the sweep that stops the attempt's run finds the row by it;
/// an earlier error stays readable under `cause`. A cancellation that had already begun may
/// have run out of time without the runner's confirmation, so its deadline is cleared and
/// the sweep looks once more. A stop that was confirmed is saved in the row's context, and
/// looking again then sends nothing.
pub(super) const SETTLE_SQL: &str = "UPDATE llm_attempt SET state='canceled',
      error_json=CASE WHEN error_json IS NULL THEN json_object('code','parent_terminal')
        ELSE json_object('code','parent_terminal','cause',json(
          CASE WHEN json_valid(error_json) THEN error_json ELSE json_quote(error_json) END)) END,
      settled_at=?2,next_action_at=?2,cancel_grace_at=NULL
    WHERE attempt_id=?1 AND state='canceling'";

/// Attempts whose consult ended or moved on while their run was under way. An attempt that was
/// never sent has no run to stop.
pub(crate) const PARENT_TERMINAL_CANCEL_SUFFIX: &str = "INDEXED BY llm_attempt_parent_cancel_idx
    WHERE cancel_grace_at IS NULL AND settled_at>=?1
      AND ((state='canceled' AND sent_at IS NOT NULL
            AND json_extract(error_json,'$.code') IN ('parent_terminal','parent_parked'))
        OR (state='superseded' AND json_extract(error_json,'$.phase_advanced')=1))
      AND (sent_at IS NOT NULL
        OR CASE WHEN json_valid(registry_context_json)
                THEN json_extract(registry_context_json,'$.brocaSend.sendId')=send_id END)
    ORDER BY settled_at, attempt_id LIMIT ?2";

/// Canceled attempts whose send was written down but never acknowledged. The runner may have
/// it all the same. An attempt that was never sent has no such note.
///
/// `llm_attempt_parent_cancel_idx` holds only acknowledged sends. Taking these in would mean
/// building it anew, which reads every row of this table whole, seconds long, at a start. The
/// index used here has the failed and canceled attempts by time, so only the sweep's window
/// is read.
pub(crate) const UNACKNOWLEDGED_SUFFIX: &str = "INDEXED BY llm_attempt_seat_failure_settled_idx
    WHERE state IN ('failed', 'superseded', 'canceled', 'dead')
      AND COALESCE(settled_at, created_at)>=?1
      AND state='canceled' AND sent_at IS NULL AND cancel_grace_at IS NULL
      AND CASE WHEN json_valid(error_json)
               THEN json_extract(error_json,'$.code') END IN ('parent_terminal','parent_parked')
      AND CASE WHEN json_valid(registry_context_json)
               THEN json_extract(registry_context_json,'$.brocaSend.sendId')=send_id END
    ORDER BY COALESCE(settled_at, created_at), attempt_id LIMIT ?2";

/// The runs to stop because their consult ended or moved on, oldest first.
pub(super) fn owed(
    conn: &Connection,
    settled_since: i64,
    limit: usize,
) -> rusqlite::Result<Vec<LlmAttemptRecord>> {
    let mut owed = Vec::new();
    for suffix in [PARENT_TERMINAL_CANCEL_SUFFIX, UNACKNOWLEDGED_SUFFIX] {
        let mut statement = conn.prepare_cached(&format!("{SELECT_ATTEMPT_LEAN} {suffix}"))?;
        let rows = statement.query_map(
            params![settled_since, i64::try_from(limit).unwrap_or(i64::MAX)],
            row_to_attempt_lean,
        )?;
        for row in rows {
            owed.push(row?);
        }
    }
    owed.sort_by(|left, right| {
        (left.settled_at, &left.attempt_id).cmp(&(right.settled_at, &right.attempt_id))
    });
    owed.truncate(limit);
    Ok(owed)
}
