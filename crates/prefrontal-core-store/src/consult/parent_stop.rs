//! What an attempt's row says once its consult has ended without it.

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
