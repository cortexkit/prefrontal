use rusqlite::params;

/// The follow-up CAS: terminal → running, HARD-SETTING the terminal fields to NULL (the
/// normal update_task_state is all COALESCE and CANNOT clear them) so no stale terminal
/// state leaks into the new run. row_version-guarded; requires session + unfinalized.
/// Returns whether the CAS won. Both the legacy follow-up claim and the inbox's
/// follow-up claim use it, so they cannot both move one terminal row.
pub(crate) fn follow_up_cas_tx(
    c: &rusqlite::Connection,
    background_task_id: &str,
    expected_row_version: i64,
    now: i64,
) -> rusqlite::Result<bool> {
    let changed = c.execute(
        "UPDATE manager_task SET
            task_state = 'running',
            status_snapshot = 'running',
            recovery_state = 'live',
            completed_at = NULL,
            terminal_reason = NULL,
            last_error = NULL,
            retain_until = NULL,
            memory_evicted_at = NULL,
            started_at = ?3,
            progress_json = CASE WHEN json_valid(progress_json)
                THEN json_remove(progress_json, '$.slot_prompt', '$.follow_up_failure', '$.runnerCauses',
                    '$.sessionErrorAutoResume.pendingRunnerFailure', '$.brocaProviderRetry.pending.runner_causes',
                    '$.brocaQuotaExhausted.runnerCauses')
                ELSE progress_json END,
            row_version = row_version + 1,
            time_updated = ?3
         WHERE background_task_id = ?1 AND row_version = ?2
            AND finalized_at IS NULL
           AND session_id IS NOT NULL AND session_id != ''",
        params![background_task_id, expected_row_version, now],
    )?;
    if changed != 0 {
        // A follow-up starts a new stall episode, including when the old run
        // ended before terminal transitions started clearing stall state.
        crate::owned_execution_stall::clear_task_stall(c, background_task_id)?;
        super::delivery_backfill::remove_candidate(c, background_task_id)?;
        crate::mason_report_retry::clear_accepted_submission(c, background_task_id, None)?;
    }
    Ok(changed != 0)
}

/// Undo an inbox follow-up claim whose run was never launched: put back the
/// fields [`follow_up_cas_tx`] changed, as they were before it. The write is
/// fenced on the row version the claim left, so a task that has moved on since
/// (a later terminal, a cancel, another run) is left alone. Returns whether
/// the task was restored.
pub(crate) fn restore_follow_up_tx(
    c: &rusqlite::Transaction<'_>,
    background_task_id: &str,
    claimed_row_version: i64,
    prior: &crate::inbox::FollowUpPriorTerminal,
    now: i64,
) -> rusqlite::Result<bool> {
    let changed = c.execute(
        "UPDATE manager_task SET
            task_state = ?3,
            status_snapshot = ?4,
            recovery_state = ?5,
            completed_at = ?6,
            terminal_reason = ?7,
            last_error = ?8,
            retain_until = ?9,
            memory_evicted_at = ?10,
            started_at = ?11,
            progress_json = ?12,
            row_version = row_version + 1,
            time_updated = ?13
         WHERE background_task_id = ?1 AND row_version = ?2 AND task_state = 'running'",
        params![
            background_task_id,
            claimed_row_version,
            prior.task_state,
            prior.status_snapshot,
            prior.recovery_state,
            prior.completed_at,
            prior.terminal_reason,
            prior.last_error,
            prior.retain_until,
            prior.memory_evicted_at,
            prior.started_at,
            prior.progress_json,
            now,
        ],
    )?;
    if changed == 0 {
        return Ok(false);
    }
    if prior.task_state.as_deref() == Some("completed") {
        super::delivery_backfill::refresh_candidate(c, background_task_id)?;
    }
    // The claim may have revived a removed worker scope; the restored terminal
    // state decides again whether the scope stays.
    crate::session_scope::refresh_closed_task_scope_tx(c, background_task_id, now)?;
    crate::entorhinal_session_sync::queue_ended_session_end_tx(c, background_task_id, now)?;
    super::attempt_finalization::finish_closed_attempt_tx(c, background_task_id, now)?;
    Ok(true)
}
