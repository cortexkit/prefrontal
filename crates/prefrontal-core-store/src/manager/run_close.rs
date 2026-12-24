use crate::AlfonsoCoreStore;
use prefrontal_core::manager::store::{
    FinalizeDisposition, FinalizeLatchOutcome, FinalizeLatchResult, ManagerStoreError,
    TaskStateUpdate,
};
use rusqlite::{Connection, OptionalExtension, Transaction};

pub(super) fn settle_finished_task_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> rusqlite::Result<Option<crate::inbox::TargetTerminalCounts>> {
    // Resumable completions do not retire their inbox, but the finished run
    // still has no tool in flight.
    crate::owned_execution_stall::clear_finished_task_tool_wait(tx, task, now)?;
    crate::owned_execution_stall::settle_finished_task_stall(tx, task, now)?;
    crate::inbox::apply_target_terminal_tx(tx, task, now)
}

pub(super) fn settle_task_state_update_tx(
    tx: &Transaction<'_>,
    task: &str,
    update: &TaskStateUpdate,
    now: i64,
) -> rusqlite::Result<Option<crate::inbox::TargetTerminalCounts>> {
    let finished = |state: Option<&str>| {
        matches!(
            state,
            Some("completed" | "error" | "cancelled" | "timeout" | "interrupt")
        )
    };
    let ended = update
        .task_state
        .as_deref()
        .or(update.status_snapshot.as_deref());
    if super::attempt_finalization::is_ended(ended) {
        if let Some(counts) = super::attempt_finalization::finish_closed_attempt_tx(tx, task, now)?
        {
            return Ok(counts);
        }
    }
    if update.finalized_at.is_some()
        || update.recovery_state.as_deref() == Some("terminal")
        || finished(ended)
    {
        crate::owned_execution_stall::clear_finished_task_tool_wait(tx, task, now)?;
        crate::owned_execution_stall::settle_finished_task_stall(tx, task, now)?;
    }
    if update.task_state.is_some() || update.finalized_at.is_some() {
        crate::inbox::apply_target_terminal_tx(tx, task, now)
    } else {
        Ok(None)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalWorkItemCloseOutcome {
    Closed,
    AlreadyClosed,
    TaskActive,
    RunChanged,
    NotStandalone,
}

#[derive(PartialEq, Eq)]
pub(super) enum TerminalRun {
    Reviewed,
    Changed,
    NotTerminal,
}

impl AlfonsoCoreStore {
    /// Finalize only the run represented by the record the caller reviewed.
    pub fn mark_reviewed_run_finalized(
        &self,
        task_id: &str,
        disposition: FinalizeDisposition,
        now: i64,
        reviewed_started_at: Option<i64>,
    ) -> Result<FinalizeLatchResult, ManagerStoreError> {
        self.mark_finalized_if_terminal_inner(task_id, disposition, now, Some(reviewed_started_at))
    }
}

pub(super) fn terminal_run(
    connection: &Connection,
    task_id: &str,
    reviewed_started_at: Option<i64>,
) -> rusqlite::Result<TerminalRun> {
    let task: Option<(bool, Option<i64>)> = connection
        .query_row(
            "SELECT COALESCE(task_state,status_snapshot) IN
                 ('completed','error','cancelled','interrupt'), started_at
             FROM manager_task WHERE background_task_id=?1",
            [task_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    Ok(match task {
        Some((true, started_at)) if started_at == reviewed_started_at => TerminalRun::Reviewed,
        Some((true, _)) => TerminalRun::Changed,
        _ => TerminalRun::NotTerminal,
    })
}

pub(super) fn changed_run(
    connection: &Connection,
    task_id: &str,
    reviewed_run: Option<Option<i64>>,
) -> rusqlite::Result<Option<FinalizeLatchResult>> {
    if let Some(started_at) = reviewed_run {
        if terminal_run(connection, task_id, started_at)? == TerminalRun::Changed {
            return Ok(Some(FinalizeLatchResult::new(
                FinalizeLatchOutcome::RunChanged,
            )));
        }
    }
    Ok(None)
}
