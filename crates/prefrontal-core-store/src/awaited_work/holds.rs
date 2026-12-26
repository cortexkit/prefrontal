use prefrontal_core::manager::{TaskCasOutcome, TaskStateUpdate};
use rusqlite::{params, Connection, Transaction, TransactionBehavior};

use crate::{manager::cas_outcome, AlfonsoCoreStore, CoreStoreError};

// An open row whose result is dropped no longer holds anything: its result may have arrived
// while the store was a newer copy of itself, and the owner was told to look for it.
//
// An unacknowledged result can hold even if the decision is newer: a synthetic
// completion decision can be newer than delivery without the worker taking a turn.
// Acknowledgement also cannot make an older decision safe to commit.
pub(crate) fn completion_hold_sql(task: &str, watermark: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM awaited_work
          WHERE owner_kind = 'worker' AND owner_id = {task}
            AND result_dropped_at_ms IS NULL
            AND (state = 'open' OR (state IN ('done', 'failed', 'lost')
                AND (result_consumed_at_ms IS NULL OR delivered_at_ms >= {watermark}))))"
    )
}

impl AlfonsoCoreStore {
    pub fn worker_completion_waits(&self, task_id: &str) -> Result<Vec<String>, CoreStoreError> {
        // SQLite's negative LIMIT leaves the show view's list unbounded.
        self.with_read(|conn| worker_completion_waits_conn(conn, task_id, -1))
    }

    pub fn worker_has_awaited_work_completion_hold(
        &self,
        task_id: &str,
        watermark: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("SELECT {}", completion_hold_sql("?1", "?2")),
                params![task_id, watermark],
                |row| row.get(0),
            )
        })
    }

    /// A permanently unavailable runner cannot consume a result. Release the
    /// hold only if the same transaction wins the completion claim.
    pub fn claim_completing_after_worker_runner_gone(
        &self,
        task_id: &str,
        update: &TaskStateUpdate,
        row_version: i64,
        watermark: i64,
        now: i64,
    ) -> Result<(TaskCasOutcome, Vec<String>), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let outcome = claim_completing_conn(
                &tx,
                task_id,
                update,
                row_version,
                watermark,
                now,
                false,
                true,
            )?;
            let dropped = if matches!(outcome, TaskCasOutcome::Applied { .. }) {
                let mut stmt = tx.prepare_cached(
                    "UPDATE awaited_work SET
                        state=CASE WHEN state='open' THEN 'session_ended' ELSE state END,
                        card_id=NULL,
                       ended_at_ms=COALESCE(ended_at_ms,?3), result_dropped_at_ms=?3,
                       delivered_at_ms=NULL, result_consumed_at_ms=NULL, sidekick_inline=0,
                       notice_inbox_id=NULL, progress_text=NULL, handed_progress_seq=NULL,
                       handed_progress_text=NULL, progress_notice_record_writer=NULL,
                       progress_notice_record_id=NULL, handed_progress_notice_record_writer=NULL,
                        handed_progress_notice_record_id=NULL, handed_progress_card_id=NULL
                     WHERE owner_kind='worker' AND owner_id=?1
                       AND (state='open' OR (state IN ('done','failed','lost')
                         AND result_dropped_at_ms IS NULL
                          AND (result_consumed_at_ms IS NULL OR delivered_at_ms>=?2)))
                     RETURNING module_id || ':' || work_key",
                )?;
                let rows = stmt.query_map(params![task_id, watermark, now], |row| row.get(0))?;
                rows.collect::<rusqlite::Result<Vec<String>>>()?
            } else {
                Vec::new()
            };
            tx.commit()?;
            Ok((outcome, dropped))
        })
    }

    /// Whether the task has awaited work still open, or finished results not yet
    /// delivered. A proven submission can supersede results already stranded
    /// when its run began; the completion claim checks this again atomically.
    pub fn awaited_work_is_open_or_undelivered(
        &self,
        task_id: &str,
        submitted_run_start: Option<i64>,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM awaited_work
                  WHERE owner_kind='worker' AND owner_id=?1 AND
                    ((state='open' AND result_dropped_at_ms IS NULL)
                      OR ({UNDELIVERED_RESULT} AND NOT ({SUPERSEDED_RESULT}))))"
                ),
                params![task_id, stranded_cutoff(submitted_run_start)],
                |r| r.get(0),
            )
        })
    }

    pub fn has_supersedable_worker_results(
        &self,
        task_id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM awaited_work
                  WHERE owner_kind='worker' AND owner_id=?1
                    AND {UNDELIVERED_RESULT} AND {SUPERSEDED_RESULT})"
                ),
                params![task_id, stranded_cutoff(Some(now))],
                |r| r.get(0),
            )
        })
    }

    /// Supersede old results only if this same transaction claims completion.
    /// A new ask, in-flight inbox delivery or other hold rolls back the drop.
    pub fn claim_completing_after_worker_superseded_results(
        &self,
        task_id: &str,
        update: &TaskStateUpdate,
        row_version: i64,
        watermark: i64,
        run_start: i64,
        now: i64,
    ) -> Result<(TaskCasOutcome, Vec<String>), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let dropped = {
                let mut stmt = tx.prepare_cached(&format!(
                    "UPDATE awaited_work SET result_dropped_at_ms=?3
                     WHERE owner_kind='worker' AND owner_id=?1
                       AND {UNDELIVERED_RESULT} AND {SUPERSEDED_RESULT}
                     RETURNING module_id || ':' || work_key, notice_inbox_id",
                ))?;
                let rows = stmt.query_map(
                    params![task_id, stranded_cutoff(Some(run_start)), now],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                )?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let outcome = claim_completing_conn(
                &tx,
                task_id,
                update,
                row_version,
                watermark,
                now,
                false,
                false,
            )?;
            if matches!(outcome, TaskCasOutcome::Applied { .. }) {
                for (_, item) in &dropped {
                    if let Some(id) = item {
                        crate::inbox::retire_pending_notice_tx(&tx, id, now)?;
                    }
                }
                tx.commit()?;
                Ok((outcome, dropped.into_iter().map(|(key, _)| key).collect()))
            } else {
                Ok((outcome, Vec::new()))
            }
        })
    }

    /// Open work holds reminders indefinitely; a queued result only holds
    /// them during the delivery grace period following its termination.
    pub fn awaited_work_holds_reminders(
        &self,
        task_id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| reminders_held_conn(conn, task_id, now))
    }

    /// Starting or finishing awaited work interrupts an idle episode.
    pub fn awaited_work_idle_wait(
        &self,
        task_id: &str,
        now: i64,
    ) -> Result<(bool, Option<i64>), CoreStoreError> {
        self.with_read(|conn| {
            let held = reminders_held_conn(conn, task_id, now)?;
            let finished = conn.query_row(
                "SELECT max(COALESCE(delivered_at_ms,ended_at_ms)) FROM awaited_work
                 WHERE owner_kind='worker' AND owner_id=?1",
                [task_id],
                |r| r.get(0),
            )?;
            Ok((held, finished))
        })
    }
}

const RESULT_REMINDER_GRACE_MS: i64 = 10 * 60_000;
const UNDELIVERED_RESULT: &str = "state IN ('done', 'failed', 'lost')
    AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL";
// An unconfirmed send might already have delivered the result. Leave it to
// receipt reconciliation instead of treating it as an unsent notice.
const SUPERSEDED_RESULT: &str = "?2 IS NOT NULL AND ended_at_ms <= ?2
    AND NOT EXISTS (SELECT 1 FROM inbox_item i WHERE i.item_id=awaited_work.notice_inbox_id
      AND i.state IN ('in_flight','unconfirmed','landed'))";

fn stranded_cutoff(at: Option<i64>) -> Option<i64> {
    at.map(|at| at.saturating_sub(RESULT_REMINDER_GRACE_MS))
}

fn reminders_held_query(
    conn: &Connection,
    task_id: &str,
    cutoff: Option<i64>,
) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM awaited_work
          WHERE owner_kind = 'worker' AND owner_id = ?1
            AND ((state = 'open' AND result_dropped_at_ms IS NULL) OR ({UNDELIVERED_RESULT}
                AND (?2 IS NULL OR ended_at_ms > ?2))))"
        ),
        params![task_id, cutoff],
        |r| r.get(0),
    )
}

pub(crate) fn reminders_held_conn(
    conn: &Connection,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    reminders_held_query(
        conn,
        task_id,
        Some(now.saturating_sub(RESULT_REMINDER_GRACE_MS)),
    )
}

pub(crate) fn stranded_worker_results_conn(
    conn: &Connection,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT module_id || ':' || work_key FROM awaited_work
         WHERE owner_kind = 'worker' AND owner_id = ?1 AND {UNDELIVERED_RESULT}
           AND ended_at_ms <= ?2 ORDER BY ended_at_ms, module_id, work_key LIMIT 5"
    ))?;
    let rows = stmt.query_map(
        params![task_id, now.saturating_sub(RESULT_REMINDER_GRACE_MS)],
        |r| r.get(0),
    )?;
    rows.collect()
}

pub(crate) fn worker_completion_waits_conn(
    conn: &Connection,
    task_id: &str,
    limit: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT module_id || ':' || work_key || CASE
                    WHEN state='open' THEN ' (still running)'
                    WHEN delivered_at_ms IS NULL THEN ' (result not delivered to the worker)'
                    ELSE ' (waiting for the worker to read the result)' END
           FROM awaited_work WHERE owner_kind='worker' AND owner_id=+?1
             AND result_dropped_at_ms IS NULL
             AND (state='open' OR (state IN ('done','failed','lost')
               AND result_consumed_at_ms IS NULL))
           ORDER BY opened_at_ms, module_id, work_key LIMIT +?2",
    )?;
    let rows = stmt.query_map(params![task_id, limit], |row| row.get(0))?;
    rows.collect()
}

/// A parent ask or module open that commits before this statement can block
/// the claim even if an earlier read saw neither hold. A completed runner has
/// no call left to acknowledge a published ask answer; an unanswered ask still blocks.
pub(crate) fn claim_completing_conn(
    c: &Transaction<'_>,
    background_task_id: &str,
    update: &TaskStateUpdate,
    expected_row_version: i64,
    decision_watermark: i64,
    now: i64,
    published_blocks: bool,
    drop_awaited_results: bool,
) -> rusqlite::Result<TaskCasOutcome> {
    let hold = completion_hold_sql("?5", "?7");
    let changed = c
        .prepare_cached(&format!(
            "UPDATE manager_task SET
                task_state = COALESCE(?1, task_state),
                status_snapshot = COALESCE(?2, status_snapshot),
                completed_at = COALESCE(?3, completed_at),
                row_version = row_version + 1,
                time_updated = ?4
              WHERE background_task_id = ?5 AND row_version = ?6
                AND task_state IN ('running','starting') AND finalized_at IS NULL
                AND (?9 OR NOT {hold})
                AND NOT EXISTS(SELECT 1 FROM held_worker_ask h WHERE h.task_id=manager_task.background_task_id
                    AND (h.state='held' OR (?8 AND h.state='published')))
                AND NOT EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id=manager_task.background_task_id AND p.resumed_at IS NULL)
                AND NOT EXISTS (
                  SELECT 1 FROM ask_requests WHERE ask_requests.task_id = manager_task.background_task_id
                    -- Match AskStore's active and latest-resolved blocking parent asks.
                    -- Use the resolution event, not resolution_at (answer delivery).
                    AND blocking = 1 AND recipient_kind = 'parent_session'
                    AND ((answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL)
                         OR MAX(COALESCE(answered_at, 0), COALESCE(canceled_at, 0),
                                COALESCE(auto_proceeded_at, 0)) >= ?7)
                )"
        ))?
        .execute(params![
            update.task_state,
            update.status_snapshot,
            update.completed_at,
            now,
            background_task_id,
            expected_row_version,
            decision_watermark,
            published_blocks,
            drop_awaited_results,
        ])?;
    if changed == 1 {
        // The claim starts from a live row, so only a direct completed transition
        // can change its delivery backfill membership.
        if update.task_state.as_deref() == Some("completed") {
            crate::manager::delivery_backfill::refresh_candidate(c, background_task_id)?;
        }
        if crate::manager::attempt_finalization::is_ended(
            update
                .task_state
                .as_deref()
                .or(update.status_snapshot.as_deref()),
        ) {
            crate::manager::attempt_finalization::finish_closed_attempt_tx(
                c,
                background_task_id,
                now,
            )?;
        }
        crate::entorhinal_session_sync::queue_ended_session_end_tx(c, background_task_id, now)?;
    }
    cas_outcome(c, background_task_id, changed)
}
