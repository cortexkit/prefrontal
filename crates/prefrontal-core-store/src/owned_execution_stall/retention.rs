//! Retention for the owner-stall monitor's rows and the runner cleanup ledger.
//!
//! `owned_execution_runner` holds each runner session's current run and state,
//! and `owned_execution_seen_run` every run the session started, so that a late
//! event from an earlier run is not taken for a new one. The monitor reads them
//! only for a session that something still owns: a worker task, a sidekick lane
//! or request, a consult attempt or a runner head. Once none of those rows is
//! left (sidekick and consult retention delete theirs after thirty days),
//! nothing reads the session's rows again. This prune deletes them once the
//! session has also been quiet for [`ORPHAN_QUIET_MS`].
//!
//! A task's row is never deleted, so its session would keep these rows for
//! ever. They go [`ENDED_TASK_MS`] after the task ended and its last run
//! moved. A task that is started again is not ended, and its next end counts
//! anew. After that time no late event of an earlier run can still arrive. The
//! only other reader is the pass that deletes the stored texts of old tasks
//! (`payload_archive::expiry`). It keeps the texts of a task whose session ran
//! recently, and reads a missing row as no recent run.
//!
//! `owned_execution_tool_wait` holds the watchdog's observed in-flight tool for
//! a session. A finished task no longer needs it, even if a follow-up can start
//! a new run. Other session owners still keep the row.
//!
//! `owned_execution_movement` holds the last movement of each session and of
//! each task, sidekick request and consult, plus their wait and clock-reset
//! marks. The monitor reads a session's rows for an owned session, a task's
//! rows while the task is unfinalized or still has a stall or deadline row, and
//! a request's or consult's rows while that row exists. Rows past all of those
//! go once quiet for the same window.
//!
//! The stall scan clears a task's `wait:task` movement row only while the task
//! is live, so a task finalized during a runner wait keeps that row, and every
//! scan reads it. This prune also deletes the wait rows of finalized or missing
//! tasks.
//!
//! `runner_session_release` keeps every cleanup core asked a runner for. A
//! finished run cancel is read by nothing once the run's runner row has ended;
//! a finished `request_finished` session release is read only while its session
//! is owned (sidekick journal compaction and startup recovery). Both go once
//! finished for the quiet window. Probe and terminal-agent session releases are
//! kept: a replaced probe session's release is what stops it being adopted
//! again, and agent details reads a task session's release to say its
//! transcript is gone.
//!
//! Candidates are read on a reader first, so a pass with nothing to delete takes
//! no writer, and each writer transaction stops at the shared retention budget.

use std::sync::Mutex;
use std::time::Instant;

use rusqlite::{params, Connection};

use crate::retention_writer_budget::{apply_prefix_until, WRITE_BUDGET};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// How long an unowned session's rows are kept after its last movement. A
/// session whose owner row has not been committed yet is never taken for an
/// orphan.
const ORPHAN_QUIET_MS: i64 = 24 * 60 * 60 * 1000;

/// How long an ended task's session keeps its runner rows.
const ENDED_TASK_MS: i64 = 30 * 24 * 60 * 60 * 1000;

/// Rows one candidate read looks at, in key order after the cursor.
const SCAN_ROWS: i64 = 2048;

/// Candidate reads of one table in one pass. The next pass resumes after the
/// last row this one read.
const READS_PER_PASS: usize = 4;

/// Writer transactions one pass may take, over every table together.
const WRITES_PER_PASS: usize = 8;

/// Wait rows one candidate read returns.
const WAIT_BATCH: i64 = 256;

/// Once a sweep has read every row of its table, the next sweep of that table
/// starts this much later. New orphans appear only as owner rows age out of
/// their own retention.
const SWEEP_INTERVAL_MS: i64 = 60 * 60 * 1000;

/// True when no owner row names the runner session `$session`. Every owner
/// lookup is an indexed equality on the session. A request's own session counts
/// only for agent-owned requests, the only ones the stall monitor reads it for;
/// that also lets the lookup seek the partial `ask_sidekick_session_agent`
/// index. A module request's lanes are covered by `agent_sidekick_task_session`.
macro_rules! session_unowned {
    ($session:literal $(, $task_filter:expr)?) => {
        concat!(
            "NOT EXISTS (SELECT 1 FROM manager_task t WHERE t.session_id = ",
            $session,
            $($task_filter,)?
            ")
             AND NOT EXISTS (SELECT 1 FROM agent_sidekick_task_session s WHERE s.session_id = ",
            $session,
            ")
             AND NOT EXISTS (SELECT 1 FROM agent_sidekick_work w
                             WHERE w.session_id = ",
            $session,
            " AND w.agent_id != '')
             AND NOT EXISTS (SELECT 1 FROM llm_attempt a WHERE a.session_id = ",
            $session,
            ")
             AND NOT EXISTS (SELECT 1 FROM runner_head_binding h WHERE h.native_session = ",
            $session,
            ")"
        )
    };
}

/// True for a task `t` that ended. A paused task has not.
macro_rules! task_finished {
    () => {
        "(t.finalized_at IS NOT NULL OR t.recovery_state IS 'terminal'
           OR COALESCE(t.task_state, t.status_snapshot) IN ('completed','error','cancelled','timeout','interrupt'))"
    };
}

/// True for a runner row `r` whose last movement is before `?2` and that no
/// owner row names, or only tasks that ended before `?3`; then its last
/// movement must be before `?3` too.
macro_rules! unowned_and_quiet {
    () => {
        concat!(
            "max(r.moved_at_ms, COALESCE(r.ended_at_ms, r.moved_at_ms))
                 < CASE WHEN EXISTS (SELECT 1 FROM manager_task t WHERE t.session_id = r.session_id)
                        THEN ?3 ELSE ?2 END AND ",
            session_unowned!(
                "r.session_id",
                concat!(
                    " AND NOT (",
                    task_finished!(),
                    " AND COALESCE(t.completed_at, t.finalized_at, t.time_updated) < ?3)"
                )
            )
        )
    };
}

/// Up to `?4` runner rows after session `?1`, each with whether it can go.
const RUNNER_PAGE_SQL: &str = concat!(
    "SELECT r.session_id, ",
    unowned_and_quiet!(),
    " FROM owned_execution_runner r WHERE r.session_id > ?1 ORDER BY r.session_id LIMIT +?4"
);

/// Delete one candidate's runner row, checking again inside the writer.
const RUNNER_DELETE_SQL: &str = concat!(
    "DELETE FROM owned_execution_runner AS r WHERE r.session_id = ?1 AND ",
    unowned_and_quiet!()
);

const SEEN_RUN_DELETE_SQL: &str = "DELETE FROM owned_execution_seen_run WHERE session_id = ?1";

// Unlike the session's run history, a tool marker is not needed by a task once
// its run has finished.
macro_rules! tool_wait_unread {
    () => {
        session_unowned!("tw.session_id", concat!(" AND NOT ", task_finished!()))
    };
}

macro_rules! tool_wait_unread_and_quiet {
    () => {
        concat!(
            "max(COALESCE(tw.tool_in_flight_since_ms, 0),
                 COALESCE((SELECT max(r.moved_at_ms, COALESCE(r.ended_at_ms, r.moved_at_ms))
                            FROM owned_execution_runner r WHERE r.session_id = tw.session_id), 0),
                 COALESCE((SELECT m.moved_at_ms FROM owned_execution_movement m
                            WHERE m.kind = 'session' AND m.execution_id = tw.session_id), 0)) < ?2 AND ",
            tool_wait_unread!()
        )
    };
}

// Sweep tool waits by session key rather than only when deleting a runner row:
// some rows predate the sweep that removed their runner rows.
const TOOL_WAIT_PAGE_SQL: &str = concat!(
    "SELECT tw.session_id, ",
    tool_wait_unread_and_quiet!(),
    " FROM owned_execution_tool_wait tw WHERE tw.session_id > ?1 ORDER BY tw.session_id LIMIT +?3"
);

const TOOL_WAIT_DELETE_SQL: &str = concat!(
    "DELETE FROM owned_execution_tool_wait AS tw WHERE tw.session_id = ?1 AND ",
    tool_wait_unread_and_quiet!()
);

/// Clear the finished task's marker in the transaction that ends it. The
/// timestamp fence leaves a newer observation alone, and the ownership check
/// preserves a marker another execution can still read.
pub(crate) fn clear_finished_task_tool_wait(
    conn: &Connection,
    task: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        concat!(
            "DELETE FROM owned_execution_tool_wait AS tw
             WHERE tw.session_id = (SELECT t.session_id FROM manager_task t
                                   WHERE t.background_task_id = ?1 AND ",
            task_finished!(),
            ") AND COALESCE(tw.tool_in_flight_since_ms, 0) <= ?2 AND ",
            tool_wait_unread!()
        ),
        params![task, now],
    )?;
    Ok(())
}

pub(super) fn tool_wait_run_fence(
    conn: &Connection,
    session: &str,
    task_run: Option<(&str, Option<i64>)>,
) -> rusqlite::Result<(Option<String>, bool)> {
    let task = task_run.map(|(task, _)| task);
    let started_at = task_run.and_then(|(_, started_at)| started_at);
    conn.query_row(
        concat!(
            "SELECT (SELECT run_id FROM owned_execution_runner WHERE session_id = ?1),
                    EXISTS(SELECT 1 FROM manager_task t WHERE t.session_id = ?1 AND ",
            task_finished!(),
            ") OR (?2 IS NOT NULL AND NOT EXISTS(SELECT 1 FROM manager_task t
                  WHERE t.background_task_id = ?2 AND t.session_id = ?1 AND t.started_at IS ?3))"
        ),
        params![session, task, started_at],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
}

/// True when the stall monitor keeps no stall or deadline for `$kind` and the
/// movement row `m`'s execution. The monitor reads an ended execution's
/// movement only to settle such a row.
macro_rules! no_stall_state {
    ($kind:literal) => {
        concat!(
            "NOT EXISTS (SELECT 1 FROM owned_execution_stall st
                         WHERE st.kind = ",
            $kind,
            " AND st.execution_id = m.execution_id)
             AND NOT EXISTS (SELECT 1 FROM owned_execution_deadline d
                             WHERE d.kind = ",
            $kind,
            " AND d.execution_id = m.execution_id)"
        )
    };
}

/// True for a movement row `m` quiet since before `?3` that the stall monitor
/// can no longer read: a session nothing owns; a finalized or missing task; a
/// sidekick request or consult whose row retention deleted. `wait:task` rows go
/// through [`WAIT_DELETE_SQL`]; kinds the monitor does not read are kept.
macro_rules! movement_unread_and_quiet {
    () => {
        concat!(
            "m.moved_at_ms < ?3 AND CASE
               WHEN m.kind = 'session' THEN ",
            session_unowned!("m.execution_id"),
            "
               WHEN m.kind IN ('task', 'clock_reset:task') THEN
                    NOT EXISTS (SELECT 1 FROM manager_task t
                                WHERE t.background_task_id = m.execution_id AND t.finalized_at IS NULL)
                    AND ",
            no_stall_state!("'task'"),
            "
               WHEN m.kind IN ('sidekick', 'clock_reset:sidekick', 'wait:sidekick') THEN
                    NOT EXISTS (SELECT 1 FROM agent_sidekick_work w WHERE w.request_id = m.execution_id)
                    AND ",
            no_stall_state!("'sidekick'"),
            "
               WHEN m.kind IN ('consult', 'clock_reset:consult', 'wait:consult') THEN
                    NOT EXISTS (SELECT 1 FROM consult c WHERE c.consult_id = m.execution_id)
                    AND ",
            no_stall_state!("'consult'"),
            "
               ELSE 0 END"
        )
    };
}

/// Up to `?4` movement rows after key (`?1`, `?2`), each with whether it can go.
const MOVEMENT_PAGE_SQL: &str = concat!(
    "SELECT m.kind, m.execution_id, ",
    movement_unread_and_quiet!(),
    " FROM owned_execution_movement m WHERE (m.kind, m.execution_id) > (?1, ?2)
      ORDER BY m.kind, m.execution_id LIMIT +?4"
);

/// Delete one candidate movement row, checking again inside the writer.
const MOVEMENT_DELETE_SQL: &str = concat!(
    "DELETE FROM owned_execution_movement AS m WHERE m.kind = ?1 AND m.execution_id = ?2 AND ",
    movement_unread_and_quiet!()
);

/// True for a cleanup row `rel` finished before `?2` that nothing reads: a run
/// cancel whose run is no longer live on its runner row, or a
/// `request_finished` session release of a session nothing owns.
macro_rules! release_unread_and_quiet {
    () => {
        concat!(
            "rel.finished_at_ms IS NOT NULL AND rel.finished_at_ms < ?2 AND (
               (rel.run_id <> '' AND NOT EXISTS (SELECT 1 FROM owned_execution_runner o
                    WHERE o.session_id = rel.session_id AND o.run_id = rel.run_id
                      AND o.ended_at_ms IS NULL))
               OR (rel.run_id = '' AND rel.reason = 'request_finished' AND ",
            session_unowned!("rel.session_id"),
            "))"
        )
    };
}

/// Up to `?3` cleanup rows after row `?1`, each with whether it can go.
const RELEASE_PAGE_SQL: &str = concat!(
    "SELECT rel.rowid, ",
    release_unread_and_quiet!(),
    " FROM runner_session_release rel WHERE rel.rowid > ?1 ORDER BY rel.rowid LIMIT +?3"
);

/// Delete one candidate cleanup row, checking again inside the writer.
const RELEASE_DELETE_SQL: &str = concat!(
    "DELETE FROM runner_session_release AS rel WHERE rel.rowid = ?1 AND ",
    release_unread_and_quiet!()
);

/// `wait:task` rows whose task is finalized or gone, oldest key first.
const WAIT_CANDIDATES_SQL: &str = "SELECT m.execution_id FROM owned_execution_movement m
    WHERE m.kind = 'wait:task'
      AND NOT EXISTS (SELECT 1 FROM manager_task t
                      WHERE t.background_task_id = m.execution_id AND t.finalized_at IS NULL)
     ORDER BY m.execution_id LIMIT +?1";

#[cfg(test)]
pub(crate) const CONCATENATED_PAGE_SQL: [&str; 4] = [
    RUNNER_PAGE_SQL,
    MOVEMENT_PAGE_SQL,
    RELEASE_PAGE_SQL,
    TOOL_WAIT_PAGE_SQL,
];

const WAIT_DELETE_SQL: &str = "DELETE FROM owned_execution_movement
    WHERE kind = 'wait:task' AND execution_id = ?1
      AND NOT EXISTS (SELECT 1 FROM manager_task t
                      WHERE t.background_task_id = ?1 AND t.finalized_at IS NULL)";

/// Rows one pass deleted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StallRowPrune {
    pub runners: usize,
    pub seen_runs: usize,
    pub movements: usize,
    pub releases: usize,
    /// Finished task waits and unread per-session tool waits.
    pub waits: usize,
}

impl StallRowPrune {
    pub fn total(&self) -> usize {
        self.runners + self.seen_runs + self.movements + self.releases + self.waits
    }
}

/// Where each table's sweep stands. Held in memory: a restart sweeps each
/// table once from the start.
#[derive(Default)]
pub(crate) struct StallRetentionCursor {
    state: Mutex<SweepState>,
}

#[derive(Default)]
struct SweepState {
    runners: Sweep<String>,
    tool_waits: Sweep<String>,
    movements: Sweep<(String, String)>,
    releases: Sweep<i64>,
}

struct Sweep<K> {
    /// The last key read; `None` means the next sweep starts at the first row
    /// once `next_sweep_at` has come.
    after: Option<K>,
    next_sweep_at: i64,
}

impl<K> Default for Sweep<K> {
    fn default() -> Self {
        Self {
            after: None,
            next_sweep_at: 0,
        }
    }
}

fn runner_sweep(state: &mut SweepState) -> &mut Sweep<String> {
    &mut state.runners
}

fn tool_wait_sweep(state: &mut SweepState) -> &mut Sweep<String> {
    &mut state.tool_waits
}

fn movement_sweep(state: &mut SweepState) -> &mut Sweep<(String, String)> {
    &mut state.movements
}

fn release_sweep(state: &mut SweepState) -> &mut Sweep<i64> {
    &mut state.releases
}

impl AlfonsoCoreStore {
    /// Delete the stall rows of runner sessions nothing owns any more or whose
    /// task ended long ago, the
    /// movement rows the stall monitor can no longer read, finished cleanup
    /// rows nothing reads, unread tool waits, and the `wait:task` rows of finalized tasks. At most
    /// [`WRITES_PER_PASS`] writer transactions per call over all of them, each
    /// within the shared retention budget; candidates are read first, so a call
    /// with nothing to delete takes no writer. Returns what it deleted.
    pub fn prune_unowned_stall_rows(&self, now: i64) -> Result<StallRowPrune, CoreStoreError> {
        self.prune_unowned_stall_rows_with_budget(now, || {
            let deadline = Instant::now() + WRITE_BUDGET;
            move || Instant::now() >= deadline
        })
    }

    fn prune_unowned_stall_rows_with_budget<B: FnMut() -> bool>(
        &self,
        now: i64,
        start_writer_budget: impl Fn() -> B,
    ) -> Result<StallRowPrune, CoreStoreError> {
        let mut writes_left = WRITES_PER_PASS;
        let quiet_before = now.saturating_sub(ORPHAN_QUIET_MS);
        let task_ended_before = now.saturating_sub(ENDED_TASK_MS);
        let (runners, seen_runs) = self.sweep_table(
            now,
            &mut writes_left,
            runner_sweep,
            &start_writer_budget,
            |conn, after: Option<&String>| {
                conn.prepare_cached(RUNNER_PAGE_SQL)?
                    .query_map(
                        params![
                            after.map_or("", String::as_str),
                            quiet_before,
                            task_ended_before,
                            SCAN_ROWS
                        ],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )?
                    .collect()
            },
            |conn, session| {
                let deleted = conn.prepare_cached(RUNNER_DELETE_SQL)?.execute(params![
                    session,
                    quiet_before,
                    task_ended_before
                ])?;
                let runs = if deleted > 0 {
                    conn.prepare_cached(SEEN_RUN_DELETE_SQL)?
                        .execute([session])?
                } else {
                    0
                };
                Ok((deleted, runs))
            },
        )?;
        let (movements, _) = self.sweep_table(
            now,
            &mut writes_left,
            movement_sweep,
            &start_writer_budget,
            |conn, after: Option<&(String, String)>| {
                let (kind, id) = after.map_or(("", ""), |(kind, id)| (kind.as_str(), id.as_str()));
                conn.prepare_cached(MOVEMENT_PAGE_SQL)?
                    .query_map(params![kind, id, quiet_before, SCAN_ROWS], |row| {
                        Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
                    })?
                    .collect()
            },
            |conn, (kind, id)| {
                let deleted = conn.prepare_cached(MOVEMENT_DELETE_SQL)?.execute(params![
                    kind,
                    id,
                    quiet_before
                ])?;
                Ok((deleted, 0))
            },
        )?;
        let (releases, _) = self.sweep_table(
            now,
            &mut writes_left,
            release_sweep,
            &start_writer_budget,
            |conn, after: Option<&i64>| {
                conn.prepare_cached(RELEASE_PAGE_SQL)?
                    .query_map(
                        params![after.copied().unwrap_or(i64::MIN), quiet_before, SCAN_ROWS],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )?
                    .collect()
            },
            |conn, row| {
                let deleted = conn
                    .prepare_cached(RELEASE_DELETE_SQL)?
                    .execute(params![row, quiet_before])?;
                Ok((deleted, 0))
            },
        )?;
        let (tool_waits, _) = self.sweep_table(
            now,
            &mut writes_left,
            tool_wait_sweep,
            &start_writer_budget,
            |conn, after: Option<&String>| {
                conn.prepare_cached(TOOL_WAIT_PAGE_SQL)?
                    .query_map(
                        params![after.map_or("", String::as_str), quiet_before, SCAN_ROWS],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )?
                    .collect()
            },
            |conn, session| {
                let deleted = conn
                    .prepare_cached(TOOL_WAIT_DELETE_SQL)?
                    .execute(params![session, quiet_before])?;
                Ok((deleted, 0))
            },
        )?;
        let waits =
            tool_waits + self.prune_finished_task_waits(&mut writes_left, &start_writer_budget)?;
        Ok(StallRowPrune {
            runners,
            seen_runs,
            movements,
            releases,
            waits,
        })
    }

    /// Continue one table's sweep from where the last call stopped: read pages
    /// of keys after the cursor on a reader, each with whether its row can go,
    /// and delete those rows in writer transactions bounded by the shared
    /// budget while `writes_left` lasts. `delete` rechecks the row and returns
    /// the rows it deleted and any related rows deleted with them. A sweep that
    /// read the last row starts again after [`SWEEP_INTERVAL_MS`].
    fn sweep_table<K: Clone, B: FnMut() -> bool>(
        &self,
        now: i64,
        writes_left: &mut usize,
        sweep: fn(&mut SweepState) -> &mut Sweep<K>,
        start_writer_budget: &impl Fn() -> B,
        read_page: impl Fn(&Connection, Option<&K>) -> rusqlite::Result<Vec<(K, bool)>>,
        delete: impl Fn(&Connection, &K) -> rusqlite::Result<(usize, usize)>,
    ) -> Result<(usize, usize), CoreStoreError> {
        let (mut after, next_sweep_at) = {
            let mut state = self
                .owned_stall_retention
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let cursor = sweep(&mut state);
            (cursor.after.clone(), cursor.next_sweep_at)
        };
        if after.is_none() && now < next_sweep_at {
            return Ok((0, 0));
        }
        let (mut deleted, mut related) = (0, 0);
        let mut finished = false;
        for _ in 0..READS_PER_PASS {
            if *writes_left == 0 {
                break;
            }
            let page: Vec<(K, bool)> = self.with_read(|conn| read_page(conn, after.as_ref()))?;
            let candidates: Vec<&K> = page
                .iter()
                .filter(|(_, deletable)| *deletable)
                .map(|(key, _)| key)
                .collect();
            let mut consumed = 0;
            while consumed < candidates.len() && *writes_left > 0 {
                let (rows, more, checked) = self.with_conn(|conn| {
                    let expired = start_writer_budget();
                    let tx = conn.unchecked_transaction()?;
                    let writer: &Connection = &tx;
                    let mut more = 0;
                    let (rows, checked) =
                        apply_prefix_until(&candidates[consumed..], expired, |key| {
                            let (rows, with) = delete(writer, *key)?;
                            more += with;
                            Ok(rows)
                        })?;
                    tx.commit()?;
                    Ok((rows, more, checked))
                })?;
                deleted += rows;
                related += more;
                consumed += checked;
                *writes_left -= 1;
            }
            if consumed < candidates.len() {
                // Out of writer transactions: the next call resumes after the
                // last candidate handled; the rows before it were read and kept.
                if let Some(last) = consumed.checked_sub(1) {
                    after = Some(candidates[last].clone());
                }
                break;
            }
            match page.last() {
                Some((last, _)) if page.len() as i64 == SCAN_ROWS => after = Some(last.clone()),
                _ => {
                    after = None;
                    finished = true;
                    break;
                }
            }
        }
        let mut state = self
            .owned_stall_retention
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let cursor = sweep(&mut state);
        cursor.after = after;
        if finished {
            cursor.next_sweep_at = now.saturating_add(SWEEP_INTERVAL_MS);
        }
        Ok((deleted, related))
    }

    /// Delete `wait:task` rows of finalized or missing tasks while writer
    /// transactions are left. Only live tasks' waits stay behind, so each read
    /// finds the next candidates without a cursor.
    fn prune_finished_task_waits<B: FnMut() -> bool>(
        &self,
        writes_left: &mut usize,
        start_writer_budget: &impl Fn() -> B,
    ) -> Result<usize, CoreStoreError> {
        let mut pruned = 0;
        while *writes_left > 0 {
            let waits: Vec<String> = self.with_read(|conn| {
                conn.prepare_cached(WAIT_CANDIDATES_SQL)?
                    .query_map([WAIT_BATCH], |row| row.get(0))?
                    .collect()
            })?;
            let mut consumed = 0;
            while consumed < waits.len() && *writes_left > 0 {
                let (deleted, checked) = self.with_conn(|conn| {
                    let expired = start_writer_budget();
                    let tx = conn.unchecked_transaction()?;
                    let result = {
                        let mut delete = tx.prepare_cached(WAIT_DELETE_SQL)?;
                        apply_prefix_until(&waits[consumed..], expired, |task| {
                            delete.execute([task])
                        })?
                    };
                    tx.commit()?;
                    Ok(result)
                })?;
                pruned += deleted;
                consumed += checked;
                *writes_left -= 1;
            }
            if (waits.len() as i64) < WAIT_BATCH {
                break;
            }
        }
        Ok(pruned)
    }
}

#[cfg(test)]
#[path = "retention_tests.rs"]
mod tests;
