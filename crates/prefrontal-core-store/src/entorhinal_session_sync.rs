//! What core has told Entorhinal about each Broca worker's session: the end of
//! a session core can never revive, and the one-time re-registration that
//! names the runner for sessions registered before Entorhinal accepted it.
//!
//! The `end` rows here are the durable queue: the write that makes a task's
//! session unrevivable adds its open `end` row, and the row stays selected
//! until it has a settled outcome, so a failed call is retried on a later pass
//! instead of being dropped.
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use rusqlite::{params, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const NAMESPACE: &str = "entorhinal_session_sync";
/// Adds the open `end` row for every ended runner session that has no `end`
/// row. Migration 856 runs it once; the hourly sweep
/// ([`AlfonsoCoreStore::sweep_unqueued_entorhinal_ends`]) runs it again so a
/// session ended by a writer that does not queue its end still gets one.
pub(crate) const END_QUEUE_SWEEP_SQL: &str =
    include_str!("entorhinal_session_sync/856_entorhinal_end_queue_backfill.sql");

/// The pass name recorded when the end-queue sweep last ran.
const END_QUEUE_SWEEP_PASS: &str = "end_queue_sweep";
/// The end-queue sweep reads every bound task, so it runs at most hourly.
const END_QUEUE_SWEEP_INTERVAL_MS: i64 = 3_600_000;

#[cfg(test)]
#[path = "entorhinal_orphan_tests.rs"]
mod orphan_tests;

#[cfg(test)]
#[path = "entorhinal_end_queue_tests.rs"]
mod end_queue_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn bounded_task_candidates_match_full_row_sort_and_use_covering_index() {
        use super::*;
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

        let scratch = crate::ScratchDir::new("entorhinal-bounded-candidates");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "entorhinal-bounded-candidates",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        for index in 0..48 {
            let id = format!("bg_candidate_{index:02}");
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: id.clone(),
                        substrate: match index {
                            0 => Some("other".into()),
                            7 => Some("thalamus-opencode".into()),
                            11 => None,
                            _ => Some("broca".into()),
                        },
                        task_state: Some(
                            if index % 3 == 0 {
                                "cancelled"
                            } else {
                                "running"
                            }
                            .into(),
                        ),
                        status_snapshot: "running".into(),
                        ..Default::default()
                    },
                    1,
                )
                .unwrap();
            store
                .with_conn(|c| {
                    c.execute(
                        "UPDATE manager_task SET session_id=?2, finalized_at=?3,
                    worktree_reclaimed_at=?4, terminal_reason=?5, time_updated=?6,
                    substrate_run_json=?7 WHERE background_task_id=?1",
                        params![
                            id,
                            if index == 1 {
                                None
                            } else if index == 2 {
                                Some("")
                            } else {
                                Some(id.as_str())
                            },
                            (index % 2 == 0).then_some(index % 5),
                            (index % 3 == 0).then_some(1),
                            (index % 7 == 0).then_some("circuit_breaker"),
                            index % 5,
                            r#"{"projectRoot":"/project","worktreeRoot":"/project"}"#,
                        ],
                    )?;
                    if index % 4 != 0 {
                        c.execute(
                            "INSERT INTO entorhinal_session_sync
                        (background_task_id,op,outcome,attempts,retry_due_at,updated_at)
                        VALUES (?1,'end',?2,?3,?4,?5),(?1,'runner',?2,?3,?4,?5)",
                            params![
                                id,
                                (index % 4 == 1).then_some("skipped"),
                                index % 3,
                                if index % 4 == 2 { Some(200) } else { None },
                                index % 6
                            ],
                        )?;
                    }
                    Ok(())
                })
                .unwrap();
        }
        // The end page reads open `end` rows, so it agrees with the full-row
        // selection once every ended runner task has its row. The writers add
        // that row when a task ends; this fixture stamps the columns directly,
        // so the one-time backfill adds the rows instead.
        store
            .with_conn(|c| c.execute_batch(END_QUEUE_SWEEP_SQL))
            .unwrap();
        store.prepare_deferred_migration_indexes().unwrap();
        store.with_read(|c| {
            let rows = |sql: &str, op: &str, now: i64, limit: i64| {
                let mut statement = c.prepare(sql).unwrap();
                let columns = statement.column_count();
                statement.query_map(params![op, now, limit], |row| {
                    (0..columns).map(|i| row.get::<_, rusqlite::types::Value>(i)).collect::<rusqlite::Result<Vec<_>>>()
                }).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
            };
            let eligible = "task.substrate IN ('broca','thalamus-opencode')
                AND task.session_id IS NOT NULL AND task.session_id != ''";
            for ended in [false, true] {
                let state = if ended { SESSION_ENDED_PREDICATE.to_string() } else { format!("NOT {SESSION_ENDED_PREDICATE}") };
                let order = if ended {
                    "COALESCE(sync.attempts,0)>0, CASE WHEN COALESCE(sync.attempts,0)>0 THEN sync.updated_at ELSE COALESCE(task.finalized_at,task.time_updated) END"
                } else { "COALESCE(task.finalized_at,task.time_updated)" };
                let old = format!("SELECT task.* FROM manager_task task
                    LEFT JOIN entorhinal_session_sync sync ON sync.background_task_id=task.background_task_id AND sync.op=?1
                    WHERE {eligible} AND {state} AND (sync.background_task_id IS NULL
                    OR (sync.outcome IS NULL AND COALESCE(sync.retry_due_at,0)<=?2))
                    ORDER BY {order},task.background_task_id LIMIT ?3");
                let new = task_candidates_sql(ended);
                // Only the end op reads the ended page.
                for &op in if ended { &["end"][..] } else { &["end", "runner"][..] } {
                    for now in [100, 200] {
                        for limit in [0, 1, 7, 100] {
                            assert_eq!(rows(&new, op, now, limit), rows(&old, op, now, limit), "ended={ended} op={op} now={now} limit={limit}");
                        }
                    }
                }
                let plan = c.prepare(&format!("EXPLAIN QUERY PLAN {new}"))?
                    .query_map(params!["end",100,7], |r| r.get::<_, String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(plan.iter().any(|p| p.contains("COVERING INDEX manager_task_entorhinal_candidates_idx")), "{plan:?}");
                assert!(plan.iter().any(|p| p.contains("MATERIALIZE selected")), "{plan:?}");
            }
            let new = rekey_candidates_sql();
            let old = format!("SELECT task.background_task_id,task.session_id,task.substrate_run_json
                FROM manager_task task LEFT JOIN entorhinal_session_rekey rekey ON rekey.session='{BIND_PREFIX}'||task.session_id
                WHERE {eligible} AND NOT {SESSION_ENDED_PREDICATE}
                AND (rekey.session IS NULL OR (rekey.outcome IS NULL AND COALESCE(rekey.retry_due_at,0)<=?2))
                ORDER BY COALESCE(task.time_updated,0),task.background_task_id LIMIT ?1");
            for limit in [0,1,7,100] {
                let query = |sql: &str| c.prepare(sql).unwrap().query_map(params![limit,100], |r| {
                    Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?))
                }).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
                assert_eq!(query(&new),query(&old));
            }
            let plan = c.prepare(&format!("EXPLAIN QUERY PLAN {new}"))?
                .query_map(params![7,100], |r| r.get::<_,String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(plan.iter().any(|p| p.contains("COVERING INDEX manager_task_entorhinal_candidates_idx")), "{plan:?}");
            Ok(())
        }).unwrap();
    }

    #[test]
    fn unattempted_candidates_precede_due_failures_oldest_first() {
        use prefrontal_core::manager::store::ManagerTaskStore;
        use prefrontal_core::manager::task_record::RecordTaskInput;

        let scratch = crate::ScratchDir::new("entorhinal-candidate-order");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "entorhinal-candidate-order",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        for (id, finalized_at) in [("bg_retry", 10), ("bg_z_old", 20), ("bg_a_new", 30)] {
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: id.into(),
                        substrate: Some("broca".into()),
                        task_state: Some("completed".into()),
                        status_snapshot: "completed".into(),
                        ..Default::default()
                    },
                    1,
                )
                .unwrap();
            let task = store.get_task(id).unwrap().unwrap();
            store.set_task_session(id, id, task.row_version, 2).unwrap();
            store.mark_finalized(id, finalized_at).unwrap();
            store
                .queue_discovered_entorhinal_sessions(&[id], &[], 40)
                .unwrap();
        }
        store
            .record_entorhinal_sync_retry(
                "bg_retry",
                super::EntorhinalSyncOp::End,
                "session_not_finished: busy",
                40,
            )
            .unwrap();
        let ids: Vec<_> = store
            .entorhinal_end_candidates(60_040, 2)
            .unwrap()
            .into_iter()
            .map(|task| task.background_task_id)
            .collect();
        assert_eq!(ids, ["bg_z_old", "bg_a_new"]);
    }

    #[test]
    fn revival_candidates_skip_tasks_judged_at_an_unchanged_row_token() {
        use super::*;
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

        let scratch = crate::ScratchDir::new("entorhinal-revival-verdicts");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "entorhinal-revival-verdicts",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let candidate_run =
            r#"{"last_send":{"project_root":"/project"},"session_executions":[{"session":"s"}]}"#;
        let plain_run = r#"{"projectRoot":"/project"}"#;
        for (position, id, run) in [
            (1, "bg_a", plain_run),
            (2, "bg_b", candidate_run),
            (3, "bg_c", plain_run),
        ] {
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: id.into(),
                        substrate: Some("broca".into()),
                        task_state: Some("running".into()),
                        status_snapshot: "running".into(),
                        ..Default::default()
                    },
                    1,
                )
                .unwrap();
            store
                .with_conn(|c| {
                    c.execute(
                        "UPDATE manager_task SET session_id=?2, time_updated=?3, substrate_run_json=?4
                         WHERE background_task_id=?1",
                        params![id, format!("ses_{id}"), position, run],
                    )
                })
                .unwrap();
        }
        let candidates = || {
            store
                .entorhinal_revival_registration_candidates(10, 100)
                .unwrap()
                .into_iter()
                .map(|task| task.background_task_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(candidates(), ["bg_b"]);
        assert_eq!(
            candidates(),
            ["bg_b"],
            "a candidate is judged on every pass"
        );
        let token = |id: &str| -> rusqlite::types::Value {
            store
                .with_read(|c| {
                    c.query_row(
                        "SELECT revision FROM manager_task_read_revision WHERE background_task_id=?1",
                        [id],
                        |row| row.get(0),
                    )
                })
                .unwrap()
        };
        let judged = token("bg_a");
        // bg_a's run now calls for a registration. With its row token put back
        // to the one it was judged at, the pass must not read its run again.
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET substrate_run_json=?2 WHERE background_task_id=?1",
                    params!["bg_a", candidate_run],
                )?;
                assert_ne!(
                    c.query_row(
                        "SELECT revision FROM manager_task_read_revision WHERE background_task_id='bg_a'",
                        [],
                        |row| row.get::<_, rusqlite::types::Value>(0),
                    )?,
                    judged,
                    "a run write gives the task a new row token"
                );
                c.execute(
                    "UPDATE manager_task_read_revision SET revision=?2 WHERE background_task_id=?1",
                    params!["bg_a", judged],
                )
            })
            .unwrap();
        assert_eq!(
            candidates(),
            ["bg_b"],
            "an unchanged token keeps the earlier answer"
        );
        // Any other token, as the run write gave it, makes the pass judge it again.
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task_read_revision SET revision=randomblob(16) WHERE background_task_id=?1",
                    ["bg_a"],
                )
            })
            .unwrap();
        assert_eq!(candidates(), ["bg_a", "bg_b"]);
    }

    #[test]
    fn revival_candidate_listing_reads_only_the_covering_index_and_tokens() {
        use super::*;

        let scratch = crate::ScratchDir::new("entorhinal-revival-listing-plan");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "entorhinal-revival-listing-plan",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let details = store
            .with_read(|c| {
                let mut statement =
                    c.prepare(&format!("EXPLAIN QUERY PLAN {}", revival_listing_sql()))?;
                let details = statement
                    .query_map([0], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(details)
            })
            .unwrap();
        assert!(
            details.iter().any(|line| line.starts_with(
                "SEARCH task USING COVERING INDEX manager_task_entorhinal_candidates_idx"
            )),
            "{details:?}"
        );
        assert!(
            !details.iter().any(|line| line.starts_with("SCAN task")),
            "{details:?}"
        );
    }
}

/// The pass name recorded once the runner backfill has no unsettled task
/// left (each revivable Broca task registered with its runner or skipped).
pub const RUNNER_BACKFILL_PASS: &str = "runner_backfill";

/// SQL over `manager_task task`: the task's session can never be revived, so
/// its Entorhinal binding may end. Settling, discarding and rejecting stamp
/// `finalized_at`, which nothing clears. A cancelled task ends here only when
/// its cancel was not a circuit-breaker trip (those can take a follow-up) and
/// its worktree has been reclaimed, so nothing is left to resume. Every other
/// task that is not finalized stays open: completed and failed tasks, and
/// tasks interrupted by their host, can take a follow-up on the same session.
pub const SESSION_ENDED_PREDICATE: &str = "(task.finalized_at IS NOT NULL
     OR (task.task_state = 'cancelled'
         AND COALESCE(task.terminal_reason, '') <> 'circuit_breaker'
         AND task.worktree_reclaimed_at IS NOT NULL))";

/// Managed runner tasks whose session was bound.
const BROCA_SESSION_TASK: &str = "task.substrate IN ('broca', 'thalamus-opencode')
     AND task.session_id IS NOT NULL AND task.session_id != ''";

/// Adds the task's open `end` row once its bound runner session can never be
/// revived; does nothing for any other task or when the row already exists.
static QUEUE_ENDED_SESSION_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "INSERT INTO entorhinal_session_sync (background_task_id, op, updated_at)
         SELECT task.background_task_id, 'end', ?2 FROM manager_task task
         WHERE task.background_task_id = ?1 AND {BROCA_SESSION_TASK} AND {SESSION_ENDED_PREDICATE}
         ON CONFLICT(background_task_id, op) DO NOTHING"
    )
});

/// Queue the task's Entorhinal end in the caller's transaction once its
/// session can never be revived. The end pass reads only open `end` rows, so
/// every store write that can end a session calls this after changing the
/// task: stamping `finalized_at`, cancelling, reclaiming the worktree, or
/// binding a session to a task that has already ended. A task that is still
/// revivable, has no bound runner session, or already has an `end` row (open
/// or settled) is left alone, so calling it again writes nothing.
pub(crate) fn queue_ended_session_end_tx(
    conn: &rusqlite::Connection,
    background_task_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.prepare_cached(&QUEUE_ENDED_SESSION_SQL)?
        .execute(params![background_task_id, now])
        .map(|_| ())
}

/// The first retry waits a minute; each later one doubles up to an hour.
const RETRY_BASE_MS: i64 = 60_000;
const RETRY_MAX_MS: i64 = 60 * 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntorhinalSyncOp {
    End,
    Runner,
}

impl EntorhinalSyncOp {
    fn as_str(self) -> &'static str {
        match self {
            Self::End => "end",
            Self::Runner => "runner",
        }
    }
}

/// A settled answer: the operation is not sent again for the task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntorhinalSyncOutcome {
    Ended { ended_at_ms: i64 },
    NotFound,
    RunnerMismatch,
    SessionNotFinishedExpired,
    Registered,
    Skipped,
}

impl EntorhinalSyncOutcome {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Ended { .. } => "ended",
            Self::NotFound => "not_found",
            Self::RunnerMismatch => "runner_mismatch",
            Self::SessionNotFinishedExpired => "session_not_finished_expired",
            Self::Registered => "registered",
            Self::Skipped => "skipped",
        }
    }
}

/// One recorded row, for inspection and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntorhinalSyncRecord {
    pub outcome: Option<String>,
    pub ended_at_ms: Option<i64>,
    pub detail: Option<String>,
    pub attempts: i64,
    pub retry_due_at: Option<i64>,
}

fn retry_delay(attempts: i64) -> i64 {
    RETRY_BASE_MS
        .saturating_mul(1_i64 << attempts.clamp(0, 6))
        .min(RETRY_MAX_MS)
}

fn err(error: impl std::fmt::Display) -> CoreStoreError {
    CoreStoreError::new(error.to_string())
}

fn candidates(
    store: &AlfonsoCoreStore,
    op: EntorhinalSyncOp,
    ended: bool,
    now: i64,
    limit: usize,
) -> Result<Vec<ManagerTaskRecord>, CoreStoreError> {
    let limit = i64::try_from(limit).map_err(err)?;
    let sql = task_candidates_sql(ended);
    store
        .with_read(|conn| {
            let sql = crate::startup_indexes::ENTORHINAL_OPEN_END.sql(conn, &sql)?;
            let tasks = conn
                .prepare(&sql)?
                .query_map(
                    params![op.as_str(), now, limit],
                    crate::manager::row_to_task_projection,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            crate::task_run_heartbeat::hydrate_many(conn, tasks)
        })
        .map_err(err)
}

/// The bounded candidate page for `?1` (the sync op), with `?2` now and `?3`
/// the limit. Ended tasks are read from their open `end` rows (see
/// [`end_candidates_sql`]); revivable tasks from the bound-task index.
fn task_candidates_sql(ended: bool) -> String {
    if ended {
        return end_candidates_sql();
    }
    // Sort only index-resident eligibility fields; task launch bodies are read
    // after the bounded winners are known, not copied into the sorter.
    format!(
        "WITH selected AS MATERIALIZED (
         SELECT task.background_task_id,
                COALESCE(task.finalized_at, task.time_updated) AS position FROM manager_task task
         LEFT JOIN entorhinal_session_sync sync
           ON sync.background_task_id = task.background_task_id AND sync.op = ?1
         WHERE {BROCA_SESSION_TASK}
           AND NOT {SESSION_ENDED_PREDICATE}
           AND (sync.background_task_id IS NULL
                OR (sync.outcome IS NULL AND COALESCE(sync.retry_due_at, 0) <= ?2))
          ORDER BY position ASC,
                  task.background_task_id ASC
          LIMIT ?3)
         SELECT task.* FROM selected
         JOIN manager_task task ON task.background_task_id=selected.background_task_id
         ORDER BY position, selected.background_task_id ASC"
    )
}

/// Ended tasks whose end is unsettled and due, read from the open `end` rows
/// alone. Every write that ends a bound runner session adds that row in the
/// same transaction ([`queue_ended_session_end_tx`]), so a settled history
/// costs nothing here. The CROSS JOIN keeps the open rows as the outer loop;
/// each task is then found by key in the bound-task index without reading its
/// row. Unattempted ends come first, oldest end first; due retries then rotate
/// by their last attempt.
pub(crate) fn end_candidates_sql() -> String {
    format!(
        "WITH selected AS MATERIALIZED (
         SELECT task.background_task_id, sync.attempts > 0 AS retried,
                CASE WHEN sync.attempts > 0 THEN sync.updated_at
                     ELSE COALESCE(task.finalized_at, task.time_updated) END AS position
         FROM entorhinal_session_sync sync INDEXED BY entorhinal_session_sync_open_end
         CROSS JOIN manager_task task INDEXED BY manager_task_entorhinal_candidates_idx
         WHERE sync.op = ?1 AND sync.outcome IS NULL
           AND COALESCE(sync.retry_due_at, 0) <= ?2
           AND task.background_task_id = sync.background_task_id
           AND {BROCA_SESSION_TASK}
           AND {SESSION_ENDED_PREDICATE}
          ORDER BY retried ASC, position ASC, task.background_task_id ASC
          LIMIT ?3)
         SELECT task.* FROM selected
         JOIN manager_task task ON task.background_task_id=selected.background_task_id
         ORDER BY retried, position, selected.background_task_id ASC"
    )
}

pub(crate) fn orphan_end_candidates_sql() -> String {
    format!(
        "SELECT sync.background_task_id FROM entorhinal_session_sync sync INDEXED BY entorhinal_session_sync_open_end
         LEFT JOIN manager_task task ON task.background_task_id = sync.background_task_id
         WHERE sync.op = 'end' AND sync.outcome IS NULL
           AND COALESCE(sync.retry_due_at, 0) <= ?1
           AND NOT EXISTS (SELECT 1 FROM manager_task runner INDEXED BY manager_task_entorhinal_candidates_idx
               WHERE runner.substrate IN ('broca', 'thalamus-opencode')
                 AND runner.background_task_id = sync.background_task_id
                 AND runner.session_id IS NOT NULL AND runner.session_id != '')
           AND (task.background_task_id IS NULL
                OR ({SESSION_ENDED_PREDICATE} AND NOT COALESCE(({BROCA_SESSION_TASK}), 0)))
         ORDER BY sync.attempts > 0, sync.updated_at, sync.background_task_id LIMIT ?2"
    )
}

/// Per revivable Broca task, the row token (`manager_task_read_revision`) it had
/// when its documents were last found not to call for a revival registration.
/// The documents alone decide that, and any write to the task row gives it a
/// new token, so while the token is the same the answer is too. Memory only: a
/// restart judges every task once more.
pub(crate) type RevivalVerdicts = std::sync::Mutex<std::collections::HashMap<String, String>>;

/// Every revivable Broca task the revival registration considers, with its row
/// token, before any document is read: a bound session with no registration
/// receipt and no settled or still-waiting `runner` sync row. `?1` is now.
/// The token is compared as its hex text, whatever its stored type; a task
/// with no token is judged on every pass.
fn revival_listing_sql() -> String {
    format!(
        "SELECT task.background_task_id, NULLIF(hex(rev.revision), '') FROM manager_task task
         LEFT JOIN agent_registered_work_session receipt ON receipt.session =
           CASE WHEN task.session_id LIKE 'alfonso:%' THEN task.session_id ELSE 'alfonso:' || task.session_id END
         LEFT JOIN entorhinal_session_sync sync ON sync.background_task_id =
           CASE WHEN task.session_id LIKE 'alfonso:%' THEN task.session_id ELSE 'alfonso:' || task.session_id END
           AND sync.op = 'runner'
         LEFT JOIN manager_task_read_revision rev ON rev.background_task_id = task.background_task_id
         WHERE {BROCA_SESSION_TASK} AND NOT {SESSION_ENDED_PREDICATE}
           AND receipt.session IS NULL
           AND (sync.background_task_id IS NULL OR
             (sync.outcome IS NULL AND COALESCE(sync.retry_due_at,0) <= ?1))"
    )
}

/// The tasks among `?3` (a JSON array of task ids) whose documents call for a
/// revival registration, oldest first, at most `?2`. `?1` is now.
fn revival_candidates_sql() -> String {
    format!(
        "WITH selected AS MATERIALIZED (
         SELECT task.background_task_id, task.time_updated AS position FROM manager_task task
         LEFT JOIN agent_registered_work_session receipt ON receipt.session =
           CASE WHEN task.session_id LIKE 'alfonso:%' THEN task.session_id ELSE 'alfonso:' || task.session_id END
         LEFT JOIN entorhinal_session_sync sync ON sync.background_task_id =
           CASE WHEN task.session_id LIKE 'alfonso:%' THEN task.session_id ELSE 'alfonso:' || task.session_id END
           AND sync.op = 'runner'
         WHERE task.background_task_id IN (SELECT value FROM json_each(?3))
           AND {BROCA_SESSION_TASK} AND NOT {SESSION_ENDED_PREDICATE}
           AND receipt.session IS NULL
           AND (sync.background_task_id IS NULL OR
             (sync.outcome IS NULL AND COALESCE(sync.retry_due_at,0) <= ?1))
           AND CASE WHEN json_valid(COALESCE(task.substrate_run_scan_json,task.substrate_run_json)) THEN
             COALESCE(json_extract(COALESCE(task.substrate_run_scan_json,task.substrate_run_json),'$.last_send.project_root'),'') <> '' ELSE 0 END
           AND (CASE WHEN json_valid(task.progress_json) THEN
             json_extract(task.progress_json,'$.brocaContextOverflowRevival.newSession') = task.session_id ELSE 0 END
             OR CASE WHEN json_valid(COALESCE(task.substrate_run_scan_json,task.substrate_run_json)) THEN
               json_array_length(COALESCE(task.substrate_run_scan_json,task.substrate_run_json),'$.session_executions') > 0 ELSE 0 END)
         ORDER BY task.time_updated,task.background_task_id LIMIT +?2)
         SELECT task.* FROM selected
         JOIN manager_task task ON task.background_task_id=selected.background_task_id
         ORDER BY selected.position,selected.background_task_id"
    )
}

impl AlfonsoCoreStore {
    /// Broca tasks whose session can never be revived and whose Entorhinal end
    /// has no settled outcome yet. Unattempted tasks come first, oldest first;
    /// due retries then rotate by their last attempt so failures cannot pin a page.
    pub fn entorhinal_end_candidates(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<ManagerTaskRecord>, CoreStoreError> {
        candidates(self, EntorhinalSyncOp::End, true, now, limit)
    }

    /// Revivable Broca tasks the runner backfill has not settled yet.
    pub fn entorhinal_runner_candidates(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<ManagerTaskRecord>, CoreStoreError> {
        candidates(self, EntorhinalSyncOp::Runner, false, now, limit)
    }

    /// Fresh-session replacements can occur after the one-time runner backfill.
    /// Their receipts and retries belong to the bound session, not the reused task id.
    ///
    /// Only a task's run and progress documents decide whether it is one, and
    /// any write to the task row gives it a new row token. So a task found not
    /// to be one is skipped, without reading its documents, until its token
    /// changes (`RevivalVerdicts`).
    pub fn entorhinal_revival_registration_candidates(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<ManagerTaskRecord>, CoreStoreError> {
        let limit = i64::try_from(limit).map_err(err)?;
        let listed: Vec<(String, Option<String>)> = self
            .with_read(|conn| {
                conn.prepare_cached(&revival_listing_sql())?
                    .query_map([now], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect()
            })
            .map_err(err)?;
        let unjudged: Vec<&str> = {
            let mut verdicts = self
                .entorhinal_revival_verdicts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let live: std::collections::HashSet<&str> =
                listed.iter().map(|(id, _)| id.as_str()).collect();
            verdicts.retain(|id, _| live.contains(id.as_str()));
            listed
                .iter()
                .filter(|(id, token)| {
                    token
                        .as_ref()
                        .is_none_or(|token| verdicts.get(id) != Some(token))
                })
                .map(|(id, _)| id.as_str())
                .collect()
        };
        if unjudged.is_empty() {
            return Ok(Vec::new());
        }
        let ids = serde_json::to_string(&unjudged).map_err(err)?;
        let tasks = self
            .with_read(|conn| {
                let tasks = conn
                    .prepare_cached(&revival_candidates_sql())?
                    .query_map(
                        params![now, limit, ids],
                        crate::manager::row_to_task_projection,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                crate::task_run_heartbeat::hydrate_many(conn, tasks)
            })
            .map_err(err)?;
        let returned: std::collections::HashSet<&str> = tasks
            .iter()
            .map(|task| task.background_task_id.as_str())
            .collect();
        let mut verdicts = self
            .entorhinal_revival_verdicts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // Below the limit the read looked at every task it was given, so each
        // one it left out is not a candidate at the token listed before it.
        // A document written after the listing gave the task a newer token,
        // which the next pass judges again.
        let exhaustive = (tasks.len() as i64) < limit;
        let judged: std::collections::HashSet<&str> = unjudged.iter().copied().collect();
        for (id, token) in &listed {
            if returned.contains(id.as_str()) {
                verdicts.remove(id);
            } else if let Some(token) = token.as_ref().filter(|_| exhaustive) {
                if judged.contains(id.as_str()) {
                    verdicts.insert(id.clone(), token.clone());
                }
            }
        }
        Ok(tasks)
    }

    /// Whether the task's session can still be revived, read now. `None` when
    /// the task row is gone.
    pub fn entorhinal_session_revivable(
        &self,
        background_task_id: &str,
    ) -> Result<Option<bool>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT NOT {SESSION_ENDED_PREDICATE} FROM manager_task task
                     WHERE task.background_task_id = ?1"
                ),
                [background_task_id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }

    pub fn record_entorhinal_sync_outcome(
        &self,
        background_task_id: &str,
        op: EntorhinalSyncOp,
        outcome: &EntorhinalSyncOutcome,
        detail: Option<&str>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let ended_at_ms = match outcome {
            EntorhinalSyncOutcome::Ended { ended_at_ms } => Some(*ended_at_ms),
            _ => None,
        };
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO entorhinal_session_sync
                   (background_task_id, op, outcome, ended_at_ms, detail, attempts, retry_due_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, ?6)
                 ON CONFLICT(background_task_id, op) DO UPDATE SET
                   outcome = excluded.outcome,
                   ended_at_ms = excluded.ended_at_ms,
                   detail = excluded.detail,
                   attempts = entorhinal_session_sync.attempts + 1,
                   retry_due_at = NULL,
                   updated_at = excluded.updated_at",
                params![
                    background_task_id,
                    op.as_str(),
                    outcome.as_str(),
                    ended_at_ms,
                    detail,
                    now
                ],
            )
            .map(|_| ())
        })
        .map_err(err)
    }

    /// Record a failed attempt and when to try again. Never settles the row.
    pub fn record_entorhinal_sync_retry(
        &self,
        background_task_id: &str,
        op: EntorhinalSyncOp,
        error: &str,
        now: i64,
    ) -> Result<i64, CoreStoreError> {
        self.with_conn(|conn| {
            let attempts: i64 = conn
                .query_row(
                    "SELECT attempts FROM entorhinal_session_sync
                     WHERE background_task_id = ?1 AND op = ?2",
                    params![background_task_id, op.as_str()],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(0);
            let due = now.saturating_add(retry_delay(attempts));
            conn.execute(
                "INSERT INTO entorhinal_session_sync
                   (background_task_id, op, outcome, detail, attempts, retry_due_at, updated_at)
                 VALUES (?1, ?2, NULL, ?3, 1, ?4, ?5)
                 ON CONFLICT(background_task_id, op) DO UPDATE SET
                   detail = excluded.detail,
                   attempts = entorhinal_session_sync.attempts + 1,
                   retry_due_at = excluded.retry_due_at,
                   updated_at = excluded.updated_at
                 WHERE entorhinal_session_sync.outcome IS NULL",
                params![background_task_id, op.as_str(), error, due, now],
            )?;
            Ok(due)
        })
        .map_err(err)
    }

    pub fn entorhinal_sync_record(
        &self,
        background_task_id: &str,
        op: EntorhinalSyncOp,
    ) -> Result<Option<EntorhinalSyncRecord>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT outcome, ended_at_ms, detail, attempts, retry_due_at
                 FROM entorhinal_session_sync WHERE background_task_id = ?1 AND op = ?2",
                params![background_task_id, op.as_str()],
                |row| {
                    Ok(EntorhinalSyncRecord {
                        outcome: row.get(0)?,
                        ended_at_ms: row.get(1)?,
                        detail: row.get(2)?,
                        attempts: row.get(3)?,
                        retry_due_at: row.get(4)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }

    pub fn entorhinal_sync_pass_completed(&self, name: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT 1 FROM entorhinal_session_sync_pass WHERE name = ?1",
                [name],
                |_| Ok(()),
            )
            .optional()
            .map(|row| row.is_some())
        })
        .map_err(err)
    }

    pub fn mark_entorhinal_sync_pass_completed(
        &self,
        name: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO entorhinal_session_sync_pass (name, completed_at) VALUES (?1, ?2)
                 ON CONFLICT(name) DO NOTHING",
                params![name, now],
            )
            .map(|_| ())
        })
        .map_err(err)
    }
}

/// The short-lived Broca session kinds core registers outside the task table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EphemeralSessionKind {
    /// Sidekick lead, reviewer and reader sessions.
    Sidekick,
    Gather,
    /// Consult seat sessions, keyed by `llm_attempt.session_id`.
    Consult,
}

impl EphemeralSessionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sidekick => "sidekick",
            Self::Gather => "gather",
            Self::Consult => "consult",
        }
    }

    /// The kind named by a Broca registration's initiator class.
    pub fn from_class(class: &str) -> Option<Self> {
        match class {
            "sidekick" => Some(Self::Sidekick),
            "gather" => Some(Self::Gather),
            "consult" => Some(Self::Consult),
            _ => None,
        }
    }

    fn parse(value: &str) -> Option<Self> {
        Self::from_class(value)
    }
}

/// SQL over `entorhinal_ephemeral_session e`, with `?1` the current core
/// process token: the session's run is over, so its binding may end. Sidekick
/// and gather runs live only inside the process that started them and never
/// reuse a session after they end, so a row counts as over once the run
/// stamped `finished_at` or once it was recorded under another process token.
/// A consult seat session is over when its process is gone, or when no attempt
/// on it can still use it. Every consult attempt opens its own session
/// (`consult-<attempt id>`), and a retry is a new attempt with a new session.
/// The one reuse is a panel seat's next round: in verdict and spec consults,
/// the round-r+1 fanout attempt for the same `slot<n>:` subject may continue
/// the session its round-r attempt answered in (`previous_round_seat` in the
/// module's consult runtime). So, while the
/// consult still runs, a session stays open while an attempt on it is in
/// flight, or while it holds an answered fanout round that the next round can
/// still continue: the consult has not moved past that next round, and no
/// attempt for the same subject has answered in it yet. A terminal consult ends
/// all of its sessions. `llm_attempt.session_id` is matched with or without the
/// `alfonso:` bind prefix.
pub const EPHEMERAL_ENDED_PREDICATE: &str = "(
     (e.kind = 'sidekick' AND (e.finished_at IS NOT NULL OR e.incarnation <> ?1))
  OR (e.kind = 'gather' AND (e.finished_at IS NOT NULL OR e.incarnation <> ?1))
   OR (e.kind = 'consult' AND (e.incarnation <> ?1 OR NOT EXISTS (
       SELECT 1 FROM llm_attempt a JOIN consult c ON c.consult_id = a.consult_id
       WHERE a.session_id IN (e.session, substr(e.session, 9))
          AND c.phase NOT IN ('done', 'failed', 'superseded')
          AND (a.state IN ('prepared', 'sent', 'canceling')
               OR (a.phase = 'fanout' AND a.state = 'replied' AND a.subject_key LIKE 'slot%:%'
                   AND a.consult_kind IN ('verdict', 'spec') AND c.round <= a.round + 1
                   AND NOT EXISTS (
                       SELECT 1 FROM llm_attempt n
                       WHERE n.consult_id = a.consult_id AND n.phase = 'fanout'
                         AND n.round = a.round + 1 AND n.subject_key = a.subject_key
                         AND n.state = 'replied'))))))
)";

/// The prefix core's Broca bind puts on every session it registers.
const BIND_PREFIX: &str = "alfonso:";
/// Entorhinal's byte limit for registered session IDs, including the bind prefix.
pub const MAX_BIND_SESSION_BYTES: i64 = 256;

/// The pass name recorded once the ephemeral backfill has added rows from
/// gather observations and consult attempts.
pub const EPHEMERAL_BACKFILL_PASS: &str = "ephemeral_backfill";

/// The root a task last sent to its runner under, read from the run state it
/// records. The store side reads it without the module's run-state types: the
/// bind root is the `project_root` of the newest recorded send.
fn recorded_send_root(run_state: Option<&str>) -> Option<String> {
    let state: serde_json::Value = serde_json::from_str(run_state?).ok()?;
    let send = state.get("last_send")?;
    send.get("project_root")?
        .as_str()
        .filter(|root| !root.is_empty())
        .map(str::to_owned)
}

/// One ephemeral session waiting for its end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EphemeralEndCandidate {
    pub session: String,
    pub kind: EphemeralSessionKind,
    pub placement: prefrontal_core::manager::substrate::WorkerPlacement,
    pub registered_at: i64,
    pub finished_at: Option<i64>,
}

const INSERT_DISCOVERED_TASK: &str =
    "INSERT INTO entorhinal_session_sync (background_task_id, op, updated_at)
    VALUES (?1, 'end', ?2) ON CONFLICT(background_task_id, op) DO NOTHING";

impl AlfonsoCoreStore {
    /// Queue a worker end by its already-resolved key, such as a replaced
    /// session that must end separately from its task's current binding.
    pub fn discover_entorhinal_task_session(
        &self,
        key: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(INSERT_DISCOVERED_TASK, params![key, now])
                .map(|_| ())
        })
    }

    /// Queue new bindings from one Entorhinal page. A replaced worker session
    /// gets its own key: the task's end now belongs to its successor. Preserve
    /// local registrations and settled ends even if they race the read.
    pub fn queue_discovered_entorhinal_sessions(
        &self,
        workers: &[&str],
        ephemeral: &[(&str, EphemeralSessionKind, i64)],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if workers.is_empty() && ephemeral.is_empty() {
            return Ok(());
        }
        let worker_ids = serde_json::to_string(workers).map_err(err)?;
        let sessions =
            serde_json::to_string(&ephemeral.iter().map(|row| row.0).collect::<Vec<_>>())
                .map_err(err)?;
        let (tasks, known) = self.with_read(|conn| {
            let tasks = conn.prepare_cached(
                "WITH keys AS (
                    SELECT DISTINCT COALESCE(
                        (SELECT t.background_task_id FROM manager_task t WHERE t.session_id=s.value LIMIT 1),
                        CASE WHEN EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id=s.value)
                             THEN 'alfonso:' || s.value ELSE s.value END
                    ) AS id FROM json_each(?1) s
                 )
                 SELECT id FROM keys WHERE NOT EXISTS (
                     SELECT 1 FROM entorhinal_session_sync WHERE background_task_id=id AND op='end'
                 )",
            )?.query_map([&worker_ids], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let known = conn.prepare_cached(
                "SELECT session FROM entorhinal_ephemeral_session WHERE session IN (SELECT value FROM json_each(?1))",
            )?.query_map([&sessions], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<std::collections::HashSet<_>>>()?;
            Ok((tasks, known))
        })?;
        let mut missing = ephemeral
            .iter()
            .filter(|row| !known.contains(row.0))
            .peekable();
        if tasks.is_empty() && missing.peek().is_none() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mut task_insert = tx.prepare_cached(INSERT_DISCOVERED_TASK)?;
            for id in tasks {
                task_insert.execute(params![id, now])?;
            }
            let mut ephemeral_insert = tx.prepare_cached(
                "INSERT INTO entorhinal_ephemeral_session (session, kind, incarnation, registered_at, updated_at)
                 VALUES (?1, ?2, 'reconcile', ?3, ?4) ON CONFLICT(session) DO NOTHING",
            )?;
            for (session, kind, registered_at) in missing {
                ephemeral_insert.execute(params![session, kind.as_str(), registered_at, now])?;
            }
            drop((task_insert, ephemeral_insert));
            tx.commit()
        })
    }

    pub fn entorhinal_orphan_end_candidates(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<String>, CoreStoreError> {
        let limit = i64::try_from(limit).map_err(err)?;
        let sql = orphan_end_candidates_sql();
        self.with_read(|conn| {
            let sql = crate::startup_indexes::ENTORHINAL_OPEN_END.sql(conn, &sql)?;
            conn.prepare(&sql)?
                .query_map(params![now, limit], |row| row.get(0))?
                .collect()
        })
        .map_err(err)
    }

    /// Whether the hourly end-queue sweep is due: an hour after it last ran,
    /// or now when it has never run on this store.
    pub fn entorhinal_end_sweep_due(&self, now: i64) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT completed_at FROM entorhinal_session_sync_pass WHERE name = ?1",
                [END_QUEUE_SWEEP_PASS],
                |row| row.get::<_, i64>(0),
            )
            .optional()
            .map(|last| {
                last.is_none_or(|last| now.saturating_sub(last) >= END_QUEUE_SWEEP_INTERVAL_MS)
            })
        })
        .map_err(err)
    }

    /// Queue the end of every ended runner session that has no `end` row and
    /// record the sweep, in one transaction. Returns how many rows it queued:
    /// more than zero means some write ended a session without queueing it.
    pub fn sweep_unqueued_entorhinal_ends(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let queued = tx.execute(END_QUEUE_SWEEP_SQL, [])?;
            tx.execute(
                "INSERT INTO entorhinal_session_sync_pass (name, completed_at) VALUES (?1, ?2)
                 ON CONFLICT(name) DO UPDATE SET completed_at = excluded.completed_at",
                params![END_QUEUE_SWEEP_PASS, now],
            )?;
            tx.commit()?;
            Ok(queued)
        })
        .map_err(err)
    }

    pub fn entorhinal_reconcile_due(&self, now: i64) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT completed_at FROM entorhinal_session_sync_pass WHERE name = 'reconcile'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .optional()
            .map(|last| last.is_none_or(|last| now.saturating_sub(last) >= 3_600_000))
        })
        .map_err(err)
    }

    pub fn mark_entorhinal_reconciled(&self, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO entorhinal_session_sync_pass (name, completed_at)
                 VALUES ('reconcile', ?1)
                 ON CONFLICT(name) DO UPDATE SET completed_at = excluded.completed_at",
                [now],
            )
            .map(|_| ())
        })
        .map_err(err)
    }

    /// Record a successful registration. A repeat clears any settled end
    /// outcome, because Entorhinal reopens a binding on every registration;
    /// the sync then ends it again once the new run is over.
    pub fn record_entorhinal_ephemeral_session(
        &self,
        session: &str,
        kind: EphemeralSessionKind,
        incarnation: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.record_placed_entorhinal_ephemeral_session(
            session,
            kind,
            incarnation,
            now,
            &Default::default(),
        )
    }

    pub fn record_placed_entorhinal_ephemeral_session(
        &self,
        session: &str,
        kind: EphemeralSessionKind,
        incarnation: &str,
        now: i64,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO entorhinal_ephemeral_session
                   (session, kind, incarnation, registered_at, updated_at, runner, harness)
                  VALUES (?1, ?2, ?3, ?4, ?4, ?5, ?6)
                  ON CONFLICT(session) DO UPDATE SET
                    runner = excluded.runner,
                    harness = excluded.harness,
                   incarnation = excluded.incarnation,
                   registered_at = excluded.registered_at,
                   finished_at = NULL,
                   outcome = NULL,
                   ended_at_ms = NULL,
                   detail = NULL,
                   retry_due_at = NULL,
                   updated_at = excluded.updated_at",
                params![
                    session,
                    kind.as_str(),
                    incarnation,
                    now,
                    placement.module,
                    placement.harness
                ],
            )
            .map(|_| ())
        })
        .map_err(err)
    }

    /// Stamp the end of an in-process run. A session never registered has no
    /// row and is left alone.
    pub fn mark_entorhinal_ephemeral_finished(
        &self,
        session: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE entorhinal_ephemeral_session
                 SET finished_at = ?2, updated_at = ?2
                 WHERE session = ?1 AND finished_at IS NULL",
                params![session, now],
            )
            .map(|_| ())
        })
        .map_err(err)
    }

    /// Ephemeral sessions whose run is over and whose end has no settled
    /// outcome yet, oldest registration first.
    pub fn entorhinal_ephemeral_end_candidates(
        &self,
        incarnation: &str,
        now: i64,
        limit: usize,
    ) -> Result<Vec<EphemeralEndCandidate>, CoreStoreError> {
        let limit = i64::try_from(limit).map_err(err)?;
        let sql = format!(
            "SELECT e.session, e.kind, e.runner, e.harness, e.registered_at, e.finished_at
             FROM entorhinal_ephemeral_session e
             WHERE e.outcome IS NULL AND COALESCE(e.retry_due_at, 0) <= ?2
               AND {EPHEMERAL_ENDED_PREDICATE}
             ORDER BY e.registered_at ASC, e.session ASC
             LIMIT ?3"
        );
        self.with_read(|conn| {
            let mut statement = conn.prepare(&sql)?;
            let rows = statement.query_map(params![incarnation, now, limit], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                ))
            })?;
            let mut candidates = Vec::new();
            for row in rows {
                let (session, kind, module, harness, registered_at, finished_at) = row?;
                if let Some(kind) = EphemeralSessionKind::parse(&kind) {
                    candidates.push(EphemeralEndCandidate {
                        session,
                        kind,
                        placement: prefrontal_core::manager::substrate::WorkerPlacement::new(
                            &module,
                            Some(&harness),
                        ),
                        registered_at,
                        finished_at,
                    });
                }
            }
            Ok(candidates)
        })
        .map_err(err)
    }

    pub fn record_entorhinal_ephemeral_outcome(
        &self,
        session: &str,
        outcome: &EntorhinalSyncOutcome,
        detail: Option<&str>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let ended_at_ms = match outcome {
            EntorhinalSyncOutcome::Ended { ended_at_ms } => Some(*ended_at_ms),
            _ => None,
        };
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE entorhinal_ephemeral_session
                 SET outcome = ?2, ended_at_ms = ?3, detail = ?4,
                     attempts = attempts + 1, retry_due_at = NULL, updated_at = ?5
                 WHERE session = ?1",
                params![session, outcome.as_str(), ended_at_ms, detail, now],
            )
            .map(|_| ())
        })
        .map_err(err)
    }

    /// Record a failed end and when to try again. Never settles the row.
    pub fn record_entorhinal_ephemeral_retry(
        &self,
        session: &str,
        error: &str,
        now: i64,
    ) -> Result<i64, CoreStoreError> {
        self.with_conn(|conn| {
            let attempts: i64 = conn
                .query_row(
                    "SELECT attempts FROM entorhinal_ephemeral_session WHERE session = ?1",
                    [session],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(0);
            let due = now.saturating_add(retry_delay(attempts));
            conn.execute(
                "UPDATE entorhinal_ephemeral_session
                 SET detail = ?2, attempts = attempts + 1, retry_due_at = ?3, updated_at = ?4
                 WHERE session = ?1 AND outcome IS NULL",
                params![session, error, due, now],
            )?;
            Ok(due)
        })
        .map_err(err)
    }

    pub fn entorhinal_ephemeral_record(
        &self,
        session: &str,
    ) -> Result<Option<EntorhinalSyncRecord>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT outcome, ended_at_ms, detail, attempts, retry_due_at
                 FROM entorhinal_ephemeral_session WHERE session = ?1",
                [session],
                |row| {
                    Ok(EntorhinalSyncRecord {
                        outcome: row.get(0)?,
                        ended_at_ms: row.get(1)?,
                        detail: row.get(2)?,
                        attempts: row.get(3)?,
                        retry_due_at: row.get(4)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }

    /// Once, add rows for sessions earlier runs used, from the owner rows that
    /// name them exactly: finished gather observations (`observe_runs`, whose
    /// `session_id` is the bind session) and consult attempts
    /// (`llm_attempt.session_id`, given the `alfonso:` bind prefix when it
    /// lacks one). These rows do not prove core registered the session, so
    /// some ends answer `found: false`. A gather still marked running is left
    /// out rather than guessed finished, and sidekick sessions are left out:
    /// no store row names them (only the diagnostic trace files do). Rows
    /// already recorded are kept. Entorhinal limits bind IDs by byte length,
    /// including the prefix, so longer IDs could not have been registered.
    /// Returns the number of rows added.
    pub fn backfill_entorhinal_ephemeral_sessions(
        &self,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let gathers = tx.execute(
                "INSERT INTO entorhinal_ephemeral_session
                   (session, kind, incarnation, registered_at, finished_at, updated_at)
                 SELECT o.session_id, 'gather', 'backfill', o.started_at_ms,
                        o.finished_at_ms, ?1
                 FROM observe_runs o
                 WHERE o.kind = 'gather' AND o.finished_at_ms IS NOT NULL
                   AND o.session_id LIKE 'alfonso:%'
                   AND length(CAST(o.session_id AS BLOB)) <= ?2
                 ON CONFLICT(session) DO NOTHING",
                [now, MAX_BIND_SESSION_BYTES],
            )?;
            let consults = tx.execute(
                &format!(
                    "INSERT INTO entorhinal_ephemeral_session
                       (session, kind, incarnation, registered_at, updated_at)
                     SELECT bind_session, 'consult', 'backfill', MIN(created_at), ?1
                     FROM (
                         SELECT CASE WHEN session_id LIKE '{BIND_PREFIX}%' THEN session_id
                                     ELSE '{BIND_PREFIX}' || session_id END AS bind_session,
                                created_at
                         FROM llm_attempt
                         WHERE session_id != ''
                     )
                     WHERE length(CAST(bind_session AS BLOB)) <= ?2
                     GROUP BY bind_session
                     ON CONFLICT(session) DO NOTHING"
                ),
                [now, MAX_BIND_SESSION_BYTES],
            )?;
            tx.execute(
                "INSERT INTO entorhinal_session_sync_pass (name, completed_at) VALUES (?1, ?2)
                 ON CONFLICT(name) DO NOTHING",
                params![EPHEMERAL_BACKFILL_PASS, now],
            )?;
            tx.commit()?;
            Ok(gathers + consults)
        })
        .map_err(err)
    }
}

/// One live session waiting to be registered under its runner-based reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RekeyCandidate {
    /// The task whose session this is.
    pub task: String,
    /// The bind session (`alfonso:<id>`).
    pub session: String,
    /// The root the session was registered under; its reference names no
    /// folder, but the re-registration still carries this root.
    pub project_root: String,
}

fn rekey_candidates_sql() -> String {
    format!(
        "WITH selected AS MATERIALIZED (
         SELECT task.background_task_id, COALESCE(task.time_updated, 0) AS position
           FROM manager_task task
           LEFT JOIN entorhinal_session_rekey rekey
             ON rekey.session = '{BIND_PREFIX}' || task.session_id
          WHERE {BROCA_SESSION_TASK} AND NOT {SESSION_ENDED_PREDICATE}
            AND (rekey.session IS NULL
                 OR (rekey.outcome IS NULL AND COALESCE(rekey.retry_due_at, 0) <= ?2))
          ORDER BY position, task.background_task_id LIMIT ?1)
         SELECT task.background_task_id, task.session_id, COALESCE(task.substrate_run_scan_json,task.substrate_run_json)
           FROM selected JOIN manager_task task ON task.background_task_id=selected.background_task_id
          ORDER BY selected.position, selected.background_task_id"
    )
}

impl AlfonsoCoreStore {
    /// Live Broca sessions whose registration predates the runner-based
    /// reference and has no settled re-registration yet, oldest first. Ended
    /// bindings keep their old reference, so a task that can never be revived
    /// is not a candidate, and the session sync ends it instead.
    pub fn entorhinal_rekey_candidates(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<RekeyCandidate>, CoreStoreError> {
        let limit = i64::try_from(limit).map_err(err)?;
        // The root a session's sends last used is the one its binding names;
        // a task's bare worktree path may be absent (a managed worker with no
        // worktree of its own), and it is the bind root, not the worktree, that
        // the registration carries.
        let sql = rekey_candidates_sql();
        let rows = self
            .with_read(|conn| {
                conn.prepare(&sql)?
                    .query_map(params![limit, now], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(err)?;
        let mut candidates = Vec::new();
        for (task, session, run_state) in rows {
            let Some(root) = recorded_send_root(run_state.as_deref()) else {
                continue;
            };
            candidates.push(RekeyCandidate {
                task,
                session: format!("{BIND_PREFIX}{session}"),
                project_root: root,
            });
        }
        Ok(candidates)
    }

    /// Record a settled re-registration: the session is never re-registered
    /// again, whatever the outcome.
    pub fn record_entorhinal_rekey_outcome(
        &self,
        session: &str,
        reference: &str,
        outcome: &str,
        detail: Option<&str>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO entorhinal_session_rekey
                   (session, ref, outcome, detail, attempts, retry_due_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 1, NULL, ?5)
                 ON CONFLICT(session) DO UPDATE SET
                   ref = excluded.ref,
                   outcome = excluded.outcome,
                   detail = excluded.detail,
                   attempts = entorhinal_session_rekey.attempts + 1,
                   retry_due_at = NULL,
                   updated_at = excluded.updated_at",
                params![session, reference, outcome, detail, now],
            )
            .map(|_| ())
        })
        .map_err(err)
    }

    /// Record a failed re-registration and when to try again. Never settles it.
    pub fn record_entorhinal_rekey_retry(
        &self,
        session: &str,
        reference: &str,
        error: &str,
        now: i64,
    ) -> Result<i64, CoreStoreError> {
        self.with_conn(|conn| {
            let attempts: i64 = conn
                .query_row(
                    "SELECT attempts FROM entorhinal_session_rekey WHERE session = ?1",
                    [session],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(0);
            let due = now.saturating_add(retry_delay(attempts));
            conn.execute(
                "INSERT INTO entorhinal_session_rekey
                   (session, ref, outcome, detail, attempts, retry_due_at, updated_at)
                 VALUES (?1, ?2, NULL, ?3, 1, ?4, ?5)
                 ON CONFLICT(session) DO UPDATE SET
                   ref = excluded.ref,
                   detail = excluded.detail,
                   attempts = entorhinal_session_rekey.attempts + 1,
                   retry_due_at = excluded.retry_due_at,
                   updated_at = excluded.updated_at
                 WHERE entorhinal_session_rekey.outcome IS NULL",
                params![session, reference, error, due, now],
            )?;
            Ok(due)
        })
        .map_err(err)
    }

    pub fn entorhinal_rekey_record(
        &self,
        session: &str,
    ) -> Result<Option<EntorhinalSyncRecord>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT outcome, NULL, detail, attempts, retry_due_at
                 FROM entorhinal_session_rekey WHERE session = ?1",
                [session],
                |row| {
                    Ok(EntorhinalSyncRecord {
                        outcome: row.get(0)?,
                        ended_at_ms: None,
                        detail: row.get(2)?,
                        attempts: row.get(3)?,
                        retry_due_at: row.get(4)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }
}
