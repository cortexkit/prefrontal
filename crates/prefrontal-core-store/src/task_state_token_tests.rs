//! The store's task-state queries against every state token core writes.
//!
//! Core writes a task row's `task_state` from the state machine's lifecycle tokens and its
//! `status_snapshot` from the public status tokens, plus `stalled_suspect` (the public face of
//! a running row whose liveness is being probed). Each query family below asks whether a row
//! is finished, or finished without completing, by listing tokens in SQL. These tests hold
//! each family to the state machine's own answer for every token core writes, so a list that
//! drops or adds a token goes red here.

use prefrontal_core::manager::store::{ManagerTaskStore, UnreviewedDeliveryStore};
use prefrontal_core::manager::task_record::{RecordTaskEvaluationInput, RecordTaskInput};
use prefrontal_core::manager::task_state::{
    public_status_token, state_token, CanonicalTaskState as S,
};
use rusqlite::{params, Connection};

use crate::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
    TerminalWorkItemCloseOutcome, STRANDED_EXECUTION_CANDIDATES_SQL,
    TRY_CLEAR_TERMINAL_CHILD_CASCADE_SQL,
};

/// One pairing of tokens core writes to a task row.
pub(crate) struct WrittenState {
    pub task_state: &'static str,
    pub status_snapshot: &'static str,
    pub state: S,
}

impl WrittenState {
    pub fn terminal(&self) -> bool {
        self.state.is_terminal()
    }

    /// A short name that is unique among the written states, for row ids.
    pub fn label(&self) -> String {
        format!("{}_{}", self.task_state, self.status_snapshot)
    }
}

/// Every lifecycle state with the public status core writes beside it, and the running row
/// under a liveness probe.
pub(crate) fn core_written_states() -> Vec<WrittenState> {
    // An exhaustive match: a new lifecycle state fails to compile here until it is listed.
    let listed = |state: S| match state {
        S::Pending
        | S::Starting
        | S::Running
        | S::Completing
        | S::DetachedPending
        | S::DetachedRunning
        | S::Completed
        | S::Error
        | S::Cancelled
        | S::Interrupt => state,
    };
    let mut states = [
        S::Pending,
        S::Starting,
        S::Running,
        S::Completing,
        S::DetachedPending,
        S::DetachedRunning,
        S::Completed,
        S::Error,
        S::Cancelled,
        S::Interrupt,
    ]
    .map(listed)
    .into_iter()
    .map(|state| WrittenState {
        task_state: state_token(state),
        status_snapshot: public_status_token(state.public_status()),
        state,
    })
    .collect::<Vec<_>>();
    states.push(WrittenState {
        task_state: "running",
        status_snapshot: "stalled_suspect",
        state: S::Running,
    });
    states
}

fn open_store(label: &str) -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new(&format!("prefrontal-task-state-{label}"));
    let path = scratch.path().join("core.sqlite");
    let store = open_migrated_for_tests(&dev_descriptor(
        "task-state-token-test",
        path.to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

/// A task row as core leaves it in `state`: a finished row carries its completion time.
fn insert_task(
    connection: &Connection,
    id: &str,
    directory: &str,
    state: &WrittenState,
    at: i64,
) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO manager_task
           (background_task_id,parent_session_id,parent_directory,task_state,status_snapshot,
            recovery_state,completed_at,time_created,time_updated)
         VALUES (?1,'ses_owner',?2,?3,?4,?5,?6,?7,?7)",
        params![
            id,
            directory,
            state.task_state,
            state.status_snapshot,
            if state.terminal() { "terminal" } else { "live" },
            state.terminal().then_some(at),
            at
        ],
    )?;
    Ok(())
}

fn insert_item(
    connection: &Connection,
    id: &str,
    title: &str,
    status: &str,
    at: i64,
) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO work_items (id,type,title,status,created_by,created_at,updated_at)
         VALUES (?1,'task',?2,?3,'ses_owner',?4,?4)",
        params![id, title, status, at],
    )?;
    Ok(())
}

fn insert_execution(
    connection: &Connection,
    item: &str,
    task: &str,
    directory: &str,
    at: i64,
) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO work_item_executions (id,work_item_id,background_task_id,created_at,origin_directory)
         VALUES (?1,?2,?3,?4,?5)",
        params![format!("wex_{task}"), item, task, at, directory],
    )?;
    Ok(())
}

/// A completed delivery declaration snapshotted for the task's current run.
fn insert_delivery(connection: &Connection, task: &str, at: i64) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO manager_task_result
           (background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
         VALUES (?1,1,?2,?3,'ses_worker')",
        params![
            task,
            "<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>",
            at
        ],
    )?;
    Ok(())
}

/// A parent's terminal child cascade clears only once the child it admitted is finished.
#[test]
fn child_cascade_clears_only_once_its_admitted_child_is_finished() {
    let (_scratch, store) = open_store("child-cascade");
    for state in core_written_states() {
        let label = state.label();
        let (parent, child, session) = (
            format!("bg_parent_{label}"),
            format!("bg_child_{label}"),
            format!("ses_parent_{label}"),
        );
        let cleared = store
            .with_conn(|connection| {
                connection.execute(
                    "INSERT INTO manager_terminal_child_cascade(parent_task_id,parent_session_id,created_at)
                     VALUES (?1,?2,100)",
                    params![parent, session],
                )?;
                insert_task(connection, &child, "/project", &state, 50)?;
                connection.execute(
                    "UPDATE manager_task SET parent_session_id=?2 WHERE background_task_id=?1",
                    params![child, session],
                )?;
                connection.execute(TRY_CLEAR_TERMINAL_CHILD_CASCADE_SQL, params![parent])
            })
            .unwrap();
        assert_eq!(cleared == 1, state.terminal(), "{label}");
    }
}

/// Closing standalone work in review waits until its task is finished.
#[test]
fn closing_standalone_work_waits_for_a_finished_task() {
    let (_scratch, store) = open_store("close-terminal");
    for state in core_written_states() {
        let label = state.label();
        let (item, task) = (format!("wi_close_{label}"), format!("bg_close_{label}"));
        store
            .with_conn(|connection| {
                insert_item(connection, &item, "close", "in_progress", 10)?;
                insert_task(connection, &task, "/project", &state, 20)?;
                insert_execution(connection, &item, &task, "/project", 10)
            })
            .unwrap();
        let outcome = store
            .close_terminal_work_item(
                &RecordTaskEvaluationInput {
                    background_task_id: task.clone(),
                    outcome: "discarded".into(),
                    created_at: 30,
                    ..Default::default()
                },
                store.get_task(&task).unwrap().unwrap().started_at,
            )
            .unwrap();
        let expected = if state.terminal() {
            TerminalWorkItemCloseOutcome::Closed
        } else {
            TerminalWorkItemCloseOutcome::TaskActive
        };
        assert_eq!(outcome, expected, "{label}");
    }
}

/// An operator launch key is adopted while its task is unfinished. Once the task finished
/// without a delivery, the key is released for a fresh launch, and that launch records the
/// finished run as the one it relaunched.
#[test]
fn an_operator_launch_key_is_released_only_by_a_finished_task() {
    let (_scratch, store) = open_store("operator-launch");
    for state in core_written_states() {
        let label = state.label();
        let key = format!("key_{label}");
        let (first, retry) = (format!("bg_launch_{label}"), format!("bg_relaunch_{label}"));
        let (first_item, retry_item) =
            (format!("wi_launch_{label}"), format!("wi_relaunch_{label}"));
        store
            .with_conn(|connection| {
                insert_item(connection, &first_item, "launch", "in_progress", 1)?;
                insert_item(connection, &retry_item, "relaunch", "open", 1)
            })
            .unwrap();
        let launch = |id: &str| RecordTaskInput {
            background_task_id: id.into(),
            parent_session_id: Some("ses_caller".into()),
            parent_directory: Some("/project".into()),
            task_state: Some("pending".into()),
            status_snapshot: "pending".into(),
            ..Default::default()
        };
        store
            .record_task_with_operator_launch(&launch(&first), Some(&first_item), &key, 10)
            .unwrap();
        store
            .with_conn(|connection| {
                connection.execute(
                    "UPDATE manager_task SET task_state=?2,status_snapshot=?3 WHERE background_task_id=?1",
                    params![first, state.task_state, state.status_snapshot],
                )
            })
            .unwrap();
        let adopted = store
            .adopt_operator_launch("ses_caller", &key)
            .unwrap()
            .map(|task| task.background_task_id);
        let dead = store
            .dead_operator_launch("ses_caller", &key)
            .unwrap()
            .map(|task| task.background_task_id);
        let (task, readopted) = store
            .record_task_with_operator_launch(&launch(&retry), Some(&retry_item), &key, 20)
            .unwrap();
        let relaunch_recorded: bool = store
            .with_conn(|connection| {
                connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM work_execution_relaunch
                      WHERE prior_background_task_id=?1 AND relaunched_background_task_id=?2)",
                    params![first, retry],
                    |row| row.get(0),
                )
            })
            .unwrap();
        if state.terminal() {
            assert_eq!(
                (adopted, dead.as_deref()),
                (None, Some(first.as_str())),
                "{label}"
            );
            assert_eq!(
                (task.background_task_id.as_str(), readopted),
                (retry.as_str(), false),
                "{label}"
            );
            assert!(relaunch_recorded, "{label}");
        } else {
            assert_eq!(
                (adopted.as_deref(), dead),
                (Some(first.as_str()), None),
                "{label}"
            );
            assert_eq!(
                (task.background_task_id.as_str(), readopted),
                (first.as_str(), true),
                "{label}"
            );
            assert!(!relaunch_recorded, "{label}");
        }
    }
}

/// A late delivery declaration is appended only to a finished task.
#[test]
fn a_late_delivery_declaration_is_recorded_only_for_a_finished_task() {
    let (_scratch, store) = open_store("late-declaration");
    for state in core_written_states() {
        let label = state.label();
        let task = format!("bg_declare_{label}");
        store
            .with_conn(|connection| insert_task(connection, &task, "/project", &state, 20))
            .unwrap();
        let recorded = store
            .record_terminal_delivery_result(
                &task,
                "<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>",
                "ses_worker",
                30,
            )
            .unwrap();
        assert_eq!(recorded, state.terminal(), "{label}");
    }
}

/// The board counts an unfinished run as running and a finished run with a result as
/// awaiting settlement; the unsettled-execution list holds exactly the finished runs.
#[test]
fn board_summary_and_unsettled_list_split_running_from_finished_runs() {
    let (_scratch, store) = open_store("board-summary");
    // A standalone item stays `open` while its worker runs; a campaign slice doesn't.
    for (state, status) in ["in_progress", "open"].into_iter().flat_map(|status| {
        core_written_states()
            .into_iter()
            .map(move |state| (state, status))
    }) {
        let label = format!("{}-{status}", state.label());
        let directory = format!("/project/{label}");
        let (item, task) = (format!("wi_board_{label}"), format!("bg_board_{label}"));
        let summary = store
            .with_conn(|connection| {
                insert_item(connection, &item, "board", status, 10)?;
                insert_task(connection, &task, &directory, &state, 20)?;
                insert_execution(connection, &item, &task, &directory, 10)?;
                insert_delivery(connection, &task, 30)?;
                crate::work_graph::board_work_summary_conn(connection, &directory)
            })
            .unwrap();
        let expected = if state.terminal() { (0, 1) } else { (1, 0) };
        assert_eq!(
            (summary.running, summary.awaiting_settle),
            expected,
            "{label}"
        );
        let unsettled = store
            .list_unsettled_work_executions(None, Some(&directory))
            .unwrap()
            .into_iter()
            .map(|execution| execution.background_task_id)
            .collect::<Vec<_>>();
        let expected = if state.terminal() { vec![task] } else { vec![] };
        assert_eq!(unsettled, expected, "{label}");
    }
}

/// Stranded-execution repair considers an unfinished run whose delivery is stale; a
/// finished, unfinalized run belongs to settlement instead.
#[test]
fn stranded_repair_considers_only_an_unfinished_run() {
    let (_scratch, store) = open_store("stranded");
    let states = core_written_states();
    let candidates = store
        .with_conn(|connection| {
            for state in &states {
                let label = state.label();
                let (item, task) = (format!("wi_strand_{label}"), format!("bg_strand_{label}"));
                insert_item(connection, &item, "stranded", "in_progress", 10)?;
                insert_task(connection, &task, "/project", state, 20)?;
                insert_execution(connection, &item, &task, "/project", 10)?;
                insert_delivery(connection, &task, 30)?;
            }
            let sql = crate::startup_indexes::STRANDED_TASKS
                .sql(connection, STRANDED_EXECUTION_CANDIDATES_SQL)?;
            let mut statement = connection.prepare(&sql)?;
            let rows = statement
                .query_map(
                    params![i64::MAX, 1_000, Option::<String>::None, 0_i64],
                    |row| row.get::<_, String>(0),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .unwrap();
    for state in &states {
        let task = format!("bg_strand_{}", state.label());
        assert_eq!(candidates.contains(&task), !state.terminal(), "{task}");
    }
}

#[test]
fn stranded_repair_prefilter_preserves_candidates_and_pagination() {
    let (_scratch, store) = open_store("stranded-prefilter");
    let legacy_sql = include_str!("../tests/fixtures/legacy_stranded_execution_candidates.sql");
    store
        .with_conn(|connection| {
            let running = WrittenState {
                task_state: "running",
                status_snapshot: "running",
                state: S::Running,
            };
            let completed = WrittenState {
                task_state: "completed",
                status_snapshot: "completed",
                state: S::Completed,
            };
            let cancelled = WrittenState {
                task_state: "cancelled",
                status_snapshot: "cancelled",
                state: S::Cancelled,
            };
            let error = WrittenState {
                task_state: "error",
                status_snapshot: "error",
                state: S::Error,
            };
            let mismatch = WrittenState {
                status_snapshot: "running",
                ..error
            };
            let insert = |id: &str,
                          state: &WrittenState,
                          finalized: Option<i64>,
                          delivery: Option<i64>,
                          item_status: &str|
             -> rusqlite::Result<()> {
                let item = format!("wi_{id}");
                insert_item(connection, &item, id, item_status, 10)?;
                insert_task(connection, id, "/project", state, 20)?;
                insert_execution(connection, &item, id, "/project", 20)?;
                if let Some(at) = delivery {
                    insert_delivery(connection, id, at)?;
                }
                if let Some(at) = finalized {
                    connection.execute(
                        "UPDATE manager_task SET finalized_at=?2 WHERE background_task_id=?1",
                        params![id, at],
                    )?;
                }
                Ok(())
            };
            // One transaction, so that seeding does not wait for the disk per row.
            connection.execute_batch("BEGIN")?;
            for n in 0..500 {
                insert(
                    &format!("history-{n:03}"),
                    if n % 2 == 0 { &cancelled } else { &error },
                    Some(40),
                    None,
                    "open",
                )?;
            }
            insert("stale", &running, None, Some(40), "open")?;
            insert("fresh", &running, None, Some(81), "open")?;
            insert("live-no-delivery", &running, None, None, "open")?;
            insert("recent", &completed, Some(100), Some(40), "open")?;
            insert("old", &completed, Some(99), Some(40), "open")?;
            insert(
                "no-parent-notice-or-delivery",
                &completed,
                Some(100),
                None,
                "open",
            )?;
            insert("unfinalized-completed", &completed, None, Some(40), "open")?;
            insert("settled", &running, None, Some(40), "done")?;
            insert("mismatch", &mismatch, Some(40), None, "open")?;
            connection.execute_batch("COMMIT")?;
            let query = |sql: &str,
                         limit: i64,
                         cursor: Option<&str>|
             -> rusqlite::Result<
                Vec<(String, i64, Option<String>, String, i64, bool)>,
            > {
                connection
                    .prepare(sql)?
                    .query_map(params![80_i64, limit, cursor, 100_i64], |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    })?
                    .collect()
            };
            let unindexed = crate::startup_indexes::STRANDED_TASKS
                .sql(connection, STRANDED_EXECUTION_CANDIDATES_SQL)?;
            connection.execute_batch(include_str!(
                "startup_indexes/772_stranded_execution_task_source.sql"
            ))?;
            for (limit, cursor, ids) in [
                (32, None, &["mismatch", "recent", "stale"][..]),
                (2, None, &["mismatch", "recent"][..]),
                (2, Some("recent"), &["stale"][..]),
            ] {
                let optimized = query(STRANDED_EXECUTION_CANDIDATES_SQL, limit, cursor)?;
                assert_eq!(optimized, query(&unindexed, limit, cursor)?);
                assert_eq!(optimized, query(legacy_sql, limit, cursor)?);
                assert_eq!(
                    optimized
                        .iter()
                        .map(|row| row.0.as_str())
                        .collect::<Vec<_>>(),
                    ids
                );
            }
            Ok(())
        })
        .unwrap();
}

/// The unreviewed-delivery reminder lists a finished run that declared a delivery, and a
/// run that errored or was interrupted without one; an unfinished run is never listed.
#[test]
fn unreviewed_deliveries_list_finished_runs_and_flag_undeclared_failures() {
    let (_scratch, store) = open_store("unreviewed");
    for state in core_written_states() {
        for declared in [false, true] {
            let label = format!("{}_{declared}", state.label());
            let directory = format!("/project/{label}");
            let (item, task) = (format!("wi_review_{label}"), format!("bg_review_{label}"));
            store
                .with_conn(|connection| {
                    insert_item(connection, &item, "review", "in_progress", 10)?;
                    insert_task(connection, &task, &directory, &state, 100)?;
                    if declared {
                        connection.execute(
                            "UPDATE manager_task SET terminal_reason='completed_with_delivery',
                               completed_at=100 WHERE background_task_id=?1",
                            params![task],
                        )?;
                    }
                    insert_execution(connection, &item, &task, &directory, 50)
                })
                .unwrap();
            let listed = store
                .list_unreviewed_deliveries(&directory, 0, 1_000)
                .unwrap()
                .first()
                .map(|row| row.failed_undeclared);
            let expected = if declared {
                state.terminal().then_some(false)
            } else {
                matches!(state.state, S::Error | S::Interrupt).then_some(true)
            };
            assert_eq!(listed, expected, "{label}");
        }
    }
}

/// The standalone work list keeps an unfinished run whatever its age and drops a run that
/// finished before the one-day history window.
#[test]
fn standalone_work_list_keeps_only_unfinished_runs_past_the_history_window() {
    let (_scratch, store) = open_store("standalone");
    let now = 10 * 86_400_000;
    for state in core_written_states() {
        let label = state.label();
        let directory = format!("/project/{label}");
        let (item, task) = (format!("wi_list_{label}"), format!("bg_list_{label}"));
        store
            .with_conn(|connection| {
                insert_item(connection, &item, "standalone", "in_progress", 1_000)?;
                insert_task(connection, &task, &directory, &state, 1_000)?;
                insert_execution(connection, &item, &task, &directory, 1_000)
            })
            .unwrap();
        let listed = store
            .list_scoped_work_items("standalone", None, Some(&directory), now)
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>();
        let expected = if state.terminal() { vec![] } else { vec![item] };
        assert_eq!(listed, expected, "{label}");
    }
}
