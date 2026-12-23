use super::*;
use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput, TaskStateUpdate};

/// The end page as it was selected before the open `end` rows became its
/// queue: every bound runner task, through the bound-task index, keeping the
/// ended ones with no `end` row or an unsettled, due one.
fn full_history_end_sql() -> String {
    format!(
        "WITH selected AS MATERIALIZED (
         SELECT task.background_task_id, COALESCE(sync.attempts, 0) > 0 AS retried,
                CASE WHEN COALESCE(sync.attempts, 0) > 0 THEN sync.updated_at
                     ELSE COALESCE(task.finalized_at, task.time_updated) END AS position
         FROM manager_task task
         LEFT JOIN entorhinal_session_sync sync
           ON sync.background_task_id = task.background_task_id AND sync.op = ?1
         WHERE {BROCA_SESSION_TASK}
           AND {SESSION_ENDED_PREDICATE}
           AND (sync.background_task_id IS NULL
                OR (sync.outcome IS NULL AND COALESCE(sync.retry_due_at, 0) <= ?2))
          ORDER BY retried, position ASC, task.background_task_id ASC
          LIMIT ?3)
         SELECT task.* FROM selected
         JOIN manager_task task ON task.background_task_id=selected.background_task_id
         ORDER BY retried, position, selected.background_task_id ASC"
    )
}

fn open_store(name: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(name);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

/// A running Broca worker with a bound session, made through the store writers.
fn runner(store: &AlfonsoCoreStore, id: &str, substrate: Option<&str>, session: bool) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                substrate: substrate.map(str::to_owned),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    if session {
        let version = store.get_task(id).unwrap().unwrap().row_version;
        store
            .set_task_session(id, &format!("ses_{id}"), version, 2)
            .unwrap();
    }
    set_state(store, id, "running", None, 3);
}

fn set_state(store: &AlfonsoCoreStore, id: &str, state: &str, reason: Option<&str>, now: i64) {
    let version = store.get_task(id).unwrap().unwrap().row_version;
    store
        .update_task_state(
            id,
            &TaskStateUpdate {
                task_state: Some(state.into()),
                status_snapshot: Some(state.into()),
                terminal_reason: reason.map(str::to_owned),
                ..Default::default()
            },
            version,
            now,
        )
        .unwrap();
}

fn reclaim(store: &AlfonsoCoreStore, id: &str, now: i64) {
    let version = store.get_task(id).unwrap().unwrap().worktree_version;
    store.mark_worktree_reclaimed(id, version, now).unwrap();
}

fn end_rows(store: &AlfonsoCoreStore, id: &str) -> i64 {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM entorhinal_session_sync WHERE background_task_id=?1 AND op='end'",
                [id],
                |row| row.get(0),
            )
        })
        .unwrap()
}

fn page_ids(store: &AlfonsoCoreStore, now: i64, limit: usize) -> Vec<String> {
    store
        .entorhinal_end_candidates(now, limit)
        .unwrap()
        .into_iter()
        .map(|task| task.background_task_id)
        .collect()
}

/// The page read through the open `end` rows matches the full-history
/// selection, and both name `expected`.
fn assert_same_page(store: &AlfonsoCoreStore, now: i64, expected: &[&str], scenario: &str) {
    let old = full_history_end_sql();
    for limit in [0, 1, 2, 100] {
        let full: Vec<String> = store
            .with_read(|c| {
                c.prepare(&old)?
                    .query_map(params!["end", now, limit], |row| {
                        row.get::<_, String>("background_task_id")
                    })?
                    .collect()
            })
            .unwrap();
        assert_eq!(
            page_ids(store, now, limit as usize),
            full,
            "{scenario}: limit={limit}"
        );
    }
    assert_eq!(page_ids(store, now, 100), expected, "{scenario}");
}

/// Thousands of ended Broca tasks whose ends have all settled, as a long-lived
/// store holds them.
fn settled_history(store: &AlfonsoCoreStore, count: i64) {
    store
        .with_conn(|c| {
            c.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
                 INSERT INTO manager_task(background_task_id,status_snapshot,task_state,substrate,
                     session_id,finalized_at,time_created,time_updated)
                 SELECT printf('bg_hist_%05d', i),'completed','completed','broca',
                     printf('ses_hist_%05d', i),i,1,i FROM n",
                [count],
            )?;
            c.execute(
                "INSERT INTO entorhinal_session_sync
                   (background_task_id,op,outcome,ended_at_ms,attempts,updated_at)
                 SELECT background_task_id,'end','ended',finalized_at,1,finalized_at
                 FROM manager_task WHERE background_task_id LIKE 'bg_hist_%'",
                [],
            )
        })
        .unwrap();
}

#[test]
fn end_page_from_open_rows_matches_the_full_history_selection() {
    let (_scratch, store) = open_store("entorhinal-end-queue-equivalence");
    settled_history(&store, 2_000);
    for id in ["bg_live_a", "bg_live_b", "bg_live_c", "bg_live_d"] {
        runner(&store, id, Some("broca"), true);
    }
    const NOW: i64 = 1_000_000;

    // Before the open-end index is built the page reads the same rows.
    assert_same_page(&store, NOW, &[], "steady state, index not built");
    store.prepare_deferred_migration_indexes().unwrap();
    assert_same_page(&store, NOW, &[], "steady state");

    // A settled task's end is queued by the write that settles it.
    set_state(&store, "bg_live_a", "completed", None, 10);
    assert_same_page(&store, NOW, &[], "completed but revivable");
    assert!(store.mark_finalized("bg_live_a", 20).unwrap());
    assert_same_page(&store, NOW, &["bg_live_a"], "one newly ended task");

    // A failed end waits for its retry, then comes after unattempted ends.
    let due = store
        .record_entorhinal_sync_retry("bg_live_a", EntorhinalSyncOp::End, "busy", 30)
        .unwrap();
    assert_same_page(&store, due - 1, &[], "retry not yet due");
    assert_same_page(&store, due, &["bg_live_a"], "one due retry");

    // A cancel ends the session only once its checkout is reclaimed.
    set_state(&store, "bg_live_b", "cancelled", Some("cancelled"), 40);
    assert_same_page(&store, due, &["bg_live_a"], "cancelled, checkout kept");
    reclaim(&store, "bg_live_b", 50);
    assert_same_page(
        &store,
        due,
        &["bg_live_b", "bg_live_a"],
        "cancelled and reclaimed",
    );

    // A circuit-breaker cancel can still take a follow-up.
    set_state(
        &store,
        "bg_live_c",
        "cancelled",
        Some("circuit_breaker"),
        60,
    );
    reclaim(&store, "bg_live_c", 70);
    assert_same_page(&store, due, &["bg_live_b", "bg_live_a"], "circuit breaker");
}

#[test]
fn end_page_reads_only_open_end_rows() {
    let (_scratch, store) = open_store("entorhinal-end-queue-plan");
    // A large history of settled tasks must not make the end-page query scan it.
    settled_history(&store, 26_220);
    store.prepare_deferred_migration_indexes().unwrap();
    store
        .with_read(|c| {
            let sql = end_candidates_sql();
            let plan = c
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(params!["end", 100, 100], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let step = |prefix: &str| plan.iter().position(|line| line.starts_with(prefix));
            let open_rows = step("SEARCH sync USING INDEX entorhinal_session_sync_open_end (op=?)")
                .unwrap_or_else(|| panic!("the open end rows drive the page: {plan:?}"));
            let task = step(
                "SEARCH task USING COVERING INDEX manager_task_entorhinal_candidates_idx (substrate=? AND background_task_id=?",
            )
            .unwrap_or_else(|| panic!("each task is found by key: {plan:?}"));
            assert!(open_rows < task, "{plan:?}");
            assert!(
                !plan.iter().any(|line| line.starts_with("SCAN task")
                    || line.ends_with("manager_task_entorhinal_candidates_idx (substrate=?)")),
                "the bound-task history must not drive the page: {plan:?}"
            );

            // Cost of a pass that finds nothing due, over the settled history.
            let steps = |sql: &str| -> rusqlite::Result<i32> {
                let mut statement = c.prepare(sql)?;
                let rows = statement
                    .query_map(params!["end", 100, 100], |_| Ok(()))?
                    .count();
                assert_eq!(rows, 0);
                Ok(statement.get_status(rusqlite::StatementStatus::VmStep))
            };
            let (full, open) = (steps(&full_history_end_sql())?, steps(&sql)?);
            eprintln!("end page over 26220 settled ends: full history {full} VM steps, open rows {open}");
            assert!(open * 20 < full, "full history {full} VM steps, open rows {open}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn each_way_of_ending_a_runner_session_queues_one_end_row() {
    let (_scratch, store) = open_store("entorhinal-end-queue-writers");

    // Settled, discarded and rejected work all stamp `finalized_at`.
    runner(&store, "bg_finalized", Some("broca"), true);
    set_state(&store, "bg_finalized", "completed", None, 10);
    assert_eq!(
        end_rows(&store, "bg_finalized"),
        0,
        "completed work is revivable"
    );
    assert!(store.mark_finalized("bg_finalized", 20).unwrap());
    assert_eq!(end_rows(&store, "bg_finalized"), 1);

    // A cancel, then the reclaim that removes its checkout.
    runner(&store, "bg_cancel_reclaim", Some("thalamus-opencode"), true);
    set_state(
        &store,
        "bg_cancel_reclaim",
        "cancelled",
        Some("cancelled"),
        10,
    );
    assert_eq!(end_rows(&store, "bg_cancel_reclaim"), 0, "checkout kept");
    reclaim(&store, "bg_cancel_reclaim", 20);
    assert_eq!(end_rows(&store, "bg_cancel_reclaim"), 1);

    // A reclaim, then the cancel.
    runner(&store, "bg_reclaim_cancel", Some("broca"), true);
    reclaim(&store, "bg_reclaim_cancel", 10);
    assert_eq!(end_rows(&store, "bg_reclaim_cancel"), 0, "still running");
    set_state(
        &store,
        "bg_reclaim_cancel",
        "cancelled",
        Some("cancelled"),
        20,
    );
    assert_eq!(end_rows(&store, "bg_reclaim_cancel"), 1);

    // A circuit-breaker cancel can take a follow-up, so it is not an end.
    runner(&store, "bg_breaker", Some("broca"), true);
    set_state(
        &store,
        "bg_breaker",
        "cancelled",
        Some("circuit_breaker"),
        10,
    );
    reclaim(&store, "bg_breaker", 20);
    assert_eq!(end_rows(&store, "bg_breaker"), 0);

    // Only bound runner sessions are ended through a task's row.
    runner(&store, "bg_other_host", None, true);
    set_state(&store, "bg_other_host", "completed", None, 10);
    assert!(store.mark_finalized("bg_other_host", 20).unwrap());
    assert_eq!(end_rows(&store, "bg_other_host"), 0);
    runner(&store, "bg_late_bind", Some("broca"), false);
    set_state(&store, "bg_late_bind", "error", None, 10);
    assert!(store.mark_finalized("bg_late_bind", 20).unwrap());
    assert_eq!(end_rows(&store, "bg_late_bind"), 0, "no session to end");
    let version = store.get_task("bg_late_bind").unwrap().unwrap().row_version;
    store
        .set_task_session("bg_late_bind", "ses_late", version, 30)
        .unwrap();
    assert_eq!(end_rows(&store, "bg_late_bind"), 1, "bound after it ended");

    // Ending again neither adds a row nor reopens a settled one.
    store
        .record_entorhinal_sync_outcome(
            "bg_cancel_reclaim",
            EntorhinalSyncOp::End,
            &EntorhinalSyncOutcome::Ended { ended_at_ms: 25 },
            None,
            25,
        )
        .unwrap();
    assert!(store.mark_finalized("bg_cancel_reclaim", 30).unwrap());
    assert!(!store.mark_finalized("bg_finalized", 40).unwrap());
    set_state(
        &store,
        "bg_reclaim_cancel",
        "cancelled",
        Some("cancelled"),
        40,
    );
    for id in ["bg_finalized", "bg_cancel_reclaim", "bg_reclaim_cancel"] {
        assert_eq!(end_rows(&store, id), 1, "{id}");
    }
    let settled = store
        .entorhinal_sync_record("bg_cancel_reclaim", EntorhinalSyncOp::End)
        .unwrap()
        .unwrap();
    assert_eq!(settled.outcome.as_deref(), Some("ended"));
    assert_eq!(settled.attempts, 1);
    assert_eq!(
        store
            .entorhinal_sync_record("bg_finalized", EntorhinalSyncOp::End)
            .unwrap(),
        Some(EntorhinalSyncRecord {
            outcome: None,
            ended_at_ms: None,
            detail: None,
            attempts: 0,
            retry_due_at: None,
        }),
        "a queued end has no attempt yet"
    );
}

#[test]
fn backfill_queues_ended_runner_sessions_without_an_end_row() {
    let (_scratch, store) = open_store("entorhinal-end-queue-backfill");
    for (id, substrate, session, state, finalized, reclaimed, reason) in [
        (
            "bg_finalized",
            Some("broca"),
            Some("s1"),
            "completed",
            Some(5),
            None,
            None,
        ),
        (
            "bg_cancel_reclaimed",
            Some("thalamus-opencode"),
            Some("s2"),
            "cancelled",
            None,
            Some(6),
            Some("cancelled"),
        ),
        (
            "bg_breaker",
            Some("broca"),
            Some("s3"),
            "cancelled",
            None,
            Some(6),
            Some("circuit_breaker"),
        ),
        (
            "bg_cancel_kept",
            Some("broca"),
            Some("s4"),
            "cancelled",
            None,
            None,
            None,
        ),
        (
            "bg_live",
            Some("broca"),
            Some("s5"),
            "completed",
            None,
            None,
            None,
        ),
        (
            "bg_unbound",
            Some("broca"),
            Some(""),
            "completed",
            Some(5),
            None,
            None,
        ),
        (
            "bg_other_host",
            None,
            Some("s6"),
            "completed",
            Some(5),
            None,
            None,
        ),
        (
            "bg_settled",
            Some("broca"),
            Some("s7"),
            "completed",
            Some(5),
            None,
            None,
        ),
    ] {
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,substrate,
                         session_id,finalized_at,worktree_reclaimed_at,terminal_reason,time_created,time_updated)
                     VALUES (?1,?2,?2,?3,?4,?5,?6,?7,1,2)",
                    params![id, state, substrate, session, finalized, reclaimed, reason],
                )
            })
            .unwrap();
    }
    store
        .record_entorhinal_sync_outcome(
            "bg_settled",
            EntorhinalSyncOp::End,
            &EntorhinalSyncOutcome::NotFound,
            None,
            9,
        )
        .unwrap();
    // The hourly sweep runs the migration's statement and reports what it queued.
    assert_eq!(store.sweep_unqueued_entorhinal_ends(10).unwrap(), 2);
    assert!(!store.entorhinal_end_sweep_due(10 + 3_599_999).unwrap());
    assert!(store.entorhinal_end_sweep_due(10 + 3_600_000).unwrap());
    assert_eq!(store.sweep_unqueued_entorhinal_ends(20).unwrap(), 0);
    let queued: Vec<(String, Option<String>, i64)> = store
        .with_read(|c| {
            c.prepare(
                "SELECT background_task_id, outcome, updated_at FROM entorhinal_session_sync
                 WHERE op='end' ORDER BY background_task_id",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect()
        })
        .unwrap();
    assert_eq!(
        queued,
        [
            ("bg_cancel_reclaimed".to_owned(), None, 2),
            ("bg_finalized".to_owned(), None, 5),
            ("bg_settled".to_owned(), Some("not_found".to_owned()), 9),
        ]
    );
}
