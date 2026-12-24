use super::*;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const NOW: i64 = 100 * DAY_MS;

fn store(name: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(name);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

fn sessions(store: &AlfonsoCoreStore, table: &str) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare(&format!(
                "SELECT DISTINCT session_id FROM {table} ORDER BY session_id"
            ))?
            .query_map([], |row| row.get(0))?
            .collect()
        })
        .unwrap()
}

fn count(store: &AlfonsoCoreStore, sql: &str) -> i64 {
    store
        .with_read(|conn| conn.query_row(sql, [], |row| row.get(0)))
        .unwrap()
}

#[test]
fn unowned_quiet_sessions_and_finalized_task_waits_go_while_owned_rows_stay() {
    let (_scratch, store) = store("stall-row-retention");
    store
        .record_agent_sidekick_work("sk_lane", "agent", "lane", 1)
        .unwrap();
    store
        .bind_agent_sidekick_task_session("sk_lane", 1, "lane-owned", "null")
        .unwrap();
    store
        .record_agent_sidekick_work("sk_request", "agent", "request", 1)
        .unwrap();
    let old = NOW - 2 * DAY_MS;
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "UPDATE agent_sidekick_work SET session_id='request-owned' WHERE request_id='sk_request';
                 INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,session_id)
                   VALUES('bg_owner','running',1,1,'task-owned'),
                         ('bg_live','running',1,1,NULL),
                         ('bg_done','completed',1,1,'task-done'),
                         ('bg_resumable','completed',1,1,'task-resumable');
                 UPDATE manager_task SET finalized_at=2 WHERE background_task_id='bg_done';
                 INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement) VALUES
                   ('orphan-old','run-2','completed',{old},{old},'run_ended'),
                   ('orphan-quiet-today','run-1','completed',{today},{today},'run_ended'),
                   ('task-owned','run-1','completed',{old},{old},'run_ended'),
                   ('lane-owned','run-1','completed',{old},{old},'run_ended'),
                   ('request-owned','run-1','completed',{old},{old},'run_ended'),
                   ('task-resumable','run-1','completed',{old},{old},'run_ended');
                 INSERT INTO owned_execution_seen_run(session_id,run_id) VALUES
                   ('orphan-old','run-1'),('orphan-old','run-2'),('orphan-quiet-today','run-1'),
                   ('task-owned','run-1'),('lane-owned','run-1'),('request-owned','run-1');
                 INSERT INTO owned_execution_tool_wait(session_id,run_id,tool_in_flight_since_ms)
                   SELECT session_id,run_id,moved_at_ms FROM owned_execution_runner;
                 INSERT INTO owned_execution_tool_wait VALUES ('task-done','run-1',{old}),
                   ('already-pruned',NULL,NULL);
                 INSERT INTO owned_execution_movement(kind,execution_id,moved_at_ms,movement) VALUES
                   ('wait:task','bg_done',1,'wait_started'),
                   ('wait:task','bg_gone',1,'wait_started'),
                   ('wait:task','bg_live',1,'wait_started'),
                   ('task','bg_done',1,'commit');",
                today = NOW - 60 * 60_000,
            ))
        })
        .unwrap();

    let pruned = store.prune_unowned_stall_rows(NOW).unwrap();
    // `task bg_done` belongs to a finalized task with no open stall, which the
    // monitor never reads again, so it goes with the wait rows.
    assert_eq!(
        pruned,
        StallRowPrune {
            runners: 1,
            seen_runs: 2,
            movements: 1,
            releases: 0,
            waits: 6
        }
    );
    let kept = [
        "lane-owned",
        "orphan-quiet-today",
        "request-owned",
        "task-owned",
    ];
    assert_eq!(
        sessions(&store, "owned_execution_runner"),
        [kept[0], kept[1], kept[2], kept[3], "task-resumable"]
    );
    assert_eq!(sessions(&store, "owned_execution_seen_run"), kept);
    assert_eq!(sessions(&store, "owned_execution_tool_wait"), kept);
    let movements = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT kind||' '||execution_id FROM owned_execution_movement ORDER BY kind,execution_id",
            )?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(movements, ["wait:task bg_live"]);

    // The sweep reached the end of the rows: the next one waits an hour, and a
    // pass before then neither reads candidates nor takes the writer.
    let writers = store.writer_access_call_count();
    assert_eq!(
        store.prune_unowned_stall_rows(NOW + 1).unwrap(),
        StallRowPrune::default()
    );
    assert_eq!(store.writer_access_call_count(), writers);
    // A day later the session that was quiet only an hour is an orphan too.
    assert_eq!(
        store
            .prune_unowned_stall_rows(NOW + DAY_MS)
            .unwrap()
            .runners,
        1
    );
    assert_eq!(
        sessions(&store, "owned_execution_runner"),
        [
            "lane-owned",
            "request-owned",
            "task-owned",
            "task-resumable"
        ]
    );
}

/// A task's row is never deleted. Its session's runner rows go thirty days after
/// the task's last end; a task that was started again counts from its new end.
#[test]
fn an_ended_tasks_runner_rows_go_thirty_days_after_its_last_end() {
    let (_scratch, store) = store("stall-row-retention-ended-task");
    let ended = NOW - 31 * DAY_MS;
    let recent = NOW - 29 * DAY_MS;
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,time_created,
                    time_updated,started_at,completed_at,session_id) VALUES
                   ('bg_old','completed','completed',1,{ended},1,{ended},'old'),
                   ('bg_recent','completed','completed',1,{recent},1,{recent},'recent'),
                   ('bg_late_run','error','error',1,{ended},1,{ended},'late-run'),
                   ('bg_paused','paused','paused',1,{ended},1,{ended},'paused'),
                   ('bg_revived','running','running',1,{NOW},{NOW},{ended},'revived');
                 INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement) VALUES
                   ('old','run-2','completed',{ended},{ended},'run_ended'),
                   ('recent','run-1','completed',{ended},{ended},'run_ended'),
                   ('late-run','run-1','cancelled',{recent},{ended},'run_ended'),
                   ('paused','run-1','paused',NULL,{ended},'run_started'),
                   ('revived','run-1','completed',{ended},{ended},'run_ended');
                 INSERT INTO owned_execution_seen_run(session_id,run_id)
                   SELECT session_id,'run-1' FROM owned_execution_runner;
                 INSERT INTO owned_execution_seen_run(session_id,run_id) VALUES('old','run-2');",
            ))
        })
        .unwrap();
    let pruned = store.prune_unowned_stall_rows(NOW).unwrap();
    assert_eq!((pruned.runners, pruned.seen_runs), (1, 2));
    let kept = ["late-run", "paused", "recent", "revived"];
    assert_eq!(sessions(&store, "owned_execution_runner"), kept);
    assert_eq!(sessions(&store, "owned_execution_seen_run"), kept);

    // The revived task ends again; its new end starts a new thirty days.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE manager_task SET task_state='completed',status_snapshot='completed',
                    completed_at=?1,time_updated=?1 WHERE background_task_id='bg_revived'",
                [NOW],
            )
        })
        .unwrap();
    store.prune_unowned_stall_rows(NOW + 29 * DAY_MS).unwrap();
    assert_eq!(
        sessions(&store, "owned_execution_runner"),
        ["paused", "revived"]
    );
    store.prune_unowned_stall_rows(NOW + 31 * DAY_MS).unwrap();
    assert_eq!(sessions(&store, "owned_execution_runner"), ["paused"]);
}

#[test]
fn finishing_a_task_clears_its_tool_wait_and_fences_old_watchdog_samples() {
    use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};

    let (_scratch, store) = store("finished-task-tool-wait");
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,time_created,time_updated,started_at,session_id)
         VALUES('bg_task','running','running',1,1,1,'task-session');",
    )).unwrap();
    let row_version = || {
        count(
            &store,
            "SELECT row_version FROM manager_task WHERE background_task_id='bg_task'",
        )
    };
    let observe = |task_started_at, tool_started_at| {
        store
            .record_owned_tool_wait_observed(
                "task-session",
                None,
                Some(tool_started_at),
                None,
                Some(("bg_task", Some(task_started_at))),
            )
            .unwrap()
    };
    assert_eq!(observe(1, 2), "recorded");
    assert!(matches!(
        store
            .update_task_state(
                "bg_task",
                &TaskStateUpdate {
                    task_state: Some("completed".into()),
                    status_snapshot: Some("completed".into()),
                    completed_at: Some(3),
                    ..Default::default()
                },
                row_version(),
                3,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    assert!(sessions(&store, "owned_execution_tool_wait").is_empty());
    assert_eq!(observe(1, 2), "run_fenced");

    assert!(matches!(
        store
            .update_task_state(
                "bg_task",
                &TaskStateUpdate {
                    task_state: Some("running".into()),
                    status_snapshot: Some("running".into()),
                    recovery_state: Some("live".into()),
                    started_at: Some(4),
                    ..Default::default()
                },
                row_version(),
                4,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    assert_eq!(observe(1, 2), "run_fenced");
    assert_eq!(observe(4, 5), "recorded");
    assert_eq!(observe(1, 2), "run_fenced");
    assert_eq!(count(&store, "SELECT tool_in_flight_since_ms FROM owned_execution_tool_wait WHERE session_id='task-session'"), 5);
}

#[test]
fn a_sweep_with_nothing_due_takes_no_writer() {
    let (_scratch, store) = store("stall-row-retention-idle");
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,session_id)
                   VALUES('bg_owner','running',1,1,'task-owned');
                 INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement)
                   VALUES('task-owned','run-1','completed',1,1,'run_ended'),
                         ('orphan-active','run-1','active',NULL,{now},'run_started');
                 INSERT INTO owned_execution_movement(kind,execution_id,moved_at_ms,movement)
                   VALUES('wait:task','bg_owner',1,'wait_started');",
                now = NOW,
            ))
        })
        .unwrap();
    let writers = store.writer_access_call_count();
    assert_eq!(
        store.prune_unowned_stall_rows(NOW).unwrap(),
        StallRowPrune::default()
    );
    assert_eq!(store.writer_access_call_count(), writers);
}

#[test]
fn a_backlog_clears_over_successive_passes_within_the_writer_budget() {
    const ORPHANS: i64 = 12_000;
    const ROWS_PER_WRITE: usize = 128;
    let (_scratch, store) = store("stall-row-retention-backlog");
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,session_id)
                   VALUES('bg_owner','running',1,1,'session-06000-owned');
                 INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement)
                   VALUES('session-06000-owned','run','completed',1,1,'run_ended');
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {ORPHANS})
                 INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement)
                   SELECT printf('session-%05d', i), 'run', 'completed', 1, 1, 'run_ended' FROM n;
                  INSERT INTO owned_execution_seen_run(session_id,run_id)
                    SELECT session_id, 'run' FROM owned_execution_runner;
                  INSERT INTO owned_execution_tool_wait(session_id,run_id,tool_in_flight_since_ms)
                    SELECT session_id, 'run', 1 FROM owned_execution_runner;
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 600)
                 INSERT INTO owned_execution_movement(kind,execution_id,moved_at_ms,movement)
                   SELECT 'wait:task', printf('bg_gone_%03d', i), 1, 'wait_started' FROM n;"
            ))
        })
        .unwrap();
    let mut passes = Vec::new();
    loop {
        let writers_before = store.writer_access_call_count();
        let pruned = store
            .prune_unowned_stall_rows_with_budget(NOW, || {
                // The first candidate always runs; the budget expires before
                // the 129th, regardless of how long SQLite or scheduling takes.
                let mut checks_left = ROWS_PER_WRITE - 1;
                move || match checks_left.checked_sub(1) {
                    Some(left) => {
                        checks_left = left;
                        false
                    }
                    None => true,
                }
            })
            .unwrap();
        let writes = store.writer_access_call_count() - writers_before;
        assert!(writes <= WRITES_PER_PASS, "one pass took {writes} writers");
        // Each seen-run deletion is paired with its runner deletion and does
        // not use a separate candidate slot in the writer.
        assert!(pruned.total() - pruned.seen_runs <= writes * ROWS_PER_WRITE);
        if pruned == StallRowPrune::default() {
            assert_eq!(writes, 0, "an empty pass must not take the writer");
            break;
        }
        passes.push(pruned);
        assert!(passes.len() < 100, "the backlog never cleared: {passes:?}");
    }
    let total = passes
        .iter()
        .fold(StallRowPrune::default(), |sum, pass| StallRowPrune {
            runners: sum.runners + pass.runners,
            seen_runs: sum.seen_runs + pass.seen_runs,
            movements: sum.movements + pass.movements,
            releases: sum.releases + pass.releases,
            waits: sum.waits + pass.waits,
        });
    assert_eq!(
        total,
        StallRowPrune {
            runners: ORPHANS as usize,
            seen_runs: ORPHANS as usize,
            waits: 600 + ORPHANS as usize,
            ..StallRowPrune::default()
        }
    );
    assert!(
        passes.len() > 1,
        "one pass took the whole backlog: {passes:?}"
    );
    assert_eq!(passes[0].runners, WRITES_PER_PASS * ROWS_PER_WRITE);
    assert_eq!(
        sessions(&store, "owned_execution_runner"),
        ["session-06000-owned"]
    );
    assert_eq!(
        count(&store, "SELECT COUNT(*) FROM owned_execution_movement"),
        0
    );
}

#[test]
fn candidate_reads_and_rechecks_seek_indexes() {
    let (_scratch, store) = store("stall-row-retention-plans");
    store
        .with_read(|conn| {
            for sql in [
                RUNNER_PAGE_SQL,
                RUNNER_DELETE_SQL,
                SEEN_RUN_DELETE_SQL,
                MOVEMENT_PAGE_SQL,
                MOVEMENT_DELETE_SQL,
                RELEASE_PAGE_SQL,
                RELEASE_DELETE_SQL,
                WAIT_CANDIDATES_SQL,
                WAIT_DELETE_SQL,
            ] {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let binds = vec![rusqlite::types::Null; stmt.parameter_count()];
                let steps = stmt
                    .query_map(rusqlite::params_from_iter(binds), |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    steps.iter().all(|step| !step.starts_with("SCAN")),
                    "{steps:#?}\n{sql}"
                );
            }
            Ok(())
        })
        .unwrap();
}

fn movement_keys(store: &AlfonsoCoreStore) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT kind||' '||execution_id FROM owned_execution_movement ORDER BY kind,execution_id",
            )?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
}

#[test]
fn movement_rows_go_once_the_stall_monitor_cannot_read_them() {
    let (_scratch, store) = store("stall-row-retention-movements");
    store
        .record_agent_sidekick_work("sk_live", "agent", "request", 1)
        .unwrap();
    let old = NOW - 2 * DAY_MS;
    let today = NOW - 60 * 60_000;
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,session_id)
                   VALUES('bg_live','running',1,1,'task-owned'),
                         ('bg_done','completed',1,1,NULL),
                         ('bg_done_stalled','completed',1,1,NULL);
                 UPDATE manager_task SET finalized_at=2 WHERE background_task_id IN ('bg_done','bg_done_stalled');
                 INSERT INTO owned_execution_stall(kind,execution_id,owner,stalled_since_ms,movement_at_ms,last_notice_at_ms,notice_count,reason)
                   VALUES('task','bg_done_stalled','agent',1,1,1,1,'no_movement');
                 INSERT INTO owned_execution_movement(kind,execution_id,moved_at_ms,movement) VALUES
                   ('session','task-owned',{old},'tool_result'),
                   ('session','orphan-session',{old},'tool_result'),
                   ('session','orphan-recent',{today},'tool_result'),
                   ('task','bg_live',{old},'commit'),
                   ('task','bg_done',{old},'declaration'),
                   ('clock_reset:task','bg_done',{old},'wait_ended'),
                   ('task','bg_done_stalled',{old},'commit'),
                   ('task','bg_done_recent',{today},'commit'),
                   ('sidekick','sk_live',{old},'runner_step'),
                   ('sidekick','sk_gone',{old},'runner_step'),
                   ('consult','ct_gone',{old},'phase_advanced'),
                   ('spec_v2','sp_unread',{old},'runner_step'),
                   ('wait:task','bg_live',{old},'wait_started');"
            ))
        })
        .unwrap();

    let pruned = store.prune_unowned_stall_rows(NOW).unwrap();
    assert_eq!(pruned.movements, 5, "{pruned:?}");
    assert_eq!(
        movement_keys(&store),
        [
            "session orphan-recent",
            "session task-owned",
            "sidekick sk_live",
            "spec_v2 sp_unread",
            "task bg_done_recent",
            "task bg_done_stalled",
            "task bg_live",
            "wait:task bg_live",
        ]
    );
}

#[test]
fn finished_cleanup_rows_go_once_nothing_reads_them() {
    let (_scratch, store) = store("stall-row-retention-releases");
    store
        .record_agent_sidekick_work("sk_lane", "agent", "lane", 1)
        .unwrap();
    store
        .bind_agent_sidekick_task_session("sk_lane", 1, "lane-owned", "null")
        .unwrap();
    let old = NOW - 2 * DAY_MS;
    let today = NOW - 60 * 60_000;
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,session_id)
                   VALUES('bg_live','running',1,1,'live-run');
                 INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement) VALUES
                   ('live-run','run-1','active',NULL,{old},'run_started');
                 INSERT INTO runner_session_release
                   (project_root,session_id,run_id,reason,requested_at_ms,next_attempt_at_ms,finished_at_ms,outcome) VALUES
                   ('/r','ended-run','run-1','task_ended',{old},{old},{old},'cancelled'),
                   ('/r','live-run','run-1','task_ended',{old},{old},{old},'cancelled'),
                   ('/r','orphan-lane','','request_finished',{old},{old},{old},'deleted'),
                   ('/r','lane-owned','','request_finished',{old},{old},{old},'deleted'),
                   ('/r','probe-old','','probe_replaced',{old},{old},{old},'deleted'),
                   ('/r','head-old','','agent_terminal',{old},{old},{old},'deleted'),
                   ('/r','pending-run','run-1','task_ended',{old},{old},NULL,NULL),
                   ('/r','recent-run','run-1','task_ended',{today},{today},{today},'cancelled');"
            ))
        })
        .unwrap();

    let pruned = store.prune_unowned_stall_rows(NOW).unwrap();
    assert_eq!(pruned.releases, 2, "{pruned:?}");
    let kept = store
        .with_read(|conn| {
            conn.prepare("SELECT session_id FROM runner_session_release ORDER BY session_id")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(
        kept,
        [
            "head-old",
            "lane-owned",
            "live-run",
            "pending-run",
            "probe-old",
            "recent-run"
        ]
    );
}

#[test]
fn finished_run_cancels_are_pruned_after_terminal_runner_reports() {
    let (_scratch, store) = store("stall-retention-terminal-run");
    let old = NOW - 2 * DAY_MS;
    for state in [
        "max_steps",
        "budget_exhausted",
        "context_ceiling",
        "cancelled",
        "transform_unavailable",
    ] {
        for started in [false, true] {
            let session = format!("{state}-{started}");
            store
                .with_conn(|c| {
                    // Keep the runner row owned so removing it cannot make the cancel eligible.
                    c.execute(
                        "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,session_id)
                         VALUES(?1,'running',?2,?2,?1)",
                        params![session, old],
                    )?;
                    c.execute(
                        "INSERT INTO runner_session_release
                         (project_root,session_id,run_id,reason,requested_at_ms,next_attempt_at_ms,finished_at_ms,outcome)
                         VALUES('/r',?1,'run','task_ended',?2,?2,?2,'cancelled')",
                        params![session, old + 1],
                    )?;
                    Ok(())
                })
                .unwrap();
            if started {
                store.record_owned_run_start(&session, "run", old).unwrap();
            }
            store
                .observe_owned_runner(&session, "run", state, Some(old), old + 1)
                .unwrap();
            assert!(store.owned_run_ended(&session, "run").unwrap(), "{session}");
        }
    }

    let pruned = store.prune_unowned_stall_rows(NOW).unwrap();
    assert_eq!(pruned.runners, 0, "{pruned:?}");
    assert_eq!(pruned.releases, 10, "{pruned:?}");
    assert!(sessions(&store, "runner_session_release").is_empty());
}

/// Sidekick retention deletes a request thirty days after it ended, and the
/// cascade removes its task sessions. The next stall-row pass then removes
/// every row kept for that session and request.
#[test]
fn pruned_sidekick_work_leaves_no_liveness_rows_behind() {
    let (_scratch, store) = store("stall-row-retention-sidekick");
    let ended = NOW - 31 * DAY_MS;
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "INSERT INTO agent_sidekick_work(request_id,title,status,started_at_ms,ended_at_ms,module_id,caller_session)
                   VALUES ('sk_old','old','answered',{start},{ended},'caller','head');
                 INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json,resume_json)
                   VALUES ('sk_old','sidekick-old',1,'{{}}','{{\"root\":\"/old\"}}');
                 INSERT INTO owned_execution_runner(session_id,run_id,state,ended_at_ms,moved_at_ms,movement)
                   VALUES ('sidekick-old','run-2','completed',{ended},{ended},'runner_step');
                 INSERT INTO owned_execution_seen_run VALUES ('sidekick-old','run-1'),('sidekick-old','run-2');
                 INSERT INTO owned_execution_movement(kind,execution_id,moved_at_ms,movement)
                   VALUES ('sidekick','sk_old',{ended},'tool_result'),('session','sidekick-old',{ended},'tool_result');
                 INSERT INTO runner_session_release
                   (project_root,session_id,run_id,reason,requested_at_ms,next_attempt_at_ms,finished_at_ms,outcome)
                   VALUES ('/old','sidekick-old','','request_finished',{ended},{ended},{ended},'deleted');",
                start = ended - 60_000,
            ))
        })
        .unwrap();
    assert_eq!(store.prune_agent_sidekick_work(NOW, 100).unwrap(), 1);
    let pruned = store.prune_unowned_stall_rows(NOW).unwrap();
    assert_eq!(
        pruned,
        StallRowPrune {
            runners: 1,
            seen_runs: 2,
            movements: 2,
            releases: 1,
            waits: 0
        }
    );
    for table in [
        "owned_execution_runner",
        "owned_execution_seen_run",
        "owned_execution_movement",
        "runner_session_release",
    ] {
        assert_eq!(
            count(&store, &format!("SELECT COUNT(*) FROM {table}")),
            0,
            "{table} keeps rows of the pruned sidekick request"
        );
    }
}
