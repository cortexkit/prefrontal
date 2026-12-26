use std::sync::{Arc, Mutex};

use rusqlite::functions::FunctionFlags;

use super::super::tests::fresh_store;
use super::*;

const WORKER_VIEW: &str = "SELECT background_task_id AS owner_id, session_id, run_id,
    CAST(project_root AS TEXT) AS project_root, CAST(runner AS TEXT) AS runner,
    CAST(CASE WHEN runner='broca' THEN runner ELSE COALESCE(harness, runner) END AS TEXT) AS harness
    FROM terminal_worker_runner";
const SIDEKICK_VIEW: &str = "SELECT request_id AS owner_id, session_id, run_id,
    CAST(project_root AS TEXT) AS project_root, CAST(runner AS TEXT) AS runner,
    CAST(harness AS TEXT) AS harness FROM terminal_sidekick_runner";

fn fixture() -> AlfonsoCoreStore {
    let store = fresh_store();
    store
        .with_conn(|conn| conn.execute_batch(include_str!("tests.sql")))
        .unwrap();
    store
}

#[test]
fn startup_candidates_match_terminal_views_and_seed_each_intent_once() {
    let store = fixture();
    let mut actual = store.terminal_cleanup_candidates().unwrap();
    let mut expected = store
        .with_read(|conn| {
            let mut rows = collect_candidates(conn, Owner::Worker, WORKER_VIEW)?;
            rows.extend(collect_candidates(conn, Owner::Sidekick, SIDEKICK_VIEW)?);
            Ok(rows)
        })
        .unwrap();
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
    store.prepare_deferred_migration_indexes().unwrap();
    let mut indexed = store.terminal_cleanup_candidates().unwrap();
    indexed.sort();
    assert_eq!(indexed, expected);
    let mut sessions: Vec<_> = expected.iter().map(|row| row.session_id.as_str()).collect();
    sessions.sort_unstable();
    assert_eq!(
        sessions,
        [
            "lane-default",
            "lane-default",
            "lane-failed",
            "lane-finished-release",
            "lane-finished-release",
            "lane-lost",
            "lane-timed-out",
            "worker-default",
            "worker-empty",
            "worker-explicit",
            "worker-invalid-json",
            "worker-runner-fallback",
        ]
    );

    assert_eq!(store.enqueue_terminal_runner_cleanup(10).unwrap(), 12);
    assert_eq!(store.enqueue_terminal_runner_cleanup(20).unwrap(), 0);
    let ledger = store.list_runner_session_releases().unwrap();
    let mut inserted: Vec<_> = ledger
        .iter()
        .filter(|row| !row.run_id.is_empty())
        .map(|row| {
            assert_eq!((row.requested_at_ms, row.next_attempt_at_ms), (10, 10));
            (
                row.project_root.as_str(),
                row.session_id.as_str(),
                row.run_id.as_str(),
                row.reason.as_str(),
                row.placement.module.as_str(),
                row.placement.harness.as_str(),
            )
        })
        .collect();
    let mut expected_intents: Vec<_> = expected
        .iter()
        .map(|row| {
            (
                row.project_root.as_str(),
                row.session_id.as_str(),
                row.run_id.as_str(),
                row.owner.reason(),
                row.runner.as_str(),
                row.harness.as_str(),
            )
        })
        .collect();
    inserted.sort_unstable();
    expected_intents.sort_unstable();
    assert_eq!(inserted, expected_intents);
}

#[test]
fn startup_worker_candidates_match_view_with_shared_session() {
    let store = fixture();
    store
        .with_conn(|conn| {
            // The production schema makes task sessions unique. Use a copy
            // without that constraint to exercise the view's live-owner guard.
            conn.execute_batch(
                "CREATE TEMP TABLE manager_task AS SELECT * FROM main.manager_task;
                 INSERT INTO temp.manager_task(background_task_id, session_id, task_state)
                    VALUES ('other-owner', 'worker-default', NULL);",
            )?;
            let view: String = conn.query_row(
                "SELECT sql FROM main.sqlite_schema WHERE name='terminal_worker_runner'",
                [],
                |row| row.get(0),
            )?;
            conn.execute_batch(&view.replacen("CREATE VIEW", "CREATE TEMP VIEW", 1))?;
            let mut expected = collect_candidates(conn, Owner::Worker, WORKER_VIEW)?;
            let mut actual =
                collect_candidates(conn, Owner::Worker, &Owner::Worker.discovery_sql(conn)?)?;
            expected.sort();
            actual.sort();
            assert_eq!(actual, expected);
            assert_eq!(actual.len(), 4);
            assert!(!actual.iter().any(|row| row.session_id == "worker-default"));
            Ok(())
        })
        .unwrap();
}

#[test]
fn startup_rechecks_run_owner_and_route_after_discovery() {
    let store = fixture();
    store.prepare_deferred_migration_indexes().unwrap();
    let writes_before = store.writer_access_call_count();
    let candidates = store.terminal_cleanup_candidates().unwrap();
    assert_eq!(store.writer_access_call_count(), writes_before);
    assert_eq!(candidates.len(), 12);
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "UPDATE manager_task SET task_state='running' WHERE session_id='worker-default';
                 UPDATE owned_execution_runner SET run_id='revived-run' WHERE session_id='worker-explicit';
                 UPDATE owned_execution_runner SET ended_at_ms=4 WHERE session_id='worker-empty';
                 INSERT INTO runner_head_binding(agent_id, runner_module, harness, native_session, project_root,
                    model_json, plan_json, plan_identity, created_at_ms, updated_at_ms)
                    VALUES ('new-head', 'broca', 'broca', 'worker-invalid-json', '/root', '{}', '{}', 'plan', 1, 1);
                 UPDATE agent_sidekick_task_session SET request_id='timed_out'
                    WHERE request_id='answered' AND session_id='lane-default';
                 INSERT INTO agent_sidekick_task_session(request_id, session_id, task_position, model_json, resume_json)
                    VALUES ('live', 'lane-failed', 1, '{}', '{\"root\":\"/sink\"}');
                 INSERT INTO runner_session_release(project_root, session_id, reason, requested_at_ms, next_attempt_at_ms)
                    VALUES ('/sink', 'lane-lost', 'request_finished', 5, 5);
                 UPDATE runner_session_release SET harness='new-driver'
                    WHERE session_id='lane-finished-release' AND project_root='/release-root';",
            )
        })
        .unwrap();

    assert_eq!(
        store
            .write_terminal_cleanup_candidates(&candidates, 10)
            .unwrap(),
        4
    );
    let rows = store.list_runner_session_releases().unwrap();
    assert_eq!(
        rows.iter()
            .filter(|row| !row.run_id.is_empty())
            .map(|row| (row.project_root.as_str(), row.session_id.as_str()))
            .collect::<Vec<_>>(),
        [
            ("/other-release-root", "lane-finished-release"),
            ("/parent", "worker-runner-fallback"),
            ("/second-owner", "lane-default"),
            ("/sink", "lane-timed-out"),
        ]
    );
}

#[test]
fn startup_scans_live_runner_index_on_read_and_seeks_on_write() {
    let store = fixture();
    assert!(!store.with_read(|conn| LIVE_RUNNERS.present(conn)).unwrap());
    store.prepare_deferred_migration_indexes().unwrap();
    store
        .with_read(|conn| {
            for owner in [Owner::Worker, Owner::Sidekick] {
                let mut discovery = conn.prepare(&format!(
                    "EXPLAIN QUERY PLAN {}",
                    owner.discovery_sql(conn)?
                ))?;
                let read = discovery
                    .query_map([], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let scans: Vec<_> = read
                    .iter()
                    .filter(|step| step.starts_with("SCAN "))
                    .collect();
                assert!(
                    scans.len() == 1
                        && scans[0].starts_with("SCAN r USING ")
                        && scans[0].ends_with("INDEX owned_execution_runner_live_idx"),
                    "{owner:?}: {read:?}"
                );

                let mut revalidation =
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {}", owner.insert_sql(conn)?))?;
                let write = revalidation
                    .query_map(
                        params![
                            owner.reason(),
                            10,
                            "session",
                            "run",
                            "owner",
                            "/root",
                            "broca",
                            "broca"
                        ],
                        |row| row.get::<_, String>(3),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    write
                        .iter()
                        .any(|step| step.starts_with("SEARCH r ") && step.contains("session_id=?")),
                    "{write:?}"
                );
                assert!(
                    write.iter().all(|step| !step.starts_with("SCAN ")),
                    "{owner:?}: {write:?}"
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn startup_commits_at_most_32_intents_per_writer_checkout() {
    let store = fresh_store();
    let counts = Arc::new(Mutex::new((0, Vec::new())));
    store
        .with_conn_mut(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<65)
                 INSERT INTO owned_execution_runner(session_id, run_id, state, moved_at_ms, movement)
                    SELECT 'session-' || i, 'run', 'active', 1, 'created' FROM n;
                 INSERT INTO manager_task(background_task_id, session_id, task_state, status_snapshot,
                                         time_created, time_updated, parent_directory)
                    SELECT session_id, session_id, 'completed', '{}', 1, 1, '/root'
                    FROM owned_execution_runner LIMIT 34;
                 INSERT INTO agent_sidekick_work(request_id, title, status, started_at_ms, module_id, caller_session)
                    VALUES ('request', 'cleanup', 'answered', 1, 'caller', 'head');
                 INSERT INTO agent_sidekick_task_session(request_id, session_id, task_position, model_json, resume_json)
                    SELECT 'request', session_id, 1, '{}', '{\"root\":\"/root\"}'
                    FROM owned_execution_runner WHERE session_id NOT IN (SELECT session_id FROM manager_task);",
            )?;
            let inserts = Arc::clone(&counts);
            conn.create_scalar_function("count_cleanup_insert", 0, FunctionFlags::SQLITE_UTF8, move |_| {
                inserts.lock().unwrap().0 += 1;
                Ok(rusqlite::types::Null)
            })?;
            conn.execute_batch(
                "CREATE TEMP TRIGGER count_cleanup_insert AFTER INSERT ON main.runner_session_release
                    BEGIN SELECT count_cleanup_insert(); END;",
            )?;
            // This store is private to the test. Replace its change-feed hook
            // to measure actual SQLite commits rather than the batch helper.
            let commits = Arc::clone(&counts);
            conn.commit_hook(Some(move || {
                let mut counts = commits.lock().unwrap();
                let inserted = std::mem::take(&mut counts.0);
                if inserted != 0 {
                    counts.1.push(inserted);
                }
                false
            }))?;
            Ok(())
        })
        .unwrap();
    let writes_before = store.writer_access_call_count();
    assert_eq!(store.enqueue_terminal_runner_cleanup(10).unwrap(), 65);
    let counts = counts.lock().unwrap();
    assert_eq!(counts.0, 0);
    assert_eq!(counts.1.iter().sum::<usize>(), 65);
    assert!(counts.1.iter().all(|&n| n <= 32), "{:?}", counts.1);
    assert_eq!(
        store.writer_access_call_count() - writes_before,
        counts.1.len()
    );
}

#[test]
fn an_agents_expired_release_is_queued_again_unless_a_living_agent_uses_the_chat() {
    use crate::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core::manager::substrate::WorkerPlacement;

    let store = fresh_store();
    let machine = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: "head".into(),
            tag: "fixture".into(),
            role: AgentRole::Head,
            project_id: Some("project".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode2,
                address_json: r#"{"session":"ses_living"}"#.into(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    let placement = WorkerPlacement::new("thalamus-harness", Some("opencode2"));
    for (session, why) in [
        ("ses_retired", reason::AGENT_TERMINAL),
        ("ses_living", reason::AGENT_TERMINAL),
        ("sidekick-old", reason::REQUEST_FINISHED),
    ] {
        store
            .record_placed_runner_session_releases(
                &[("/project".into(), session.into(), placement.clone())],
                why,
                1,
            )
            .unwrap();
        assert!(store
            .finish_runner_session_release("/project", session, "expired", 2)
            .unwrap());
    }

    assert_eq!(store.requeue_expired_agent_releases(10).unwrap(), 1);
    assert_eq!(store.requeue_expired_agent_releases(11).unwrap(), 0);
    let due = store.due_runner_session_releases(10, 10).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].session_id, "ses_retired");
    assert_eq!(due[0].requested_at_ms, 1);
}
