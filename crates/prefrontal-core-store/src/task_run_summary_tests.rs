use super::*;
use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
use serde_json::{json, Value};

fn store() -> AlfonsoCoreStore {
    let scratch = crate::ScratchDir::new("task-run-summary");
    let descriptor = crate::dev_descriptor(
        "task-run-summary",
        scratch.path().join("store.db").to_string_lossy(),
    );
    crate::open_migrated_for_tests(&descriptor)
        .unwrap()
        .with_test_scratch(scratch)
}

/// A running task whose run document holds every key the summary keeps, plus
/// two recorded sends whose requests are the bulk of a real document.
fn seed(store: &AlfonsoCoreStore) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_summary".into(),
                parent_session_id: Some("head".into()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let request = json!({"prompt": "x".repeat(4096), "tools": ["a", "b"]});
    let run = json!({
        "active_run_id": "run-2",
        "latest_run_id": "run-1",
        "ended_run": {"runId": "run-1", "state": "completed", "sinceMs": 5},
        "last_account_admission_at": 7,
        "last_send_refusal": {"send_id": "send-1", "at": 3},
        "run_sends": {
            "run-1": {"send_id": "send-1", "request": request},
            "run-2": {"send_id": "send-2", "request": request},
        },
        "send_requests": {"send-1": request, "send-2": request},
    });
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json=?1,progress_json='{\"slot_prompt\":null}'
                 WHERE background_task_id='bg_summary'",
                [run.to_string()],
            )?;
            // Start without an observation overlay; one test adds its own.
            c.execute(
                "DELETE FROM manager_task_run_heartbeat WHERE background_task_id='bg_summary'",
                [],
            )
        })
        .unwrap();
}

fn reduced(store: &AlfonsoCoreStore) -> (ManagerTaskRecord, Value) {
    let Some(TaskRunSummary::Reduced(task)) = store.task_run_summary("bg_summary").unwrap() else {
        panic!("the task is not archived");
    };
    let run = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    (task, run)
}

/// The kept keys present in the run a full task read hydrates.
fn kept_from_full_read(store: &AlfonsoCoreStore) -> Value {
    let full = store.get_task("bg_summary").unwrap().unwrap();
    let run: Value = serde_json::from_str(full.substrate_run_json.as_deref().unwrap()).unwrap();
    let kept: serde_json::Map<String, Value> = ["active_run_id", "latest_run_id", "ended_run"]
        .into_iter()
        .filter_map(|key| Some((key.to_owned(), run.get(key)?.clone())))
        .collect();
    Value::Object(kept)
}

#[test]
fn the_summary_keeps_the_run_keys_a_full_read_hydrates() {
    let store = store();
    seed(&store);
    let (task, run) = reduced(&store);
    assert_eq!(run, kept_from_full_read(&store));
    assert_eq!(run["latest_run_id"], "run-1");
    assert_eq!(run["ended_run"]["runId"], "run-1");
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(task.substrate.as_deref(), Some("broca"));
    assert_eq!(task.parent_session_id.as_deref(), Some("head"));
    assert_eq!(
        task.progress_json.as_deref(),
        Some("{\"slot_prompt\":null}")
    );
}

/// A heartbeat overlay replaces every observation key, including one it
/// leaves out, exactly as a full read merges it.
#[test]
fn the_summary_takes_the_run_keys_from_the_observation_overlay() {
    let store = store();
    seed(&store);
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO manager_task_run_heartbeat(background_task_id,run_observation_json,time_updated)
                 VALUES('bg_summary','{\"active_run_id\":\"run-2\"}',9)
                 ON CONFLICT(background_task_id) DO UPDATE SET run_observation_json=excluded.run_observation_json",
                [],
            )
        })
        .unwrap();
    let (_, run) = reduced(&store);
    assert_eq!(run, kept_from_full_read(&store));
    assert_eq!(run, json!({"active_run_id": "run-2"}));
}

/// A finished task's work state no longer reads its run, so the summary
/// leaves the run document unread.
#[test]
fn a_finalized_task_without_an_overlay_reads_no_run_keys() {
    let store = store();
    seed(&store);
    store.mark_finalized("bg_summary", 20).unwrap();
    let (task, run) = reduced(&store);
    assert_eq!(task.finalized_at, Some(20));
    assert_eq!(run, json!({}));
}

/// Moving a finished task's run to the archive leaves its summary readable
/// without the archive. Once the task is open again, its run counts, so the
/// caller has to restore it.
#[test]
fn only_an_open_tasks_archived_run_needs_a_full_read() {
    let store = store();
    seed(&store);
    store.mark_finalized("bg_summary", 20).unwrap();
    let archived = store
        .with_conn(|c| {
            crate::payload_archive::move_batch(c, 10, 8 * 1024 * 1024)?;
            c.query_row(
                "SELECT substrate_run_archive_sha256 IS NOT NULL FROM manager_task
                 WHERE background_task_id='bg_summary'",
                [],
                |row| row.get::<_, bool>(0),
            )
        })
        .unwrap();
    assert!(archived);
    let Some(TaskRunSummary::Reduced(task)) = store.task_run_summary("bg_summary").unwrap() else {
        panic!("a finished task's summary needs no archived run");
    };
    assert_eq!(task.finalized_at, Some(20));
    assert_eq!(task.substrate_run_json, None);

    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET finalized_at=NULL WHERE background_task_id='bg_summary'",
                [],
            )
        })
        .unwrap();
    assert_eq!(
        store.task_run_summary("bg_summary").unwrap(),
        Some(TaskRunSummary::Archived)
    );
}

#[test]
fn a_run_that_is_not_an_object_reads_as_no_run_and_a_missing_task_as_none() {
    let store = store();
    seed(&store);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json='[1]' WHERE background_task_id='bg_summary'",
                [],
            )
        })
        .unwrap();
    let Some(TaskRunSummary::Reduced(task)) = store.task_run_summary("bg_summary").unwrap() else {
        panic!("the task is not archived");
    };
    assert_eq!(task.substrate_run_json, None);
    assert_eq!(store.task_run_summary("bg_missing").unwrap(), None);
}

#[test]
fn details_reads_only_small_run_and_execution_projections() {
    let store = store();
    crate::agent_details_fixtures::seed(&store).unwrap();
    let request = json!({"prompt": "large run payload ".repeat(65_536)});
    let run = json!({
        "active_run_id": "active",
        "latest_run_id": "latest",
        "last_send_refusal": {"send_id":"send-1", "reason":"capacity", "at":9},
        "run_sends": {"latest":{"send_id":"send-1", "request":request},
                      "middle":{"send_id":"send-2", "request":request}}
    });
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='bg_broca'",
                [run.to_string()],
            )?;
            Ok(())
        })
        .unwrap();

    let task = store.details_task_run_summary("bg_broca").unwrap().unwrap();
    let projection = task.substrate_run_json.unwrap();
    assert!(
        projection.len() < 512,
        "the task read included a retained send payload"
    );
    let projection: Value = serde_json::from_str(&projection).unwrap();
    assert_eq!(
        projection["run_sends"],
        json!({"latest":{"send_id":"send-1", "request":null}})
    );
    assert_eq!(projection["last_send_refusal"]["at"], 9);

    let projection: String = store
        .with_read(|c| {
            c.query_row(
                include_str!("agent_details_executions.sql"),
                [r#"[{"source":"work_item","id":"wi_bg_broca"}]"#],
                |r| r.get(3),
            )
        })
        .unwrap();
    assert!(
        projection.len() < 512,
        "execution query returned the full run document"
    );
    let executions =
        crate::agent_details::task_session_executions("session-bg_broca", Some(&projection));
    assert_eq!(executions.len(), 1);
    assert_eq!(executions[0].raw_session, "session-bg_broca");
    assert_eq!(executions[0].run_ids, ["middle", "active", "latest"]);
}

const EXECUTIONS_SQL: &str = include_str!("agent_details_executions.sql");
const FULL_RUN_EXECUTIONS_SQL: &str =
    include_str!("agent_details_executions_before_projection.sql");

fn execution_rows(
    conn: &rusqlite::Connection,
    sql: &str,
    requested: &str,
) -> rusqlite::Result<Vec<Vec<rusqlite::types::Value>>> {
    let mut statement = conn.prepare(sql)?;
    let columns = statement.column_count();
    let rows = statement.query_map([requested], |row| {
        (0..columns).map(|i| row.get(i)).collect()
    })?;
    rows.collect()
}

fn active_run_with_send_body(bytes: usize) -> String {
    json!({
        "run_id": null,
        "active_run_id": "latest",
        "latest_run_id": "latest",
        "mason_run_anchors": {"middle": 320, "old-run": 310},
        "session_executions": [
            {"raw_session":"old-session", "run_ids":["old-run"]},
            {"raw_session":"old-session", "run_ids":["old-run", "another-old-run"]},
            {"raw_session":null, "run_ids":[]}
        ],
        "run_sends": {"old-run":null, "latest":{"request":{"text":"x".repeat(bytes)}}}
    })
    .to_string()
}

#[test]
fn details_execution_projection_matches_full_run_rows_in_order() {
    use rusqlite::{params, types::Value as SqlValue};

    let store = store();
    crate::agent_details_fixtures::seed(&store).unwrap();
    crate::agent_details_fixtures::seed_executions(&store).unwrap();
    store.with_conn(|conn| {
        conn.execute("UPDATE manager_task SET substrate_run_json=?1
                      WHERE background_task_id='bg_broca'", [active_run_with_send_body(8192)])?;
        conn.execute("UPDATE manager_task SET finalized_at=295,substrate_run_json=?1
                      WHERE background_task_id='bg_broca_first'", [json!({
            "mason_initial_run_id":"run-sid-first-1", "latest_run_id":"run-sid-first-2",
            "run_sends":{"run-sid-first-2":{"request":{"text":"x".repeat(600_000)}}}
        }).to_string()])?;
        let archive = crate::payload_archive::move_batch(conn, 10, 8 * 1024 * 1024)?;
        assert_eq!((archive.moved, archive.quarantined), (1, 0));
        assert!(conn.query_row(
            "SELECT substrate_run_scan_json IS NOT NULL AND substrate_run_archive_sha256 IS NOT NULL
             FROM manager_task WHERE background_task_id='bg_broca_first'", [], |row| row.get::<_, bool>(0)
        )?);
        conn.execute("INSERT INTO manager_task_run_heartbeat(background_task_id,run_observation_json,time_updated)
                      VALUES('bg_broca','{\"active_run_id\":\"heartbeat-run\"}',350)
                      ON CONFLICT(background_task_id) DO UPDATE SET run_observation_json=excluded.run_observation_json", [])?;
        conn.execute("INSERT INTO runner_session_release(project_root,session_id,run_id,reason,requested_at_ms,
                        next_attempt_at_ms,finished_at_ms,outcome,runner,harness)
                      VALUES('/fixture','old-session','','test',340,340,350,'deleted','broca','broca')", [])?;
        for (i, run) in [None, Some("null"), Some("[1]"), Some("{unterminated"), Some("{run_id:'json5'}")].into_iter().enumerate() {
            conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,
                          status_snapshot,time_created,time_updated,substrate_run_json)
                          VALUES(?1,'head-a',?1,'running',100,100,?2)", params![format!("bg_empty_{i}"),run])?;
        }
        Ok(())
    }).unwrap();

    let mut requested = vec![
        json!({"source":"work_item","id":"wi_bg_broca"}),
        json!({"source":"verdict","id":"ct_athena"}),
        json!({"source":"sidekick","id":"sk_research"}),
    ];
    requested.extend((0..5).map(|i| json!({"source":"task","id":format!("bg_empty_{i}")})));
    let requested = serde_json::to_string(&requested).unwrap();
    store
        .with_read(|conn| {
            let rows = execution_rows(conn, EXECUTIONS_SQL, &requested)?;
            assert_eq!(
                rows,
                execution_rows(conn, FULL_RUN_EXECUTIONS_SQL, &requested)?
            );
            assert_eq!(rows.len(), 11);
            assert_eq!(rows[0][2], SqlValue::Text("bg_broca_first".into()));
            assert_eq!(rows[1][2], SqlValue::Text("session-bg_broca".into()));
            assert_eq!(
                rows[1][8],
                SqlValue::Text(r#"["old-session","old-session"]"#.into())
            );
            assert!(rows[6..].iter().all(|row| row[3] == SqlValue::Null));
            Ok(())
        })
        .unwrap();

    let work = store
        .agent_details_work("agent_aaaaaaaa", None, 50)
        .unwrap();
    let item = work.iter().position(|row| row.id == "wi_bg_broca").unwrap();
    let executions = store.agent_details_executions(&work).unwrap();
    let [retry, previous, current] = executions[item].as_slice() else {
        panic!("{:?}", executions[item])
    };
    assert_eq!(retry.run_ids, ["run-sid-first-1", "run-sid-first-2"]);
    assert_eq!(previous.raw_session, "old-session");
    assert_eq!(previous.run_ids, ["old-run", "another-old-run"]);
    assert!(previous.released);
    assert_eq!(current.raw_session, "session-bg_broca");
    assert!(current.run_ids.iter().any(|id| id == "heartbeat-run"));
    assert!(!current.run_ids.iter().any(|id| id == "old-run"));
}

#[cfg(target_os = "linux")]
fn thread_write_bytes() -> u64 {
    // SQLite's TEMPBUF_SPILL counter tracks sorters and the attached temp DB,
    // not the separate pager of an ephemeral CTE table. Linux counts writes
    // through that pager too, including on a memory-backed filesystem.
    std::fs::read_to_string("/proc/thread-self/io")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("wchar:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

#[cfg(target_os = "linux")]
#[test]
fn details_execution_temp_writes_stay_flat_as_send_bodies_grow() {
    let store = store();
    crate::agent_details_fixtures::seed(&store).unwrap();
    let requested =
        serde_json::to_string(&vec![json!({"source":"task","id":"bg_broca"}); 8]).unwrap();
    let measure = |bytes| {
        store.with_conn(|conn| {
            conn.execute_batch("PRAGMA temp_store=FILE; PRAGMA temp.cache_size=-32;")?;
            conn.execute("UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='bg_broca'",
                         [active_run_with_send_body(bytes)])?;
            let before = thread_write_bytes();
            let new = execution_rows(conn, EXECUTIONS_SQL, &requested)?;
            let between = thread_write_bytes();
            assert_eq!(new, execution_rows(conn, FULL_RUN_EXECUTIONS_SQL, &requested)?);
            let after = thread_write_bytes();
            Ok((new, between - before, after - between))
        }).unwrap()
    };
    let (small, small_projected, small_full) = measure(32);
    let (large, large_projected, large_full) = measure(1024 * 1024);
    assert_eq!(small, large);
    assert_eq!(small.len(), 8);
    assert_eq!((small_projected, large_projected), (0, 0));
    assert!(
        large_full > small_full + 1024 * 1024,
        "full-input control did not spill: {small_full} -> {large_full} bytes"
    );
}
