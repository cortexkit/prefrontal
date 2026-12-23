use super::*;
use crate::attribution::Subject;
use cortexkit_store_types::StorageDescriptor;
use rusqlite::{ffi, StatementStatus};
use serde_json::{json, Value};
use std::ffi::{c_int, c_uint, c_void, CStr};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

fn fixture() -> (crate::ScratchDir, StorageDescriptor, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new("sidekick-perf");
    let desc = crate::dev_descriptor("sidekick-perf", scratch.join("store.db").to_string_lossy());
    let store = crate::open_migrated_for_tests(&desc).unwrap();
    (scratch, desc, store)
}

#[test]
fn sidekick_boot_retirement_only_visits_running_requests_and_releases_unresumed_runs() {
    let (_scratch, _desc, store) = fixture();
    store.with_conn(|conn| {
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4000)
             INSERT INTO agent_sidekick_work(request_id,title,status,started_at_ms,ended_at_ms,module_id,caller_session)
             SELECT 'ended-'||i,'history','answered',1,2,'caller','head' FROM n;",
        )?;
        let mut update = conn.prepare(LOSE_RUNNING_SIDEKICKS_SQL)?;
        assert_eq!(update.execute(params![3, "[]"])?, 0);
        let steps = update.get_status(StatementStatus::VmStep);
        assert!(steps < 80, "boot retirement visited ended sidekicks: {steps} VM steps");
        conn.execute_batch(
            "INSERT INTO agent_sidekick_work(request_id,title,status,started_at_ms,module_id,caller_session)
             VALUES ('live','live','running',1,'caller','head'), ('resumed','resumed','running',1,'caller','head');
             INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json,resume_json)
             VALUES ('live','lane-live',1,'{}','{\"root\":\"/sink\"}'),
                    ('resumed','lane-resumed',1,'{}','{\"root\":\"/sink\"}');
             INSERT INTO owned_execution_runner(session_id,run_id,state,moved_at_ms,movement)
             VALUES ('lane-live','run-live','active',1,'created'), ('lane-resumed','run-resumed','active',1,'created');",
        )
    }).unwrap();

    store
        .lose_agent_sidekick_work_on_boot(3, &["resumed".into()])
        .unwrap();
    store.with_read(|conn| {
        let state: (String, i64) = conn.query_row(
            "SELECT status,ended_at_ms FROM agent_sidekick_work WHERE request_id='live'", [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(state, ("lost".into(), 3));
        let resumed: (String, Option<i64>) = conn.query_row(
            "SELECT status,ended_at_ms FROM agent_sidekick_work WHERE request_id='resumed'", [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(resumed, ("running".into(), None));
        let ended: i64 = conn.query_row(
            "SELECT COUNT(*) FROM agent_sidekick_work WHERE status='answered' AND ended_at_ms=2", [],
            |row| row.get(0),
        )?;
        assert_eq!(ended, 4000);
        let receipt: (String, String, i64) = conn.query_row(
            "SELECT project_root,reason,requested_at_ms FROM runner_session_release
             WHERE session_id='lane-live' AND run_id='run-live'", [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        assert_eq!(receipt, ("/sink".into(), "request_finished".into(), 3));
        Ok(())
    }).unwrap();
    assert_eq!(store.list_runner_session_releases().unwrap().len(), 1);
}

#[derive(Default)]
struct FactTrace {
    inserts: AtomicUsize,
    batches: AtomicUsize,
}

unsafe extern "C" fn count_fact_statements(
    _: c_uint,
    context: *mut c_void,
    statement: *mut c_void,
    _: *mut c_void,
) -> c_int {
    // The test keeps the counters alive until the traced connection closes.
    let trace = unsafe { &*context.cast::<FactTrace>() };
    let sql = unsafe { CStr::from_ptr(ffi::sqlite3_sql(statement.cast())) }.to_bytes();
    if sql.starts_with(b"INSERT INTO attribution_fact(") {
        trace.inserts.fetch_add(1, Relaxed);
    } else if sql == crate::attribution::RECORDED_RUN_KEYS_SQL.as_bytes() {
        trace.batches.fetch_add(1, Relaxed);
    }
    0
}

#[test]
fn sidekick_journal_only_attempts_inserts_for_new_corrected_or_missing_runs() {
    let trace = FactTrace::default();
    let (_scratch, desc, store) = fixture();
    store
        .seed_board_boot_agent_for_tests(
            "agent_sidekick",
            "head-a",
            crate::agent_registry::AgentRole::Head,
        )
        .unwrap();
    store
        .record_agent_sidekick_request(
            "req-a",
            "agent_sidekick",
            "fixture",
            None,
            r#"[{"explore":"fixture"}]"#,
            1,
        )
        .unwrap();
    store
        .bind_agent_sidekick_task_session("req-a", 1, "lane-a", "{}")
        .unwrap();

    let mut journal = json!({"turns": (0..8).map(|i| json!({"send_id":format!("send-{i}"),
        "run_id":format!("run-{i}"), "reply":null})).collect::<Vec<_>>(), "submitted":null, "submit_count":0});
    store
        .save_sidekick_lane_journal("req-a", "lane-a", &journal.to_string(), false)
        .unwrap();
    store
        .save_sidekick_lane_submit("lane-a", r#"{"answer":"saved"}"#)
        .unwrap();
    store
        .with_conn(|conn| {
            let status = unsafe {
                ffi::sqlite3_trace_v2(
                    conn.handle(),
                    ffi::SQLITE_TRACE_STMT as c_uint,
                    Some(count_fact_statements),
                    std::ptr::from_ref(&trace).cast_mut().cast(),
                )
            };
            assert_eq!(status, ffi::SQLITE_OK);
            Ok(())
        })
        .unwrap();

    let save = |journal: &Value, completed| {
        store
            .save_sidekick_lane_journal("req-a", "lane-a", &journal.to_string(), completed)
            .unwrap();
        (
            trace.inserts.swap(0, Relaxed),
            trace.batches.swap(0, Relaxed),
        )
    };
    journal["turns"][7]["reply"] = json!("completed");
    assert_eq!(
        save(&journal, true),
        (0, 1),
        "reply-only save must not attempt attribution INSERTs"
    );
    journal["turns"]
        .as_array_mut()
        .unwrap()
        .push(json!({"send_id":"send-8","run_id":"run-new"}));
    assert_eq!(
        save(&journal, false),
        (2, 1),
        "only the new turn records attribution"
    );
    journal["turns"][0]["run_id"] = json!("run-corrected");
    assert_eq!(
        save(&journal, false),
        (2, 1),
        "a corrected ID can occur before known turns"
    );

    journal["turns"][1]["run_id"] = json!("run-legacy");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE agent_sidekick_task_session
                 SET resume_json=json_set(resume_json,'$.turns',json_extract(?1,'$.turns'))
                 WHERE request_id='req-a'",
                [journal.to_string()],
            )
        })
        .unwrap();
    assert_eq!(
        save(&journal, false),
        (2, 1),
        "repair a journal that lacks an older fact"
    );
    drop(store);

    let reopened = crate::open_migrated_for_tests(&desc).unwrap();
    let saved: Value =
        serde_json::from_str(&reopened.sidekick_lane_journals("req-a").unwrap()[0].1).unwrap();
    assert_eq!(saved["turns"], journal["turns"]);
    assert!(saved["submitted"].is_null());
    assert_eq!(saved["submit_count"], 1);
    let facts = reopened.attribution_read(0, 100).unwrap().facts;
    let run_ids: Vec<_> = facts
        .iter()
        .filter_map(|fact| match &fact.subject {
            Subject::Run { run_id, .. } => Some(run_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        run_ids,
        [
            "run-0",
            "run-1",
            "run-2",
            "run-3",
            "run-4",
            "run-5",
            "run-6",
            "run-7",
            "run-new",
            "run-corrected",
            "run-legacy"
        ]
    );
}
