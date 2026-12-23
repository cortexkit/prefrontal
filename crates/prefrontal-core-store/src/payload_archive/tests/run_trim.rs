use super::*;
use crate::inbox::adopt_b::LEGACY_QUEUE_OWNED_SQL;
use crate::payload_archive::{
    self,
    tests::{seed, store},
    BATCH_BYTES, BATCH_ROWS,
};
use crate::ScratchDir;
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::json;

fn send(id: &str, plan: Value) -> Value {
    json!({
        "send_id":id,"project_root":"/recorded/root","scope":{"scope_ref":"scope","scope_epoch":1},
        "request":{"plan":plan,"structured_output":{"mode":"submit_tool"}},
    })
}

fn scan(store: &AlfonsoCoreStore, id: &str) -> Value {
    store
        .with_read(|c| {
            let raw: String = c.query_row(
                "SELECT substrate_run_scan_json FROM manager_task WHERE background_task_id=?1",
                [id],
                |r| r.get(0),
            )?;
            payload_archive::parse(&raw)
        })
        .unwrap()
}

fn plan(store: &AlfonsoCoreStore, id: &str) -> Option<String> {
    store.task_recorded_plan(id).unwrap().unwrap().plan_json
}

fn queued(store: &AlfonsoCoreStore) -> [bool; 4] {
    ["queued", "unknown", "steer", "absent"].map(|id| {
        store
            .with_read(|c| c.query_row(LEGACY_QUEUE_OWNED_SQL, [id], |r| r.get(0)))
            .unwrap()
    })
}

#[test]
fn archive_and_trim_preserve_recorded_plan_root_queue_and_recovery() {
    let scratch = ScratchDir::new("archive-send-projection");
    let store = store(&scratch);
    seed(&store, "task", false);
    let older = send("old-send", json!({"senders":["old plan"]}));
    let latest = send("latest-send", json!({"senders":["kept plan"]}));
    let legacy_scan = json!({
        "_core_archive_projection":1,"active_run_id":null,"latest_run_id":"latest",
        "last_send":latest,"run_sends":{"earlier":older,"latest":latest},
        "queued_send_ids":["queued"],"unknown_send_ids":["unknown"],"pending_steers":[{"send_id":"steer"}],
        "mason_initial_run_id":"latest","mason_initial_started_at":1,"mason_run_anchors":{"latest":1},
        "mason_submissions":{"earlier":{"started_at":1}},"mason_submit_tool":null,
        "abort_initiated":false,"session_executions":[{"raw_session":"session-task","run_ids":["latest"]}],
        "plan":{"baseline":{}},
    });
    let mut full = legacy_scan.clone();
    full.as_object_mut()
        .unwrap()
        .remove("_core_archive_projection");
    full["run_sends"]["earlier"]["request"]["message"] = json!("cold body");
    full["run_sends"]["earlier"]["unused"] = json!("not send evidence");
    store.with_conn(|c| {
        c.execute("UPDATE manager_task SET agent='mason',substrate='broca',task_state='running',recovery_state='live',started_at=1,substrate_run_json=?1 WHERE background_task_id='task'", [full.to_string()])?;
        for id in ["queued", "unknown", "steer", "absent"] {
            c.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at)
                VALUES(?1,'task','prompt_session','session-task','owner',0,'{}','sent_pending',1)", [id])?;
        }
        Ok(())
    }).unwrap();

    let bind_root = &store.entorhinal_rekey_candidates(10, 4).unwrap()[0].project_root;
    assert_eq!(bind_root, "/recorded/root");
    let before_plan = plan(&store, "task");
    assert_eq!(before_plan, Some(latest["request"]["plan"].to_string()));
    assert_eq!(queued(&store), [true, true, true, false]);
    let recovery = store.list_mason_report_recovery_tasks().unwrap();
    assert_eq!(recovery.len(), 1);

    store
        .with_conn(|c| {
            c.execute(
                "UPDATE manager_task SET finalized_at=2 WHERE background_task_id='task'",
                [],
            )
        })
        .unwrap();
    assert_eq!(
        store
            .with_conn(|c| payload_archive::move_batch(c, BATCH_ROWS, BATCH_BYTES))
            .unwrap()
            .moved,
        1
    );
    let fresh = scan(&store, "task");
    assert_eq!(fresh["last_send"], latest);
    assert_eq!(fresh["last_send"]["project_root"], bind_root.as_str());
    for (run, original) in [("earlier", &older), ("latest", &latest)] {
        let mut expected = original.clone();
        expected["request"].as_object_mut().unwrap().remove("plan");
        assert_eq!(fresh["run_sends"][run], expected);
    }
    assert_eq!(plan(&store, "task"), before_plan);
    assert_eq!(queued(&store), [true, true, true, false]);
    assert_eq!(store.list_mason_report_recovery_tasks().unwrap(), recovery);
    assert!(
        store.entorhinal_rekey_candidates(10, 4).unwrap().is_empty(),
        "finalized sessions are not rekey candidates"
    );

    store.with_conn(|c| c.execute("UPDATE manager_task SET substrate_run_scan_json=?1 WHERE background_task_id='task'", [legacy_scan.to_string()])).unwrap();
    let archived_body = store
        .get_task("task")
        .unwrap()
        .unwrap()
        .substrate_run_json
        .unwrap();
    assert_eq!(payload_archive::parse(&archived_body).unwrap(), full);
    let digest = |store: &AlfonsoCoreStore| {
        store.with_read(|c| c.query_row("SELECT structural_sha256 FROM manager_task_run_structure WHERE background_task_id='task'", [], |r| r.get::<_,Option<String>>(0))).unwrap()
    };
    let stored_digest = crate::task_run_observation::structural_digest(Some(&full.to_string()));
    store
        .with_conn(|c| crate::task_run_observation::remember_structure(c, "task", &stored_digest))
        .unwrap();
    assert_eq!(plan(&store, "task"), before_plan);
    assert_eq!(queued(&store), [true, true, true, false]);
    assert_eq!(store.list_mason_report_recovery_tasks().unwrap(), recovery);
    assert!(!step(&store).unwrap().pending);
    assert_eq!(scan(&store, "task"), fresh);
    assert_eq!(plan(&store, "task"), before_plan);
    assert_eq!(queued(&store), [true, true, true, false]);
    assert_eq!(store.list_mason_report_recovery_tasks().unwrap(), recovery);
    assert_eq!(digest(&store).as_deref(), Some(stored_digest.as_str()));
    assert_eq!(
        store
            .get_task("task")
            .unwrap()
            .unwrap()
            .substrate_run_json
            .as_deref(),
        Some(archived_body.as_str())
    );
}

#[test]
fn archive_preserves_recorded_plan_fallback_and_refreshed_precedence() {
    let scratch = ScratchDir::new("archive-send-plan-fallback");
    let store = store(&scratch);
    let chosen = json!({"senders":["binary-first plan"]});
    let refreshed = json!({"senders":["refreshed plan"]});
    for (id, last, refresh) in [
        ("fallback", Value::Null, Value::Null),
        ("refreshed", send("last", Value::Null), refreshed.clone()),
    ] {
        seed(&store, id, true);
        let run = json!({"last_send":last,"refreshed_plan":refresh,"run_sends":{
            "z":send("z", json!({"senders":["later plan"]})),"b":send("b", chosen.clone()),"a":send("a", Value::Null)
        }});
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET substrate_run_json=?2 WHERE background_task_id=?1",
                    params![id, run.to_string()],
                )
            })
            .unwrap();
    }
    assert_eq!(plan(&store, "fallback"), Some(chosen.to_string()));
    assert_eq!(plan(&store, "refreshed"), Some(refreshed.to_string()));
    assert_eq!(
        store
            .with_conn(|c| payload_archive::move_batch(c, BATCH_ROWS, BATCH_BYTES))
            .unwrap()
            .moved,
        2
    );
    assert_eq!(plan(&store, "fallback"), Some(chosen.to_string()));
    assert_eq!(plan(&store, "refreshed"), Some(refreshed.to_string()));
    let fallback = scan(&store, "fallback");
    assert_eq!(fallback["run_sends"]["b"]["request"]["plan"], chosen);
    for key in ["a", "z"] {
        assert!(fallback["run_sends"][key]["request"].get("plan").is_none());
    }
    let projection = scan(&store, "refreshed");
    assert!(projection["last_send"]["request"].get("plan").is_none());
    assert!(projection["run_sends"]
        .as_object()
        .unwrap()
        .values()
        .all(|send| send["request"].get("plan").is_none()));
}

fn legacy_scan(last_bytes: usize, send_bytes: usize) -> String {
    json!({
        "_core_archive_projection":1,
        "plan":{"baseline":"b".repeat(1_470)},
        "mason_submissions":{"run":{"report":{"value":"m".repeat(4_669)}}},
        "last_send":send("send",json!({"senders":"l".repeat(last_bytes)})),
        "run_sends":{"run":send("send",json!({"senders":"s".repeat(send_bytes)}))},
    })
    .to_string()
}

fn measured_pass(store: &AlfonsoCoreStore, byte_limit: usize) -> Progress {
    let batch = store
        .with_read(|c| prepare(c, PAGE_ROWS, byte_limit))
        .unwrap()
        .unwrap();
    let rewritten = batch.rewrites.len();
    let (progress, hold) = store
        .with_conn(|c| {
            let start = std::time::Instant::now();
            let progress = publish(c, batch)?;
            Ok((progress, start.elapsed()))
        })
        .unwrap();
    println!(
        "archive trim: scanned={} bytes={} rewritten={rewritten} writer_hold_ms={:.3}",
        progress.examined,
        progress.bytes,
        hold.as_secs_f64() * 1_000.0
    );
    progress
}

fn free_pages(store: &AlfonsoCoreStore) -> i64 {
    store
        .with_read(|c| c.query_row("PRAGMA freelist_count", [], |r| r.get(0)))
        .unwrap()
}

#[test]
fn trim_is_bounded_resumes_and_releases_pages_without_vacuum() {
    let scratch = ScratchDir::new("archive-trim-pages");
    let db = store(&scratch);
    let avg = legacy_scan(44_000, 57_900);
    let max = legacy_scan(79_000, 79_000);
    for n in 0..13 {
        seed(&db, &format!("task-{n:02}"), true);
    }
    assert_eq!(
        db.with_conn(|c| payload_archive::move_batch(c, 13, BATCH_BYTES))
            .unwrap()
            .moved,
        13
    );
    db.with_conn(|c| {
        c.execute("UPDATE manager_task SET substrate_run_scan_json=CASE WHEN background_task_id<'task-08' THEN ?1 ELSE ?2 END", params![avg, max])?;
        let explain: String = c.query_row(&format!("EXPLAIN QUERY PLAN {PAGE_SQL}"), params!["task-00", 4], |r| r.get(3))?;
        assert!(explain.contains("SEARCH manager_task USING INDEX manager_task_archive_present"), "not an indexed seek: {explain}");
        Ok(())
    }).unwrap();
    let before = free_pages(&db);
    let first = measured_pass(&db, PAGE_BYTES);
    assert_eq!(
        (first.examined, first.bytes, first.pending),
        (4, avg.len() * 4, true)
    );
    assert!(scan(&db, "task-03")["run_sends"]["run"]["request"]
        .get("plan")
        .is_none());
    assert!(scan(&db, "task-04")["run_sends"]["run"]["request"]
        .get("plan")
        .is_some());
    drop(db);

    let db = store(&scratch);
    let resumed = measured_pass(&db, PAGE_BYTES);
    assert_eq!(
        (resumed.examined, resumed.bytes, resumed.pending),
        (4, avg.len() * 4, true)
    );
    assert!(scan(&db, "task-07")["run_sends"]["run"]["request"]
        .get("plan")
        .is_none());
    assert!(scan(&db, "task-08")["run_sends"]["run"]["request"]
        .get("plan")
        .is_some());
    assert_eq!(measured_pass(&db, PAGE_BYTES).examined, 4);
    let oversized = measured_pass(&db, 1);
    assert_eq!(
        (oversized.examined, oversized.bytes, oversized.pending),
        (1, max.len(), true)
    );
    assert!(!measured_pass(&db, BATCH_BYTES).pending);
    assert!(
        free_pages(&db) > before,
        "trim must return overflow pages to SQLite"
    );
    println!(
        "archive trim: freelist before={before} after={}",
        free_pages(&db)
    );

    for n in 0..13 {
        let projected = scan(&db, &format!("task-{n:02}"));
        assert!(projected["run_sends"]["run"]["request"]
            .get("plan")
            .is_none());
        assert!(projected["last_send"]["request"].get("plan").is_some());
    }
    drop(db);
    let db = store(&scratch);
    let writers = db.writer_access_call_count();
    let done = step(&db).unwrap();
    assert_eq!((done.examined, done.pending), (0, false));
    assert_eq!(db.writer_access_call_count(), writers);
    db.with_conn(|c| {
        c.execute(
            "UPDATE payload_archive_state SET run_trim_after_task=NULL,run_trim_done=0",
            [],
        )
    })
    .unwrap();
    let replay = db
        .with_read(|c| prepare(c, PAGE_ROWS, PAGE_BYTES))
        .unwrap()
        .unwrap();
    assert_eq!(replay.progress.examined, 4);
    assert!(
        replay.rewrites.is_empty(),
        "replaying a trimmed range must not touch the task rows"
    );
}
