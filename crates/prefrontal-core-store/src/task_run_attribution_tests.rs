//! Attribution recorded by worker run writes: a write records only the session
//! and run facts that are missing, worked out before the writer is taken.

use crate::attribution::{
    session_subject, Subject, OWNER_FALLBACKS, TASK_FACT_BUILDS, TASK_FACT_READS,
};
use crate::AlfonsoCoreStore;
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::{json, Value};
use std::os::raw::{c_int, c_uint, c_void};
use std::sync::atomic::{AtomicU64, Ordering};

fn store() -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("task-run-attribution");
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "task-run-attribution",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

/// A Broca worker run whose sends started `runs` runs, each kept in
/// `mason_run_anchors`; `payload` stands for any other structural field.
fn run(runs: usize, payload: usize) -> Value {
    let anchors: serde_json::Map<String, Value> = (0..runs)
        .map(|n| (format!("run-{n}"), json!(1_000 + n as i64)))
        .collect();
    let latest = format!("run-{}", runs - 1);
    json!({
        "mason_initial_run_id": "run-0",
        "active_run_id": latest,
        "latest_run_id": latest,
        "mason_run_anchors": anchors,
        "payload": payload,
    })
}

fn seed(store: &AlfonsoCoreStore, raw: &Value) {
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO manager_task(background_task_id,session_id,parent_session_id,owner_provider_id,
                   launch_idempotency_key,substrate,agent,status_snapshot,task_state,recovery_state,
                   time_created,time_updated,started_at,progress_json,worktree_json,substrate_run_json)
                 VALUES('task','session','parent','broca','launch','broca','mason','running','running','live',
                   1,2,1,'{}','{}',?1)",
                [raw.to_string()],
            )
            .map(|_| ())
        })
        .unwrap();
}

fn persist(store: &AlfonsoCoreStore, raw: &Value, at: i64) {
    store
        .set_task_substrate_run_json("task", Some(&raw.to_string()), at)
        .unwrap();
}

fn facts(store: &AlfonsoCoreStore) -> i64 {
    store
        .with_read(|c| c.query_row("SELECT count(*) FROM attribution_fact", [], |r| r.get(0)))
        .unwrap()
}

fn seed_owners(store: &AlfonsoCoreStore) {
    store
        .with_conn(|c| {
            c.execute_batch(
                r#"INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
                 VALUES('owner','broca','broca','head-session','/work','{}','{}','plan',1,1),
                       ('fallback','broca','broca','parent','/work','{}','{}','fallback-plan',1,1);
                 INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('task','task','owner',1);
                 UPDATE manager_task SET worktree_json='{"projectId":"project","projectIdProvisional":false}',
                    routing_json='{"consumer":"worker-consumer"}' WHERE background_task_id='task';"#,
            )
        })
        .unwrap();
}

fn attribution_reads(work: impl FnOnce()) -> (usize, usize, usize) {
    TASK_FACT_READS.with(|count| count.set(0));
    TASK_FACT_BUILDS.with(|count| count.set(0));
    OWNER_FALLBACKS.with(|count| count.set(0));
    work();
    (
        TASK_FACT_READS.with(|count| count.get()),
        TASK_FACT_BUILDS.with(|count| count.get()),
        OWNER_FALLBACKS.with(|count| count.get()),
    )
}

fn broca_run(id: &str) -> Subject {
    Subject::Run {
        harness: "broca".into(),
        run_id: id.into(),
    }
}

#[test]
fn control_frames_attribute_new_run_ids_once_and_skip_all_reads_for_steady_runs() {
    let store = store();
    seed(&store, &run(3, 0));
    seed_owners(&store);
    let mut overlay = json!({"active_run_id":"active", "latest_run_id":"latest"});

    let reads = attribution_reads(|| {
        store
            .set_task_run_overlay("task", overlay.clone(), 10)
            .unwrap();
    });
    assert_eq!(
        reads,
        (2, 1, 0),
        "one build, a field recheck, and no fallback when the owner is explicit"
    );
    let recorded = store.attribution_read(0, 100).unwrap().facts;
    let worker = session_subject("broca", "broca", "alfonso:session");
    assert_eq!(recorded.len(), 3);
    assert_eq!(recorded[0].subject, worker);
    assert_eq!(
        recorded[0].parent,
        Some(session_subject("broca", "broca", "head-session"))
    );
    assert_eq!(recorded[0].effective_from_ms, 1);
    for (fact, id) in recorded[1..].iter().zip(["active", "latest"]) {
        assert_eq!(fact.subject, broca_run(id));
        assert_eq!(fact.parent.as_ref(), Some(&worker));
        assert_eq!(fact.effective_from_ms, 10);
    }
    for fact in &recorded {
        assert_eq!(fact.alfonso.as_deref(), Some("owner"));
        assert_eq!(fact.workload, "mason");
        assert_eq!(fact.project_id.as_deref(), Some("project"));
        assert_eq!(fact.task.as_deref(), Some("worker-consumer"));
        assert_eq!(fact.recorded_at_ms, 10);
    }

    let reads = attribution_reads(|| {
        for calls in 1..=20 {
            overlay["control_tool_calls"] =
                json!((0..calls).map(|n| format!("call-{n}")).collect::<Vec<_>>());
            store
                .set_task_run_overlay("task", overlay.clone(), 10 + calls)
                .unwrap();
        }
    });
    assert_eq!(
        reads,
        (0, 0, 0),
        "tool calls on a steady run must not read or build attribution"
    );
    assert_eq!(facts(&store), 3);
    let beat = store.task_run_heartbeat("task").unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&beat.run_observation_json.unwrap()).unwrap(),
        overlay
    );

    overlay["latest_run_id"] = json!("next");
    store.set_task_run_overlay("task", overlay, 31).unwrap();
    let recorded = store.attribution_read(0, 100).unwrap().facts;
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[3].subject, broca_run("next"));
    assert_eq!(recorded[3].parent.as_ref(), Some(&worker));
}

unsafe extern "C" fn count_statement(
    _event: c_uint,
    context: *mut c_void,
    _statement: *mut c_void,
    _sql: *mut c_void,
) -> c_int {
    unsafe { &*context.cast::<AtomicU64>() }.fetch_add(1, Ordering::Relaxed);
    0
}

/// Statements the writer connection runs during `work`.
fn writer_statements(store: &AlfonsoCoreStore, work: impl FnOnce()) -> u64 {
    let counter = AtomicU64::new(0);
    let trace = |callback: Option<
        unsafe extern "C" fn(c_uint, *mut c_void, *mut c_void, *mut c_void) -> c_int,
    >| {
        store
            .with_conn(|conn| {
                let rc = unsafe {
                    rusqlite::ffi::sqlite3_trace_v2(
                        conn.handle(),
                        if callback.is_some() {
                            rusqlite::ffi::SQLITE_TRACE_STMT as c_uint
                        } else {
                            0
                        },
                        callback,
                        (&counter as *const AtomicU64).cast_mut().cast(),
                    )
                };
                assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
                Ok(())
            })
            .unwrap();
    };
    trace(Some(count_statement));
    counter.store(0, Ordering::Relaxed);
    work();
    let statements = counter.load(Ordering::Relaxed);
    trace(None);
    statements
}

/// Writer statements of 20 structural writes and 20 control-frame overlay
/// writes to a worker that has had `runs` runs, none of which names a new run.
fn repeat_writes(runs: usize) -> (u64, u64, i64, i64) {
    let store = store();
    seed(&store, &run(runs, 0));
    let before = facts(&store);
    persist(&store, &run(runs, 0), 10);
    let attributed = facts(&store);
    assert_eq!(
        attributed - before,
        1 + runs as i64,
        "the first write attributes the session and each run"
    );
    let structural = writer_statements(&store, || {
        for payload in 1..=20 {
            persist(&store, &run(runs, payload), 10 + payload as i64);
        }
    });
    let latest = format!("run-{}", runs - 1);
    let overlay = writer_statements(&store, || {
        for calls in 1..=20 {
            let calls: Vec<String> = (0..calls).map(|n| format!("call-{n}")).collect();
            store
                .set_task_run_overlay(
                    "task",
                    json!({"control_tool_calls": calls, "active_run_id": latest, "latest_run_id": latest}),
                    40,
                )
                .unwrap();
        }
    });
    (structural, overlay, attributed, facts(&store))
}

#[test]
fn worker_run_writes_naming_no_new_run_cost_the_same_whatever_the_run_count() {
    let (few_structural, few_overlay, few_attributed, few_after) = repeat_writes(2);
    let (many_structural, many_overlay, many_attributed, many_after) = repeat_writes(30);
    assert_eq!(few_after, few_attributed, "repeat writes add no fact");
    assert_eq!(many_after, many_attributed, "repeat writes add no fact");
    // Re-recording every run costs seven writer statements a run, so 28 more runs
    // would add about 3,900 statements to the 20 structural writes.
    assert_eq!(
        many_structural, few_structural,
        "a structural write re-ran attribution statements for runs already recorded"
    );
    assert_eq!(
        many_overlay, few_overlay,
        "an overlay write re-ran attribution statements for runs already recorded"
    );
}

#[test]
fn a_new_run_is_attributed_once_even_when_another_writer_records_it_first() {
    let store = store();
    seed(&store, &run(3, 0));
    persist(&store, &run(3, 0), 10);
    let attributed = facts(&store);

    // A write naming a fourth run attributes exactly that run.
    persist(&store, &run(4, 1), 11);
    assert_eq!(facts(&store), attributed + 1);

    // A fifth run that another writer attributes between this write's reader and
    // its writer stays a single fact.
    let fifth = run(5, 2);
    let raw = fifth.to_string();
    crate::task_run_heartbeat::AFTER_RUN_COMPARE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move |store: &AlfonsoCoreStore| {
            store
                .with_conn(|c| crate::attribution::record_task(c, "task", Some(&raw), 12))
                .unwrap();
        }));
    });
    persist(&store, &fifth, 12);
    assert_eq!(facts(&store), attributed + 2);
    let fifth_run: i64 = store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM attribution_fact WHERE subject_key LIKE '%\"run-4\"%'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(fifth_run, 1);
}

#[test]
fn a_task_whose_session_changes_before_the_writer_is_attributed_to_its_new_session() {
    let store = store();
    seed(&store, &run(3, 0));
    persist(&store, &run(3, 0), 10);
    // Between the reader that found nothing to record and the writer, the task
    // moves to a new session. The writer must retry rather than trust the empty list.
    crate::task_run_heartbeat::AFTER_RUN_COMPARE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(|store: &AlfonsoCoreStore| {
            store
                .with_conn(|c| {
                    c.execute(
                        "UPDATE manager_task SET session_id='session-2',started_at=NULL WHERE background_task_id='task'",
                        [],
                    )
                    .map(|_| ())
                })
                .unwrap();
        }));
    });
    persist(&store, &run(3, 1), 11);
    let subject = session_subject("broca", "broca", "alfonso:session-2");
    let page = store.attribution_read(0, 100).unwrap();
    let new_session = page
        .facts
        .iter()
        .find(|fact| fact.subject == subject)
        .unwrap();
    assert_eq!(
        new_session.effective_from_ms, 11,
        "with no start time, the structural write supplies the session's effective time"
    );
}

#[test]
fn control_frame_uses_the_owner_head_binding_committed_after_the_read() {
    let store = store();
    seed(&store, &run(3, 0));
    seed_owners(&store);
    crate::task_run_heartbeat::AFTER_RUN_COMPARE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(|store| {
            store.with_conn(|c| {
                c.execute("UPDATE runner_head_binding SET native_session='moved-head' WHERE agent_id='owner'", [])
            }).unwrap();
        }));
    });
    let reads = attribution_reads(|| {
        store
            .set_task_run_overlay("task", json!({"active_run_id":"new-run"}), 10)
            .unwrap();
    });
    assert_eq!(
        reads,
        (4, 2, 0),
        "the binding change must cause a new reader build"
    );
    let recorded = store.attribution_read(0, 100).unwrap().facts;
    assert_eq!(recorded.len(), 2);
    assert_eq!(
        recorded[0].parent,
        Some(session_subject("broca", "broca", "moved-head"))
    );
    assert_eq!(recorded[1].subject, broca_run("new-run"));
    assert_eq!(recorded[1].parent.as_ref(), Some(&recorded[0].subject));
}
