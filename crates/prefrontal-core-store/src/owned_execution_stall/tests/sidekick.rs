use super::*;
use crate::sidekick_progress::SidekickSessionProgress;
use rusqlite::ffi;
use std::ffi::{c_char, c_int, c_void, CStr};
use std::sync::atomic::{AtomicBool, Ordering};

const REQUEST: &str = "sk_stall_tasks";

// The reader pool lends an immutable Connection, so install the test hook via SQLite.
// The caller must keep `saw_session` alive until the store closes the connection.
unsafe fn deny_answer_reads(conn: &Connection, saw_session: &AtomicBool) {
    unsafe extern "C" fn authorize(
        data: *mut c_void,
        action: c_int,
        table: *const c_char,
        column: *const c_char,
        _: *const c_char,
        _: *const c_char,
    ) -> c_int {
        if action == ffi::SQLITE_READ
            && !table.is_null()
            && !column.is_null()
            && unsafe { CStr::from_ptr(table) }.to_bytes() == b"agent_sidekick_task_session"
        {
            match unsafe { CStr::from_ptr(column) }.to_bytes() {
                b"answer_json" => return ffi::SQLITE_DENY,
                b"task_position" => {
                    unsafe { &*data.cast::<AtomicBool>() }.store(true, Ordering::Relaxed)
                }
                _ => {}
            }
        }
        ffi::SQLITE_OK
    }
    assert_eq!(
        unsafe {
            ffi::sqlite3_set_authorizer(
                conn.handle(),
                Some(authorize),
                std::ptr::from_ref(saw_session).cast_mut().cast(),
            )
        },
        ffi::SQLITE_OK
    );
}

fn save_large_receipt(store: &AlfonsoCoreStore, task: u32, answered: bool) {
    store
        .record_sidekick_lane_answer(
            REQUEST,
            task,
            &json!({"answered": answered, "text": "a".repeat(240 * 1024)}).to_string(),
        )
        .unwrap();
}

fn readers(store: &AlfonsoCoreStore, tasks: Value) {
    store
        .record_agent_sidekick_request(REQUEST, OWNER, "fixture", None, &tasks.to_string(), CREATED)
        .unwrap();
    for (position, session) in [(1, "reader-one"), (2, "reader-two"), (3, "reader-three")]
        .into_iter()
        .take(tasks.as_array().unwrap().len())
    {
        store
            .bind_agent_sidekick_task_session(REQUEST, position, session, "{}")
            .unwrap();
        store
            .record_owned_run_start(session, session, CREATED + 1)
            .unwrap();
    }
}

fn observed_call(store: &AlfonsoCoreStore, session: &str, at: i64) {
    // Broca routes reader tools directly to their providers, so core sees their
    // timestamps in the transcript rather than its worker_tool_call table.
    store
        .save_sidekick_session_progress(
            REQUEST,
            session,
            &SidekickSessionProgress {
                last_tool: Some("read".into()),
                last_tool_at_ms: Some(at),
                ..Default::default()
            },
            None,
        )
        .unwrap();
}

#[test]
fn sidekick_wait_progress_does_not_read_saved_answer_text() {
    let read = AtomicBool::new(false);
    let (_dir, store) = fixture();
    readers(&store, json!([{"map":"first"}, {"explore":"second"}]));
    save_large_receipt(&store, 1, true);
    store
        .with_read(|conn| Ok(unsafe { deny_answer_reads(conn, &read) }))
        .unwrap();
    let (count, sessions) = store.sidekick_progress_sessions(REQUEST).unwrap();
    assert_eq!(count, 2);
    assert_eq!(sessions.len(), 2);
    assert_eq!(sessions[0].answered, Some(true));
    assert_eq!(sessions[1].answered, None);
    assert!(
        read.load(Ordering::Relaxed),
        "the progress query ran with the authorizer"
    );
}

#[test]
fn sidekick_stall_scan_and_writer_recheck_do_not_read_saved_answer_text() {
    let read = AtomicBool::new(false);
    let wrote = AtomicBool::new(false);
    let (_dir, store) = fixture();
    readers(
        &store,
        json!([{"map":"first"}, {"explore":"second"}, {"map":"third"}]),
    );
    save_large_receipt(&store, 1, true);
    let now = CREATED + 1 + QUIET_MS;
    store
        .with_read(|conn| Ok(unsafe { deny_answer_reads(conn, &read) }))
        .unwrap();
    let scan = store.prepare_owned_execution_stall_scan(now).unwrap();
    assert!(
        read.load(Ordering::Relaxed),
        "the stall read ran with the authorizer"
    );

    // The failed task completed after discovery. The writer must recheck it
    // before notifying, rather than reporting it from the prepared snapshot.
    save_large_receipt(&store, 2, false);
    store
        .with_conn(|conn| Ok(unsafe { deny_answer_reads(conn, &wrote) }))
        .unwrap();
    assert_eq!(
        store.finish_owned_execution_stall_scan(scan, now).unwrap(),
        1
    );
    assert!(
        wrote.load(Ordering::Relaxed),
        "the writer recheck ran with the authorizer"
    );
    let notice = notices(&store).pop().unwrap();
    let facts = &notice.source["owned_execution"];
    assert_eq!(facts["answered_tasks"], json!([1]));
    let stalled = facts["stalled_tasks"].as_array().unwrap();
    assert_eq!(stalled.len(), 1);
    assert_eq!(stalled[0]["task"], 3);
}

#[test]
fn routed_tool_activity_in_any_sidekick_task_defers_the_request_stall() {
    let (_dir, store) = fixture();
    readers(&store, json!([{"map":"first"}, {"explore":"second"}]));
    let started_deadline = CREATED + 1 + QUIET_MS;
    let call = started_deadline - 1;
    observed_call(&store, "reader-two", call);

    assert_eq!(
        store.scan_owned_execution_stalls(started_deadline).unwrap(),
        0
    );
    let result = call + QUIET_MS - 1;
    store
        .save_sidekick_session_progress(
            REQUEST,
            "reader-two",
            &SidekickSessionProgress {
                last_tool: Some("read".into()),
                last_tool_at_ms: Some(call),
                last_movement: Some(Movement {
                    at_ms: result,
                    kind: "tool_result".into(),
                }),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    assert_eq!(
        store.scan_owned_execution_stalls(call + QUIET_MS).unwrap(),
        0
    );
    assert_eq!(
        store
            .scan_owned_execution_stalls(result + QUIET_MS)
            .unwrap(),
        1
    );
    let facts = &notices(&store)[0].source["owned_execution"];
    assert_eq!(
        facts["last_movement"],
        json!({"at_ms":result,"kind":"tool_result"})
    );
}

#[test]
fn a_clock_reset_restarts_every_task_of_a_sidekick_request() {
    let (_dir, store) = fixture();
    readers(&store, json!([{"map":"first"}, {"explore":"second"}]));
    let woke = CREATED + 1 + QUIET_MS;
    let scan = store.prepare_owned_execution_stall_scan(woke).unwrap();
    let due = [("sidekick".to_owned(), REQUEST.to_owned())];
    assert_eq!(scan.first_notices_from_before(woke), due);
    store
        .reset_owned_execution_stall_clock("sidekick", REQUEST, woke)
        .unwrap();
    assert_eq!(
        store
            .scan_owned_execution_stalls(woke + QUIET_MS - 1)
            .unwrap(),
        0
    );
    let told = woke + QUIET_MS;
    let scan = store.prepare_owned_execution_stall_scan(told).unwrap();
    assert!(scan.first_notices_from_before(woke).is_empty());
    assert_eq!(
        store.finish_owned_execution_stall_scan(scan, told).unwrap(),
        1
    );
    let scan = store
        .prepare_owned_execution_stall_scan(told + REPEAT_MS)
        .unwrap();
    assert!(
        scan.first_notices_from_before(told + REPEAT_MS).is_empty(),
        "the owner already heard of it"
    );
}

#[test]
fn sidekick_stall_notice_names_each_stalled_task_and_the_answered_tasks() {
    let (_dir, store) = fixture();
    readers(
        &store,
        json!([
            {"map":"Find the first caller"},
            {"explore":"Find the second caller"},
            {"review":"Inspect the finished answer"}
        ]),
    );
    observed_call(&store, "reader-one", CREATED + 60_000);
    observed_call(&store, "reader-two", CREATED + 120_000);
    observed_call(&store, "reader-three", CREATED + 180_000);
    store.bind_agent_sidekick_task_session(REQUEST, 1, "reader-one", r#"{"routeKey":"fake/one","runner":{"module":"thalamus-harness","harness":"opencode2"}}"#).unwrap();
    store
        .record_sidekick_lane_answer(
            REQUEST,
            3,
            r#"{"answered":true,"text":"private answer content"}"#,
        )
        .unwrap();

    assert_eq!(
        store
            .scan_owned_execution_stalls(CREATED + 180_000 + QUIET_MS)
            .unwrap(),
        1
    );
    let notice = notices(&store).pop().unwrap();
    let facts = &notice.source["owned_execution"];
    assert_eq!(facts["stalled_tasks"].as_array().unwrap().len(), 2);
    for (index, question, at_ms) in [
        (0, "Find the first caller", CREATED + 60_000),
        (1, "Find the second caller", CREATED + 120_000),
    ] {
        let task = &facts["stalled_tasks"][index];
        assert_eq!(task["task"], index + 1);
        assert_eq!(task["question"], question);
        assert_eq!(
            task["last_movement"],
            json!({"at_ms":at_ms,"kind":"tool_call"})
        );
    }
    assert_eq!(facts["answered_tasks"], json!([3]));
    assert_eq!(
        facts["stalled_tasks"][0]["sessions"],
        json!([
            {"session_id":"reader-one","route":"fake/one","runner":{"module":"thalamus-harness","harness":"opencode2"}}
        ])
    );
    let text = notice_text(&notice);
    for expected in [
        "Find the first caller",
        "Find the second caller",
        &utc(CREATED + 60_000),
        &utc(CREATED + 120_000),
        "reader-one",
        "fake/one",
        "thalamus-harness",
        "opencode2",
    ] {
        assert!(text.contains(expected), "missing {expected:?}: {text}");
    }
    assert!(
        text.lines()
            .any(|line| line.contains("answered") && line.contains('3')),
        "{text}"
    );
    assert!(!text.contains("private answer content"), "{text}");
}
