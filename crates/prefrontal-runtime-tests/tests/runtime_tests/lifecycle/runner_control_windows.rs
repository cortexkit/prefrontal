use super::{now_ms, parse_llm_runner_run_state, runtime, Arc, Duration, ManagerTaskStore};
use crate::manager_runtime::ManagerRuntime;
use prefrontal_core::manager::RecordTaskInput;
use serde_json::{json, Value};

const TASK: &str = "bg_runner_control_windows";
const SESSION: &str = "worker-session";
const RUN: &str = "run-before-pause";

fn fixture() -> (Arc<ManagerRuntime>, rusqlite::Connection) {
    let rt = runtime();
    let task = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: TASK.into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                substrate: Some("broca".into()),
                owner_provider_id: Some("substrate:broca".into()),
                ..Default::default()
            },
            now_ms() - 10_000,
        )
        .unwrap();
    rt.store
        .set_task_session(TASK, SESSION, task.row_version, now_ms() - 10_000)
        .unwrap();
    rt.store
        .set_task_substrate_run_json(
            TASK,
            Some(&json!({"active_run_id":RUN,"latest_run_id":RUN}).to_string()),
            now_ms() - 10_000,
        )
        .unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute_batch(
        "CREATE TABLE control_writes (observations TEXT);
         CREATE TRIGGER count_control_writes AFTER UPDATE ON manager_task_run_heartbeat
         WHEN NEW.background_task_id = 'bg_runner_control_windows'
         BEGIN INSERT INTO control_writes VALUES(NEW.run_observation_json); END;",
    )
    .unwrap();
    (rt, conn)
}

fn writes(conn: &rusqlite::Connection) -> Vec<Value> {
    conn.prepare("SELECT observations FROM control_writes ORDER BY rowid")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect()
}

async fn frame(rt: &ManagerRuntime, seq: usize, unit: Value) -> bool {
    let event = crate::llm_runner_consumer::parse_subscription_event(
        SESSION,
        &serde_json::to_vec(
            &json!({"kind":"control","cursor":{"wal_seq":seq,"sub_index":0},"unit":unit}),
        )
        .unwrap(),
        false,
    )
    .unwrap();
    rt.work
        .task_lifecycle_reconcile_broca_run(rt.work_context().ports, SESSION, &event)
        .await
}

async fn result(rt: &ManagerRuntime, n: usize) -> bool {
    frame(
        rt,
        n,
        json!({"type":"tool_result","run_id":RUN,
        "result":{"tool_call_id":format!("result-{n}"),"output":{"kind":"text","text":"ok"}}}),
    )
    .await
}

async fn advance(ms: u64) {
    tokio::time::advance(Duration::from_millis(ms)).await;
    tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn runner_control_burst_writes_once_per_window_without_waiting_for_more_frames() {
    let (rt, conn) = fixture();
    for n in 1..=200 {
        assert!(result(&rt, n).await);
    }
    assert!(
        !result(&rt, 200).await,
        "a pending result is already recognized as a replay"
    );
    assert_eq!(
        writes(&conn).len(),
        1,
        "only the leading heartbeat is written during a burst"
    );
    advance(4_999).await;
    assert_eq!(writes(&conn).len(), 1);
    advance(1).await;
    let flushed = writes(&conn);
    assert_eq!(flushed.len(), 2);
    assert_eq!(
        flushed[1]["control_tool_results"].as_array().unwrap().len(),
        200
    );
    assert!(result(&rt, 201).await);
    assert_eq!(writes(&conn).len(), 2);
    advance(5_000).await;
    let flushed = writes(&conn);
    assert_eq!(flushed.len(), 3);
    assert_eq!(
        flushed[2]["control_tool_results"].as_array().unwrap().len(),
        201
    );
}

#[tokio::test(start_paused = true)]
async fn runner_control_terminal_frame_commits_pending_overlay_once_and_refreshes_cache() {
    let (rt, conn) = fixture();
    assert!(result(&rt, 1).await);
    assert!(result(&rt, 2).await);
    assert_eq!(writes(&conn).len(), 1);
    assert!(
        frame(
            &rt,
            3,
            json!({"type":"run_finished","run_id":RUN,"reason":"completed"})
        )
        .await
    );
    let committed = writes(&conn);
    assert_eq!(committed.len(), 2, "the run-end frame commits exactly once");
    assert_eq!(
        committed[1]["control_tool_results"],
        json!(["result-1", "result-2"])
    );
    assert!(committed[1]["active_run_id"].is_null());
    assert_eq!(committed[1]["control_terminal_run_id"], RUN);
    let parses = || {
        (
            prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread(),
            prefrontal_base::task_lifecycle::RUN_STATE_PARSES.with(std::cell::Cell::get),
        )
    };
    let before = parses();
    assert!(
        !result(&rt, 4).await,
        "the ended run rejects another result"
    );
    assert_eq!(parses(), before, "the next frame reuses the cached reading");
    advance(5_000).await;
    assert_eq!(
        writes(&conn),
        committed,
        "the timer cannot restore the live overlay"
    );
}

#[tokio::test(start_paused = true)]
async fn runner_control_failed_terminal_write_leaves_pending_overlay_for_timer() {
    let (rt, conn) = fixture();
    assert!(result(&rt, 1).await);
    assert!(result(&rt, 2).await);
    conn.execute_batch(
        "CREATE TRIGGER reject_run_end BEFORE UPDATE ON manager_task_run_heartbeat
         WHEN json_extract(NEW.run_observation_json, '$.control_terminal_run_id') IS NOT NULL
         BEGIN SELECT RAISE(ABORT, 'reject run end'); END;",
    )
    .unwrap();
    let end = frame(
        &rt,
        3,
        json!({"type":"run_finished","run_id":RUN,"reason":"completed"}),
    );
    tokio::pin!(end);
    tokio::select! {
        biased;
        _ = &mut end => panic!("a failed write must not acknowledge the terminal control"),
        _ = tokio::task::yield_now() => {}
    }
    assert_eq!(writes(&conn).len(), 1, "neither overlay has committed yet");
    advance(5_000).await;
    let committed = writes(&conn);
    assert_eq!(committed.len(), 2);
    assert_eq!(committed[1]["active_run_id"], RUN);
    assert_eq!(
        committed[1]["control_tool_results"],
        json!(["result-1", "result-2"])
    );
    conn.execute_batch("DROP TRIGGER reject_run_end").unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), end)
            .await
            .unwrap(),
        "the canonical transition is still due"
    );
    let committed = writes(&conn);
    assert_eq!(committed.len(), 3);
    assert_eq!(committed[2]["control_terminal_run_id"], RUN);
}

#[tokio::test(start_paused = true)]
async fn runner_control_flush_preserves_later_status_and_drops_replaced_runs() {
    let (rt, conn) = fixture();
    assert!(result(&rt, 1).await);
    assert!(result(&rt, 2).await);
    let status_at = now_ms() + 1_000;
    let store = rt.store.clone();
    rt.work.before_runner_control_flush_for_test(move || {
        let task = store.get_task(TASK).unwrap().unwrap();
        let mut state = parse_llm_runner_run_state(&task);
        state.last_active_status_at = Some(status_at);
        store
            .set_task_run_value(TASK, serde_json::to_value(&state).unwrap(), status_at)
            .unwrap();
    });
    advance(5_000).await;
    let row = rt.store.get_task(TASK).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&row);
    assert_eq!(state.last_active_status_at, Some(status_at));
    assert_eq!(
        rt.store
            .task_run_heartbeat(TASK)
            .unwrap()
            .unwrap()
            .time_updated,
        status_at
    );
    assert!(state.control_tool_results.contains("result-2"));

    assert!(result(&rt, 3).await);
    state.active_run_id = Some("replacement".into());
    state.latest_run_id = state.active_run_id.clone();
    state.control_tool_results.clear();
    rt.store
        .set_task_run_value(TASK, serde_json::to_value(&state).unwrap(), status_at + 1)
        .unwrap();
    let replacement = writes(&conn);
    advance(5_000).await;
    assert_eq!(writes(&conn), replacement);
    let state = parse_llm_runner_run_state(&rt.store.get_task(TASK).unwrap().unwrap());
    assert_eq!(state.active_run_id.as_deref(), Some("replacement"));
    assert!(state.control_tool_results.is_empty());
}

#[tokio::test(start_paused = true)]
async fn runner_control_timer_drops_the_old_overlay_if_session_changes_after_its_read() {
    let (rt, conn) = fixture();
    assert!(result(&rt, 1).await);
    assert!(result(&rt, 2).await);
    let store = rt.store.clone();
    rt.work.before_runner_control_flush_for_test(move || {
        let task = store.get_task(TASK).unwrap().unwrap();
        store
            .set_task_session(TASK, "replacement-session", task.row_version, now_ms())
            .unwrap();
    });
    advance(5_000).await;
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert_eq!(task.session_id.as_deref(), Some("replacement-session"));
    assert_eq!(
        writes(&conn).len(),
        1,
        "the old session's pending overlay must not commit"
    );
}

#[tokio::test(start_paused = true)]
async fn runner_control_pending_activity_prevents_a_false_terminal_backstop() {
    let (rt, _) = fixture();
    assert!(result(&rt, 1).await);
    let mut state = parse_llm_runner_run_state(&rt.store.get_task(TASK).unwrap().unwrap());
    let receipt = now_ms();
    let older = receipt - 4_000;
    state.last_control_event_at = Some(older);
    rt.store
        .set_task_run_value(TASK, serde_json::to_value(&state).unwrap(), older)
        .unwrap();
    assert!(result(&rt, 2).await);
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert_eq!(
        parse_llm_runner_run_state(&task).last_control_event_at,
        Some(older)
    );
    let check_at = receipt + crate::llm_runner_consumer::TERMINAL_BACKSTOP_SILENCE_MS - 1;
    assert!(
        rt.work
            .worker_liveness_for_task(&task, check_at)
            .last_activity_ms
            >= receipt
    );
    assert!(rt
        .work
        .llm_runner_probe_missed_terminal(rt.work_context().ports, &task, SESSION, check_at, false)
        .await
        .unwrap()
        .is_none());
    let state = parse_llm_runner_run_state(&rt.store.get_task(TASK).unwrap().unwrap());
    assert_eq!(
        state.last_terminal_probe_at, None,
        "do not start a status probe while control activity is pending"
    );
    advance(5_000).await;
    let state = parse_llm_runner_run_state(&rt.store.get_task(TASK).unwrap().unwrap());
    assert!(state.last_control_event_at.unwrap() >= receipt);
}

#[tokio::test(start_paused = true)]
async fn runner_control_shutdown_drains_and_stops_deferring() {
    let (rt, conn) = fixture();
    assert!(result(&rt, 1).await);
    assert!(result(&rt, 2).await);
    assert_eq!(writes(&conn).len(), 1);
    rt.work.drain_runner_control_on_shutdown().await;
    let flushed = writes(&conn);
    assert_eq!(flushed.len(), 2);
    assert_eq!(
        flushed[1]["control_tool_results"],
        json!(["result-1", "result-2"])
    );
    assert!(result(&rt, 3).await);
    assert_eq!(writes(&conn).len(), 3);
    advance(5_000).await;
    assert_eq!(writes(&conn).len(), 3);
}
