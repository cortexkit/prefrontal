//! A coding worker whose reply a provider's safety filter blocked gets one note and goes on.

use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::lifecycle::task_lifecycle::{
    parent_notices, poll_broca, register_parent_heads, script_broca_status,
    seed_noticed_broca_task, set_latest_run, worker_prompts,
};
use prefrontal_core::manager::safety_filter::NOTE;
use prefrontal_core::manager::store::ManagerTaskStore;
use serde_json::{json, Value};

const TASK: &str = "bg_blocked_reply";
const SESSION: &str = "ses_blocked_reply";

fn blocked(run: &str) -> Value {
    json!({"state":"error", "run_id":run, "error":{"code":"provider_error",
        "class":"permanent", "provider_code":"content_filter", "message":"Sample text"}})
}

/// The shared fixture seeds a reader, which gets no note.
fn make_coding_worker(rt: &ManagerRuntime) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET agent='mason' WHERE background_task_id=?1",
            [TASK],
        )
        .unwrap();
}

fn state(rt: &ManagerRuntime) -> (Option<String>, Option<String>) {
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    (task.task_state, task.terminal_reason)
}

#[tokio::test]
async fn a_worker_goes_on_after_one_note_and_ends_when_the_next_reply_is_blocked_too() {
    let rt = runtime();
    register_parent_heads(&rt);
    seed_noticed_broca_task(&rt, TASK, SESSION);
    make_coding_worker(&rt);
    script_broca_status(&rt, blocked("run-sid-paused"));
    for _ in 0..2 {
        poll_broca(&rt, SESSION).await;
    }
    assert_eq!(state(&rt).0.as_deref(), Some("running"));
    let notes = worker_prompts(&rt, "safety-note-");
    assert_eq!(notes.len(), 1, "a repeated end brings no second note");
    assert!(notes[0].1.contains(NOTE), "{}", notes[0].1);
    assert!(parent_notices(&rt, "").is_empty());

    set_latest_run(&rt, TASK, "run-from-note");
    script_broca_status(&rt, blocked("run-from-note"));
    poll_broca(&rt, SESSION).await;
    assert_eq!(state(&rt).1.as_deref(), Some("provider_policy_refusal"));
    assert_eq!(worker_prompts(&rt, "safety-note-").len(), 1);
}

#[tokio::test]
async fn a_general_provider_error_brings_no_note() {
    let rt = runtime();
    register_parent_heads(&rt);
    seed_noticed_broca_task(&rt, TASK, SESSION);
    make_coding_worker(&rt);
    let mut error = blocked("run-sid-paused");
    error["error"]["provider_code"] = json!("provider_error");
    error["error"]["message"] = json!("blocked by the safety filter");
    script_broca_status(&rt, error);
    poll_broca(&rt, SESSION).await;
    assert!(worker_prompts(&rt, "safety-note-").is_empty());
}

#[tokio::test]
async fn a_reader_gets_no_note() {
    let rt = runtime();
    register_parent_heads(&rt);
    seed_noticed_broca_task(&rt, TASK, SESSION);
    script_broca_status(&rt, blocked("run-sid-paused"));
    poll_broca(&rt, SESSION).await;
    assert!(worker_prompts(&rt, "safety-note-").is_empty());
    assert_eq!(state(&rt).1.as_deref(), Some("provider_policy_refusal"));
}
