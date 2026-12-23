use super::task_lifecycle::{
    poll_broca, script_broca_status, seed_running_broca_task, set_latest_run,
};
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::work_session_items::substrate_wait_state;
use crate::manager_runtime::ManagerRuntime;
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::manager::session_status::{CanonicalStatus, WaitingOn};
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::json;
use std::sync::Arc;

const TASK: &str = "bg_substrate_wait";
const SESSION: &str = "ses_substrate_wait";
const RUN: &str = "run-substrate-wait";

fn script_held_call(rt: &ManagerRuntime, run_id: Option<&str>) {
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
            json!({
                "state": "active", "run_id": run_id,
                "held_calls": [{"call_key": "c", "tool": "ask", "provider": "basal",
                    "reason": "tool_held", "held_at_ms": 1}]
            }),
            true,
        ),
    );
}

fn last_status(rt: &ManagerRuntime) -> CanonicalStatus {
    rt.work.candidacy.lock().unwrap()[SESSION].last_status
}

#[tokio::test]
async fn broca_plain_substrate_wait_and_clear_do_not_write_the_task_row() {
    let rt = runtime();
    seed_running_broca_task(&rt, TASK, SESSION);
    let db = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    db.execute_batch(
        "CREATE TABLE task_write_count (n INTEGER NOT NULL);
         INSERT INTO task_write_count VALUES (0);
         CREATE TRIGGER count_task_write AFTER UPDATE ON manager_task
         WHEN NEW.background_task_id = 'bg_substrate_wait'
         BEGIN UPDATE task_write_count SET n = n + 1; END;",
    )
    .unwrap();
    let writes = || {
        db.query_row("SELECT n FROM task_write_count", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap()
    };
    let before = rt.store.get_task(TASK).unwrap().unwrap();

    // Omit the run id in these status replies to isolate wait bookkeeping from run telemetry.
    for waiting_on_call in [true, false] {
        if waiting_on_call {
            script_held_call(&rt, None);
        } else {
            script_broca_status(
                &rt,
                json!({
                    "state": "paused", "pause_reason": "provider_retry",
                    "auth": {"credential_id": "oauth:openai:fixture"},
                    "awaits": {"party": "runner", "reason": "provider_retry", "since_ms": 1}
                }),
            );
        }
        poll_broca(&rt, SESSION).await;
        assert_eq!(
            last_status(&rt),
            CanonicalStatus::Waiting {
                on: WaitingOn::Paused
            }
        );
        assert_eq!(
            writes(),
            0,
            "observing a plain pause must not update manager_task"
        );

        script_broca_status(&rt, json!({"state": "active"}));
        poll_broca(&rt, SESSION).await;
        assert_eq!(last_status(&rt), CanonicalStatus::Active);
        assert_eq!(
            writes(),
            0,
            "clearing a plain pause must not update manager_task"
        );
    }
    let after = rt.store.get_task(TASK).unwrap().unwrap();
    assert_eq!(after.row_version, before.row_version);
    assert_eq!(after.progress_json, before.progress_json);
}

#[tokio::test]
async fn broca_durable_substrate_waits_anchor_and_clear() {
    const AUTH: &str = "oauth:openai:fixture";
    let rt = runtime();
    seed_running_broca_task(&rt, TASK, SESSION);
    for (reply, on) in [
        (
            json!({"state": "paused", "pause_reason": "auth_required"}),
            WaitingOn::AuthRequired,
        ),
        (
            json!({"state": "paused", "pause_reason": "restart"}),
            WaitingOn::Restart,
        ),
        (
            json!({"state": "transform_unavailable"}),
            WaitingOn::TransformUnavailable,
        ),
        (
            json!({"state": "paused", "pause_reason": "future_credential_pause",
            "auth": {"credential_id": AUTH}}),
            WaitingOn::Paused,
        ),
    ] {
        script_broca_status(&rt, reply);
        poll_broca(&rt, SESSION).await;
        let task = rt.store.get_task(TASK).unwrap().unwrap();
        let wait = substrate_wait_state(task.progress_json.as_deref()).expect("durable wait");
        assert_eq!(wait.on, on);
        if on == WaitingOn::Paused {
            assert_eq!(wait.auth.unwrap().credential_id, AUTH);
        }

        script_broca_status(&rt, json!({"state": "active"}));
        poll_broca(&rt, SESSION).await;
        let task = rt.store.get_task(TASK).unwrap().unwrap();
        assert!(
            substrate_wait_state(task.progress_json.as_deref()).is_none(),
            "cleared {on:?}"
        );
    }

    script_broca_status(
        &rt,
        json!({
            "state": "paused", "pause_reason": "account_limit", "auth": {"credential_id": AUTH},
            "resume_not_before_ms": crate::clock::now_ms() + 60_000,
        }),
    );
    poll_broca(&rt, SESSION).await;
    assert_eq!(
        last_status(&rt),
        CanonicalStatus::Waiting {
            on: WaitingOn::Paused
        }
    );
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert!(
        substrate_wait_state(task.progress_json.as_deref()).is_none(),
        "account limits are not auth pauses"
    );
}

#[tokio::test]
async fn broca_plain_substrate_wait_is_reobserved_after_core_restart() {
    let rt = runtime();
    seed_running_broca_task(&rt, TASK, SESSION);
    set_latest_run(&rt, TASK, RUN);
    script_held_call(&rt, Some(RUN));
    poll_broca(&rt, SESSION).await;
    assert_eq!(
        last_status(&rt),
        CanonicalStatus::Waiting {
            on: WaitingOn::Paused
        }
    );

    let (conn, db, root) = (
        rt.core_ctx.connection_file.clone(),
        rt.core_ctx.sqlite_path.clone(),
        rt.core_ctx.project_root.clone(),
    );
    let reopen =
        prefrontal_test_support::prepare_store_restart(rt.store.as_ref(), "alfonso-mgr-test", &db);
    rt.core_ctx
        .subscription_hub
        .stop_subscription_and_wait(SESSION)
        .await;
    drop(rt);
    let rt = Arc::new(ManagerRuntime::new_for_tests(
        Arc::new(reopen()),
        conn,
        db,
        root,
    ));
    rt.task_lifecycle_rehydrate_on_boot().unwrap();
    assert!(rt.work.candidacy.lock().unwrap().contains_key(SESSION));
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert!(substrate_wait_state(task.progress_json.as_deref()).is_none());

    script_held_call(&rt, Some(RUN));
    poll_broca(&rt, SESSION).await;
    assert_eq!(
        last_status(&rt),
        CanonicalStatus::Waiting {
            on: WaitingOn::Paused
        }
    );
    script_broca_status(&rt, json!({"state": "active", "run_id": RUN}));
    poll_broca(&rt, SESSION).await;
    assert_eq!(last_status(&rt), CanonicalStatus::Active);
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(
        parse_llm_runner_run_state(&task).current_run_id(),
        Some(RUN)
    );
    assert!(substrate_wait_state(task.progress_json.as_deref()).is_none());
}

#[tokio::test]
async fn broca_plain_substrate_wait_refreshes_watchdog_and_prompt() {
    use crate::manager_runtime::work_prompt_items::task_project_root;
    use crate::worker_liveness::stall_watchdog::StallWatchdogConfig;
    use prefrontal_core::effects::dispatch::DispatchOutcome;
    use std::sync::atomic::Ordering::SeqCst;

    let rt = runtime();
    seed_running_broca_task(&rt, TASK, SESSION);
    set_latest_run(&rt, TASK, RUN);
    script_held_call(&rt, Some(RUN));
    poll_broca(&rt, SESSION).await;
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert!(substrate_wait_state(task.progress_json.as_deref()).is_none());

    let hub = &rt.core_ctx.broca_run_events;
    let session_ref = crate::bus::broca_run_events::worker_session_ref(
        &task.worker_placement(),
        &task_project_root(&rt.core_ctx.project_root, &task),
        SESSION,
    );
    hub.attached();
    hub.worker_status_due(&session_ref, true);
    assert!(!hub.worker_status_pending(&session_ref));
    let now = crate::clock::now_ms();
    let revision = ((hub.session_change_count(&session_ref) as u128) << 64)
        | hub.views.revision(&session_ref) as u128;
    rt.work.stall_watchdog.note_status_read(TASK, revision, now);
    let reads = rt.work.pause_ingress_probe.status_reads.load(SeqCst);
    assert!(
        !rt.work
            .observe_worker_stall(
                rt.work_context().ports,
                &task,
                &StallWatchdogConfig::default(),
                now + 60_000,
            )
            .await
    );
    assert_eq!(
        rt.work.pause_ingress_probe.status_reads.load(SeqCst),
        reads + 1,
        "a known held call bypasses the watchdog's run-event cache"
    );

    script_broca_status(
        &rt,
        json!({"state": "paused", "run_id": RUN, "pause_reason": "restart"}),
    );
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    rt.work
        .task_lifecycle_prompt_op(
            rt.owned_work_ports(),
            json!({
                "backgroundTaskId": TASK, "prompt": "Please continue."
            }),
        )
        .await
        .unwrap();
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    let wait = substrate_wait_state(task.progress_json.as_deref())
        .expect("prompt refreshed the previous pause");
    assert_eq!(wait.on, WaitingOn::Restart);
}
