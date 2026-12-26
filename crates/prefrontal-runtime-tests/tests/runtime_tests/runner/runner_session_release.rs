use crate::runner_session_release::record_placed_releases;
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBrocaRuntime as _;
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core_store::runner_session_release::reason;
use std::path::Path;

fn set_sidekick_retention(root: &Path, days: u32) {
    crate::core_config::applied::fixtures::publish_process_project(
        root,
        json!({"session_retention":{"sidekicks":days}}),
    );
}

fn retained_head(keep: serde_json::Value) -> serde_json::Value {
    json!({"history_version":0, "incarnation":"record-1", "retention_policy":{
        "keep":keep, "archive_after_days":0, "backup":false, "request_dumps":false
    }})
}

#[tokio::test]
async fn worker_placement_release_pass_calls_recorded_runner_and_harness() {
    use crate::test_support::runner::ScriptedBroca;
    use std::sync::Arc;
    let placed = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                "session.head" => retained_head(json!("none")),
                "session.release" => json!({"state":"deleted"}),
                other => panic!("unexpected cleanup call {other}"),
            })
        })
    }));
    let default = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move { panic!("release must not call default runner: {request}") })
    }));
    *placed.description.lock().unwrap() = serde_json::json!({"majors":[{"version":"llm-runner/v1"}], "capabilities":["session_retention"]});
    let rt = default.runtime();
    let placement = WorkerPlacement::new("thalamus-harness", Some("opencode2"));
    rt.work
        .set_worker_runner_for_test(placed.placed_consumer(rt.store.clone(), placement.clone()));
    let session = "sidekick-placed-release";
    let root = &rt.core_ctx.project_root;
    set_sidekick_retention(root, 0);
    record_placed_releases(
        &rt.store,
        &[(
            root.to_str().unwrap().into(),
            session.into(),
            placement.clone(),
        )],
        reason::REQUEST_FINISHED,
        crate::relay_custody::now_ms(),
    )
    .unwrap();
    let pass = rt.work.run_runner_session_release_pass().await;
    assert_eq!(pass.released, 1, "{pass:?}");
    assert!(default.calls.lock().unwrap().is_empty());
    let calls = placed.calls.lock().unwrap();
    assert!(calls.iter().any(|(target, identity, request)| {
        matches!(target, subc_protocol::RouteTarget::ManagementSurface { module_id } if module_id == &placement.module)
            && identity.harness == placement.harness && identity.session.ends_with(session)
            && request["method"] == "session.release"
    }));
}

#[tokio::test]
async fn runner_session_release_drops_recorded_intent_after_live_retention_change() {
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move { panic!("superseded release must not call runner: {request}") })
    }));
    let rt = runner.runtime();
    let root = &rt.core_ctx.project_root;
    set_sidekick_retention(root, 0);
    let session = "sidekick-previously-releasable";
    let root_str = root.to_str().unwrap();
    record_placed_releases(
        &rt.store,
        &[(root_str.into(), session.into(), WorkerPlacement::default())],
        reason::REQUEST_FINISHED,
        crate::relay_custody::now_ms(),
    )
    .unwrap();

    set_sidekick_retention(root, 30);
    assert_eq!(
        rt.work.run_runner_session_release_pass().await.superseded,
        1
    );
    assert!(runner.calls.lock().unwrap().is_empty());
    let row = rt
        .store
        .runner_session_release(root_str, session)
        .unwrap()
        .unwrap();
    assert_eq!(row.outcome.as_deref(), Some("superseded"));
}

#[tokio::test]
async fn runner_session_release_checks_frozen_policy_and_rechecks_live_settings_after_head_read() {
    for raise_during_head_read in [false, true] {
        let scratch = prefrontal_test_support::ScratchDir::new("session-retention-cleanup");
        let root = scratch.path();
        let handler_root = root.to_owned();
        let runner = ScriptedBroca::new(Arc::new(move |_, request| {
            let root = handler_root.clone();
            Box::pin(async move {
                assert_eq!(request["method"], "session.head");
                let keep = if raise_during_head_read {
                    set_sidekick_retention(&root, 30);
                    json!("none")
                } else {
                    json!({"days":30})
                };
                Ok(retained_head(keep))
            })
        }));
        *runner.description.lock().unwrap() = json!({
            "majors":[{"version":"llm-runner/v1"}], "capabilities":["session_retention"]
        });
        let rt = runner.runtime();
        set_sidekick_retention(root, 0);
        let session = "sidekick-release-guard";
        record_placed_releases(
            &rt.store,
            &[(
                root.to_str().unwrap().into(),
                session.into(),
                WorkerPlacement::default(),
            )],
            reason::REQUEST_FINISHED,
            crate::relay_custody::now_ms(),
        )
        .unwrap();
        assert_eq!(
            rt.work.run_runner_session_release_pass().await.superseded,
            1
        );
        let calls = runner.calls.lock().unwrap();
        assert!(calls
            .iter()
            .any(|(_, _, request)| request["method"] == "session.head"));
        assert!(!calls
            .iter()
            .any(|(_, _, request)| request["method"] == "session.release"));
    }
}

use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::lifecycle::task_lifecycle::seed_running_broca_task;
use crate::test_support::runner::ScriptedBroca;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::json;
use std::sync::Arc;

fn paused_runner() -> Arc<ScriptedBroca> {
    ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            assert_eq!(request["method"], "run.cancel", "{request}");
            Ok(json!("ack"))
        })
    }))
}

fn observe_paused_run(rt: &ManagerRuntime, session: &str, run: &str) {
    rt.store
        .observe_owned_runner(session, run, "paused", None, crate::relay_custody::now_ms())
        .unwrap();
}

fn runner_record(rt: &ManagerRuntime, session: &str) -> (String, String, Option<i64>) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT run_id,state,ended_at_ms FROM owned_execution_runner WHERE session_id=?1",
            [session],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
}

fn cancelled_runs(runner: &ScriptedBroca) -> Vec<String> {
    runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(_, _, request)| {
            (request["method"] == "run.cancel")
                .then(|| request["params"]["run_id"].as_str().unwrap().to_owned())
        })
        .collect()
}

#[tokio::test]
async fn cancelled_worker_stops_account_wait_run_not_in_active_pointer() {
    check_paused_worker_terminal(TaskTransitionEvent::CancelTask, "cancelled").await;
}

#[tokio::test]
async fn errored_worker_stops_runner_paused_run_not_in_active_pointer() {
    check_paused_worker_terminal(TaskTransitionEvent::SessionError, "error").await;
}

async fn check_paused_worker_terminal(event: TaskTransitionEvent, state: &str) {
    let runner = paused_runner();
    let rt = runner.runtime();
    rt.work.run_runner_session_release_pass().await;
    let (id, session, run) = (
        "bg_paused_for_account",
        "ses_paused_for_account",
        "account-wait-run",
    );
    seed_running_broca_task(&rt, id, session);
    observe_paused_run(&rt, session, run);
    let task = rt.store.get_task(id).unwrap().unwrap();
    if matches!(event, TaskTransitionEvent::CancelTask) {
        let reply = rt
            .work
            .cancel_op_with_reply_budget(rt.owned_work_ports(), json!({"backgroundTaskId":id}), 500)
            .await
            .unwrap();
        assert_eq!(reply["transition"], "cancelled", "{reply}");
    } else {
        assert!(rt
            .work
            .finalize_terminal(rt.work_context().ports, &task, event, state, None, false)
            .await
            .unwrap());
    }
    assert_eq!(
        rt.store
            .get_task(id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some(state)
    );
    rt.work.run_runner_session_release_pass().await;
    assert_eq!(cancelled_runs(&runner), [run]);
    let record = runner_record(&rt, session);
    assert_eq!(record.0, run);
    assert!(record.2.is_some(), "{record:?}");
    assert!(
        !matches!(record.1.as_str(), "active" | "paused"),
        "{record:?}"
    );
}

#[tokio::test]
async fn startup_sweep_cancels_terminal_worker_but_not_live_worker_or_head() {
    let runner = paused_runner();
    let rt = runner.runtime();
    seed_running_broca_task(&rt, "bg_legacy_error", "ses_legacy_error");
    seed_running_broca_task(&rt, "bg_live_worker", "ses_live_worker");
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET task_state='error' WHERE background_task_id='bg_legacy_error'",
            [],
        )
        .unwrap();
    observe_paused_run(&rt, "ses_legacy_error", "legacy-run");
    observe_paused_run(&rt, "ses_live_worker", "live-run");
    observe_paused_run(&rt, "ses_broca_parent", "head-run");
    rt.work.run_runner_session_release_pass().await;
    rt.work.run_runner_session_release_pass().await;
    assert_eq!(cancelled_runs(&runner), ["legacy-run"]);
    assert!(runner_record(&rt, "ses_legacy_error").2.is_some());
    assert_eq!(runner_record(&rt, "ses_live_worker").1, "paused");
    assert_eq!(runner_record(&rt, "ses_broca_parent").1, "paused");
}

#[tokio::test]
async fn runner_session_release_old_cancel_does_not_stop_revived_worker() {
    use prefrontal_core::manager::{store::TaskCasOutcome, task_record::FinalizationIntentSpec};
    let runner = paused_runner();
    let rt = runner.runtime();
    rt.work.run_runner_session_release_pass().await;
    let (id, session) = ("bg_revivable", "ses_revivable");
    seed_running_broca_task(&rt, id, session);
    observe_paused_run(&rt, session, "old-paused-run");
    let old = rt.store.get_task(id).unwrap().unwrap();
    assert!(rt
        .work
        .finalize_terminal(
            rt.work_context().ports,
            &old,
            TaskTransitionEvent::SessionError,
            "error",
            None,
            false
        )
        .await
        .unwrap());
    let ended = rt.store.get_task(id).unwrap().unwrap();
    let now = crate::relay_custody::now_ms();
    assert!(matches!(
        rt.store
            .claim_follow_up(
                id,
                ended.row_version,
                &FinalizationIntentSpec {
                    effect_id: "revive-prompt".into(),
                    effect_type: "prompt_session".into(),
                    target_session: Some(session.into()),
                    owner_provider: prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER
                        .into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    next_reconcile_at: now,
                    reconcile_deadline: None,
                },
                now
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    rt.store
        .record_owned_run_start(session, "new-revived-run", now)
        .unwrap();
    rt.work.run_runner_session_release_pass().await;
    assert_eq!(cancelled_runs(&runner), ["old-paused-run"]);
    assert_eq!(
        runner_record(&rt, session),
        ("new-revived-run".into(), "active".into(), None)
    );
    assert_eq!(
        rt.store
            .get_task(id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
}

#[tokio::test]
async fn runner_session_release_settles_unknown_run_without_retrying() {
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                "run.cancel" => json!("not_active"),
                "run.status" => json!({"run_id":"forgotten-run", "state":"unknown"}),
                other => panic!("unexpected cleanup call {other}"),
            })
        })
    }));
    let rt = runner.runtime();
    seed_running_broca_task(&rt, "bg_forgotten", "ses_forgotten");
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET task_state='error' WHERE background_task_id='bg_forgotten'",
            [],
        )
        .unwrap();
    observe_paused_run(&rt, "ses_forgotten", "forgotten-run");
    assert_eq!(rt.work.run_runner_session_release_pass().await.cancelled, 1);
    assert_eq!(rt.work.run_runner_session_release_pass().await.cancelled, 0);
    assert_eq!(cancelled_runs(&runner), ["forgotten-run"]);
    assert!(runner_record(&rt, "ses_forgotten").2.is_some());
}

#[tokio::test]
async fn runner_session_release_settles_unknown_session_without_retrying() {
    check_absent_reader_release(
        json!({"code":"unknown_session", "message":"session does not exist"}),
        0,
    )
    .await;
}

#[tokio::test]
async fn runner_session_release_finishes_due_retry_for_expired_session() {
    check_absent_reader_release(
        json!({"code":"expired", "message":"lineage expired at 1000"}),
        12,
    )
    .await;
}

async fn check_absent_reader_release(refusal: serde_json::Value, prior_attempts: i64) {
    let runner = ScriptedBroca::new(Arc::new(move |_, request| {
        let refusal = refusal.clone();
        Box::pin(async move {
            assert_eq!(request["method"], "run.cancel", "{request}");
            Err(refusal)
        })
    }));
    *runner.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1"}], "capabilities":["session_retention"]
    });
    let rt = runner.runtime();
    set_sidekick_retention(&rt.core_ctx.project_root, 0);
    let (root, session, run) = (
        rt.core_ctx.project_root.to_str().unwrap(),
        "sidekick-finished-reader",
        "reader-run",
    );
    let now = crate::relay_custody::now_ms();
    observe_paused_run(&rt, session, run);
    record_placed_releases(
        &rt.store,
        &[(root.into(), session.into(), WorkerPlacement::default())],
        reason::REQUEST_FINISHED,
        now,
    )
    .unwrap();
    for _ in 0..prior_attempts {
        assert!(rt
            .store
            .defer_runner_session_release(root, session, "previous cancel refusal", now)
            .unwrap());
    }

    let pass = rt.work.run_runner_session_release_pass().await;
    let row = rt
        .store
        .runner_session_release(root, session)
        .unwrap()
        .unwrap();
    assert_eq!(row.outcome.as_deref(), Some("absent"), "{row:?}");
    assert!(row.finished_at_ms.is_some());
    assert_eq!(row.attempts, prior_attempts + 1);
    assert_eq!(pass.released, 1, "{pass:?}");
    assert_eq!(pass.deferred, 0, "{pass:?}");
    assert!(runner_record(&rt, session).2.is_some());
    assert_eq!(rt.work.run_runner_session_release_pass().await.released, 0);
    assert_eq!(cancelled_runs(&runner), [run]);
}

#[tokio::test]
async fn retired_import_copy_release_finishes_on_released_and_absent_without_retention_group() {
    use crate::test_support::runner::ScriptedBroca;
    use std::sync::Arc;

    // Thalamus on Pi serves session.release for an imported copy without
    // declaring session_retention in role.describe.
    let placement = WorkerPlacement::new("thalamus-harness", Some("pi"));
    let runner = ScriptedBroca::new(Arc::new(|session, request| {
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                "run.status" => serde_json::json!({"state": "idle"}),
                "session.release" if session.ends_with("ses_import_released") => {
                    serde_json::json!({"state": "released"})
                }
                "session.release" if session.ends_with("ses_import_absent") => {
                    serde_json::json!({"state": "absent"})
                }
                other => panic!("unexpected release call {other}"),
            })
        })
    }));
    *runner.description.lock().unwrap() = serde_json::json!({
        "majors": [{"version": "llm-runner/v1"}], "capabilities": ["run_status"]
    });
    let rt = runner.runtime();
    rt.work
        .set_worker_runner_for_test(runner.placed_consumer(rt.store.clone(), placement.clone()));

    let root = rt.core_ctx.project_root.to_str().unwrap().to_owned();
    let now = crate::relay_custody::now_ms();
    rt.store
        .record_placed_runner_session_releases(
            &[
                (
                    root.clone(),
                    "ses_import_released".into(),
                    placement.clone(),
                ),
                (root.clone(), "ses_import_absent".into(), placement),
            ],
            reason::AGENT_TERMINAL,
            now,
        )
        .unwrap();

    let pass = rt.work.run_runner_session_release_pass_at(now).await;
    assert_eq!(pass.released, 2, "{pass:?}");
    assert_eq!(pass.deferred, 0, "{pass:?}");
    for (session, outcome) in [
        ("ses_import_released", "released"),
        ("ses_import_absent", "absent"),
    ] {
        let row = rt
            .store
            .runner_session_release(&root, session)
            .unwrap()
            .unwrap();
        assert_eq!(row.outcome.as_deref(), Some(outcome), "{row:?}");
        assert_eq!(row.finished_at_ms, Some(now), "{row:?}");
    }
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, request)| request["method"] == "session.release")
            .count(),
        2
    );

    // Both queue entries ended: a later pass finds nothing due and calls nothing.
    let again = rt
        .work
        .run_runner_session_release_pass_at(now + 10_000)
        .await;
    assert_eq!(again.released, 0, "{again:?}");
    assert_eq!(again.deferred, 0, "{again:?}");
}
