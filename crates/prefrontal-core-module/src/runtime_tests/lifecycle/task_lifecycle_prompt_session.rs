use crate::runtime_tests::lifecycle::task_lifecycle_refused_send::connect_refusal_daemon;
use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::work_graph::store::WorkGraphStore;

use crate::clock::now_ms;
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::work_delivery_items::{campaign_prompt_with_addendum, HostStatusProbe};
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::lifecycle::task_lifecycle::seed_running_broca_task;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_view_render;
use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;

#[cfg(feature = "test-support")]
#[tokio::test]
#[ignore = "requires WORK_PROMPT_COPY pointing to a disposable live-store clone"]
async fn work_prompt_live_copy_profile() {
    let path = PathBuf::from(std::env::var("WORK_PROMPT_COPY").unwrap())
        .canonicalize()
        .unwrap();
    assert!(path.components().any(|part| part.as_os_str() == "scratch"));
    let store = Arc::new(
        prefrontal_core_store::open_production_copy(
            path.to_string_lossy(),
            AlfonsoCoreStore::open_store_copy_unmigrated_for_timing,
        )
        .unwrap(),
    );
    let root = PathBuf::from(std::env::var("WORK_PROMPT_ROOT").unwrap());
    let rt = Arc::new(
        ManagerRuntime::new_with_sqlite_path(
            store.clone(),
            root.join("no-bus.json"),
            path.clone(),
            root.clone(),
        )
        .fenced_for_tests(),
    );
    rt.core_ctx.worktrees.lock().unwrap().root = Some(
        path.parent()
            .unwrap()
            .join("profile-worktrees")
            .to_string_lossy()
            .into_owned(),
    );
    let item = std::env::var("WORK_PROMPT_ITEM").unwrap();
    let task_id = store.executions(&item).unwrap().pop().unwrap();
    let caller = store
        .get_task(&task_id)
        .unwrap()
        .unwrap()
        .parent_session_id
        .unwrap();
    // The copy's original checkout and runner must not be touched by a timing run.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET worktree_json=NULL WHERE background_task_id=?1",
            [&task_id],
        )
        .unwrap();
    *rt.work.prompt_status_override.lock().unwrap() = Some(HostStatusProbe::Idle);
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    eprintln!("work-prompt phase=follow-up");
    let started = std::time::Instant::now();
    store.live_spec_refire_successor(&item).unwrap();
    campaign_prompt_with_addendum(&store, &item, &caller, "continue timing").unwrap();
    let reply = rt.work.task_lifecycle_prompt_op(rt.owned_work_ports(), json!({"backgroundTaskId":task_id,"prompt":"continue timing","idempotencyKey":"work-prompt-live-profile"})).await.unwrap();
    eprintln!(
        "work-prompt follow-up elapsed_us={} reply={reply}",
        started.elapsed().as_micros()
    );
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["action"], "follow_up");
}

fn retained_prompt_item(rt: &ManagerRuntime, id: &str, state: &str, reason: &str) -> String {
    use prefrontal_core::work_graph::types::{CreateWorkItemInput, WorkItemType};
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                parent_session_id: Some("ses_broca_parent".into()),
                parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                agent: Some("explore".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                model_json: Some(r#"{"providerID":"openai","modelID":"gpt-5"}"#.into()),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    rt.store
        .set_task_session(id, &format!("ses_{id}"), 1, now_ms())
        .unwrap();
    let item = rt
        .store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Task,
            "retained worker continuation",
        ))
        .unwrap();
    rt.store.link_execution(&item.id, id).unwrap();
    // Core lost the provider and terminalized its task. Broca's historical run row
    // may still say active; the session's current status is independent of that row.
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "UPDATE manager_task SET task_state=?2, status_snapshot=?2, terminal_reason=?3, started_at=time_created, completed_at=?4, substrate_run_json=?5, parent_directory=?6 WHERE background_task_id=?1",
        rusqlite::params![id, state, reason, now_ms(), json!({"latest_run_id":"old-run"}).to_string(), rt.core_ctx.project_root.to_string_lossy()],
    ).unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(
        parse_llm_runner_run_state(&task).status_run_id(),
        Some("old-run")
    );
    item.id
}

#[test]
fn provider_unreadable_idle_session_prompt_resumes_despite_stale_active_run() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("prompt-idle-stale-run");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        daemon.set_prompt_status(
            json!({"state":"idle"}),
            json!({"state":"active", "run_id":"old-run"}),
        );
        for reason in ["provider_unreadable", "gate_unreadable", "session_error"] {
            let id = format!("bg_prompt_{reason}");
            let item = retained_prompt_item(&rt, &id, "error", reason);
            let shown = rt
                .work
                .task_lifecycle_show_composite(
                    rt.owned_work_ports(),
                    json!({"id":item,"callerDirectory":rt.core_ctx.project_root}),
                )
                .await
                .unwrap();
            assert_eq!(shown["waiting_on_you"]["resumeAction"], "prompt", "{shown}");
            let rendered = work_view_render::dispatch(
                "work.render_show",
                &json!({"value":shown,"now_ms":now_ms()}),
            )
            .unwrap();
            assert!(
                rendered["rendered_text"]
                    .as_str()
                    .unwrap()
                    .contains(&format!("now: resumable · work prompt {item}")),
                "{rendered}"
            );
            let key = format!("continue-{reason}");
            let reply = rt
                .work
                .task_lifecycle_prompt_op(
                    rt.owned_work_ports(),
                    json!({"backgroundTaskId":id,
                "prompt":"resume with this continuation", "idempotencyKey":key}),
                )
                .await
                .unwrap();
            assert_eq!(
                reply["ok"], true,
                "resumable show hint must be executable: {reply}"
            );
            assert_eq!(reply["action"], "follow_up", "{reply}");
            let sends = daemon.sends();
            let sent = sends
                .iter()
                .find(|send| send["send_id"] == key)
                .expect("continuation delivered");
            assert!(
                sent.to_string().contains("resume with this continuation"),
                "{sent}"
            );
            assert_ne!(
                sent["delivery"], "steer",
                "an idle session needs a new run: {sent}"
            );
            let task = rt.store.get_task(&id).unwrap().unwrap();
            assert_eq!(
                task.session_id.as_deref(),
                Some(format!("ses_{id}").as_str())
            );
            assert_eq!(task.task_state.as_deref(), Some("running"));
            assert!(task.terminal_reason.is_none());
        }
    });
}

#[test]
fn work_prompt_rebinds_an_expired_interrupt_scope_at_the_next_epoch() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("prompt-expired-interrupt-scope");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let id = "bg_prompt_interrupted";
        retained_prompt_item(&rt, id, "interrupt", "host_interrupted");
        let scope = || rt.store.session_scope_for_task(id).unwrap().unwrap();
        let previous = scope();
        assert_eq!(previous.removed_at, None);
        let window = crate::scope_owner::UNSETTLED_WORKER_SCOPE_IDLE_MS;
        let expiry_pass = now_ms() + window;
        rt.store.reconcile_session_scopes(expiry_pass, window).unwrap();
        assert_eq!(scope().removed_at, Some(expiry_pass));

        connect_refusal_daemon(&rt, &daemon).await;
        daemon.set_prompt_status(json!({"state":"idle"}), json!({"state":"active", "run_id":"old-run"}));
        let reply = rt.work.task_lifecycle_prompt_op(
            rt.owned_work_ports(),
            json!({"backgroundTaskId":id,"prompt":"continue","idempotencyKey":"resume-expired-scope"}),
        ).await.unwrap();
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["action"], "follow_up", "{reply}");
        assert!(daemon.sends().iter().any(|send| send["send_id"] == "resume-expired-scope"));
        let revived = scope();
        assert_eq!(revived.removed_at, None);
        assert_eq!(revived.scope_ref, previous.scope_ref);
        assert_eq!(revived.scope_epoch, previous.scope_epoch + 1);
        assert_eq!(revived.bound_session, previous.bound_session);
    });
}

#[test]
fn active_session_prompt_steers_without_revival() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("prompt-active-steer");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        daemon.set_prompt_status(
            json!({"state":"active", "run_id":"live-run"}),
            json!({"state":"active", "run_id":"old-run"}),
        );
        daemon.set_send_reply(json!({"state":"active", "run_id":"live-run"}));
        for terminal in [false, true] {
            let id = if terminal {
                "bg_terminal_active"
            } else {
                "bg_running_active"
            };
            if terminal {
                let item = retained_prompt_item(&rt, id, "error", "session_error");
                let shown = rt
                    .work
                    .task_lifecycle_show_composite(
                        rt.owned_work_ports(),
                        json!({"id":item,"callerDirectory":rt.core_ctx.project_root}),
                    )
                    .await
                    .unwrap();
                assert_eq!(shown["waiting_on_you"]["action"], "steer", "{shown}");
                assert_eq!(shown["waiting_on_you"]["runId"], "live-run", "{shown}");
                let rendered = work_view_render::dispatch(
                    "work.render_show",
                    &json!({"value":shown,"now_ms":now_ms()}),
                )
                .unwrap();
                let text = rendered["rendered_text"].as_str().unwrap();
                assert!(text.contains("now: active · run live-run"), "{text}");
                assert!(!text.contains("resumable"), "{text}");
            } else {
                seed_running_broca_task(&rt, id, "ses_running_prompt");
            }
            let before = rt.store.get_task(id).unwrap().unwrap();
            let reply = rt
                .work
                .task_lifecycle_prompt_op(
                    rt.owned_work_ports(),
                    json!({"backgroundTaskId":id,
                "prompt":"steer the current run", "idempotencyKey":id}),
                )
                .await
                .unwrap();
            assert_eq!(reply["ok"], true, "{reply}");
            assert_eq!(reply["action"], "steered", "{reply}");
            assert_eq!(reply["runId"], "live-run", "{reply}");
            assert_eq!(reply["delivery"], "accepted_into_run", "{reply}");
            assert!(reply["activity"].is_null(), "{reply}");
            let sends = daemon.sends();
            let sent = sends
                .iter()
                .find(|send| send["send_id"] == id)
                .expect("steer delivered");
            assert_eq!(sent["delivery"], "steer", "{sent}");
            let after = rt.store.get_task(id).unwrap().unwrap();
            assert_eq!(
                after.task_state, before.task_state,
                "steer must not claim a revival"
            );
            assert_eq!(
                after.started_at, before.started_at,
                "steer must not start a new generation"
            );
        }
    });
}

#[test]
fn unconfirmed_session_never_claims_activity_or_resume_readiness() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("prompt-unconfirmed");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        daemon.set_prompt_status(
            json!({"state":"unknown"}),
            json!({"state":"active", "run_id":"old-run"}),
        );
        let id = "bg_unconfirmed_prompt";
        let item = retained_prompt_item(&rt, id, "error", "provider_unreadable");
        let shown = rt
            .work
            .task_lifecycle_show_composite(
                rt.owned_work_ports(),
                json!({"id":item,"callerDirectory":rt.core_ctx.project_root}),
            )
            .await
            .unwrap();
        assert_eq!(
            shown["waiting_on_you"]["action"], "status_unconfirmed",
            "{shown}"
        );
        let reply = rt
            .work
            .task_lifecycle_prompt_op(
                rt.owned_work_ports(),
                json!({"backgroundTaskId":id,"prompt":"continue"}),
            )
            .await
            .unwrap();
        assert_eq!(reply["code"], "status_unconfirmed", "{reply}");
        let error = reply["error"].as_str().unwrap();
        assert!(
            error.contains(&format!("work({{action: \"prompt\", id: \"{id}\"")),
            "{error}"
        );
        assert!(!error.contains("already active"), "{error}");
        assert!(daemon.sends().is_empty());
    });
}
