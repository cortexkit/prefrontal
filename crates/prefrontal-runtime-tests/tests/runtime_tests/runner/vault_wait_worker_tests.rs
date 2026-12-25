use super::*;
use crate::llm_runner_consumer::{
    refused_send::read_slot_prompt, send_terminal_0853_tests::vault_wait_v1_tests as vault,
};
use crate::manager_runtime::ManagerRuntime;
use prefrontal_core::effects::{EffectStore, RecordIntentInput};
use prefrontal_core::work_graph::store::WorkGraphStore;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};

fn end_event(run: &Value) -> crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
    let mut event: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/host-unavailable-runner-v1/04-session-run-finished-event.json"
    ))
    .unwrap();
    // A run's status answer may leave out the run it was asked about.
    let id = run["run_id"].as_str().unwrap_or(vault::RUN);
    event["run_id"] = json!(id);
    event["event"]["run_id"] = json!(id);
    crate::llm_runner_consumer::parse_subscription_event(
        "worker",
        &serde_json::to_vec(&event).unwrap(),
        false,
    )
    .unwrap()
}

#[tokio::test]
async fn vault_wait_later_worker_prompt_retries_once_in_either_order_after_restart() {
    vault_wait_worker_prompt_retries_once(false).await;
}

#[tokio::test]
async fn vault_wait_first_worker_prompt_retries_once_with_its_plan_in_either_order() {
    vault_wait_worker_prompt_retries_once(true).await;
}

async fn vault_wait_worker_prompt_retries_once(first: bool) {
    use crate::effect_dispatch::EffectExecutor;
    const ID: &str = "bg_scope_refusal";
    let effect = if first {
        "initial-prompt-bg_scope_refusal"
    } else {
        "vault-wait-later"
    };
    for (error_first, event_first) in [(false, false), (true, false), (true, true)] {
        let [pending, held] = vault::pending();
        let [_, terminal] = vault::not_delivered();
        let error = vault::run_error();
        let runner = ScriptedRunner::new([pending, held], true);
        let scratch = prefrontal_test_support::ScratchDir::new("vault-wait-later");
        let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
            &scratch, "worker",
        );
        if first {
            rusqlite::Connection::open(scratch.path().join("store.sqlite"))
                .unwrap()
                .execute(
                    "UPDATE manager_task SET agent='mason' WHERE background_task_id=?1",
                    [ID],
                )
                .unwrap();
        }
        let runtime = || {
            let rt = Arc::new(ManagerRuntime::new_for_tests(
                store.clone(),
                scratch.path().join("conn.json"),
                scratch.path().join("store.sqlite"),
                scratch.path().to_owned(),
            ));
            rt.work.set_llm_runner_consumer_for_test(runner.consumer());
            rt
        };
        let rt = runtime();
        let mut payload = json!({"target_session_id":"worker","parts":[{"type":"text","text":"frozen turn"}],"model":{"providerID":"openai","modelID":"gpt-5"}});
        let mut delivered = delivered("turn", "run-R");
        if first {
            let plan = crate::fetch_plan::plan::build_plan(&Default::default()).unwrap();
            delivered["baseline"] =
                json!({"composition_digest":plan.composition_digest,"items":[],"tool_names":[]});
            payload[crate::llm_runner_consumer::SEND_PLAN_KEY] = json!({
                "plan":plan.value,"identity":plan.identity,"composition_digest":plan.composition_digest,
            });
        }
        let now = now_ms();
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: effect.into(),
                    task_id: Some(ID.into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some("worker".into()),
                    owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(),
                    intent_epoch: 0,
                    transport: None,
                    payload_json: payload.to_string(),
                    reconcile_deadline: None,
                },
                now,
            )
            .unwrap();
        let clock = Arc::new(AtomicI64::new(now));
        let executor = || {
            LlmRunnerEffectExecutor::new(
                runner.consumer(),
                store.clone(),
                scratch.path().to_owned(),
                Default::default(),
            )
            .with_account_retry_clock_for_test(clock.clone())
        };
        assert_eq!(
            executor()
                .execute_effect(effect, "prompt_session", payload.clone(), None)
                .await
                .unwrap()
                .0,
            DispatchOutcome::OutcomeUnknown
        );
        executor().follow_queued_sends("worker").await.unwrap();
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
        let still_waiting = store.get_task(ID).unwrap().unwrap();
        assert!(read_slot_prompt(&still_waiting).is_none());
        let snapshot = decode_run_status_reply_for_test(error.clone());
        let run_read = async |rt: &Arc<ManagerRuntime>| {
            let task = store.get_task(ID).unwrap().unwrap();
            if event_first {
                *runner.run_status_reply.lock().unwrap() = Some(error.clone());
                rt.work
                    .task_lifecycle_reconcile_broca_run(
                        rt.work_context().ports,
                        "worker",
                        &end_event(&error),
                    )
                    .await;
            } else {
                assert!(
                    rt.work
                        .handle_broca_terminal_status(
                            rt.work_context().ports,
                            &task,
                            "worker",
                            prefrontal_core::manager::BROCA_SUBSTRATE_OWNER,
                            &snapshot,
                            now
                        )
                        .await
                );
            }
        };
        if error_first {
            runner
                .replies
                .lock()
                .unwrap()
                .push_back(json!({"error":{"code":"transient","message":"status unavailable"}}));
            run_read(&rt).await;
            let untouched = store.get_task(ID).unwrap().unwrap();
            assert_eq!(untouched.task_state.as_deref(), Some("running"));
            assert!(read_slot_prompt(&untouched).is_none());
            assert_eq!(parse_run_state(&untouched).queued_send_ids, [effect]);
            runner.replies.lock().unwrap().push_back(terminal.clone());
            run_read(&rt).await;
        } else {
            runner.replies.lock().unwrap().push_back(terminal.clone());
            if first {
                use crate::llm_runner_consumer::first_send_probe::FirstSendProbeOutcome;
                assert_eq!(
                    executor()
                        .probe_unconfirmed_first_send(ID, now)
                        .await
                        .unwrap(),
                    FirstSendProbeOutcome::Waiting
                );
            } else {
                executor().follow_queued_sends("worker").await.unwrap();
            }
            run_read(&rt).await;
        }
        let task = store.get_task(ID).unwrap().unwrap();
        let kept = read_slot_prompt(&task).unwrap().refused_sends.remove(0);
        assert_eq!(task.task_state.as_deref(), Some("running"));
        assert_eq!(
            kept.recorded.send_id,
            format!("{effect}-account-after-{}", vault::RUN)
        );
        if first {
            let item = store
                .create_item(
                    &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                        prefrontal_core::work_graph::types::WorkItemType::Task,
                        "Mason slice",
                    ),
                )
                .unwrap();
            store.link_execution(&item.id, ID).unwrap();
            // The fixture's worker has no folder, and a folder decides who may read an item.
            rusqlite::Connection::open(scratch.path().join("store.sqlite"))
                .unwrap()
                .execute(
                    "UPDATE work_item_executions SET origin_directory=?1 WHERE work_item_id=?2",
                    rusqlite::params![rt.core_ctx.project_root.to_string_lossy(), item.id],
                )
                .unwrap();
            let value = rt
                .work_surface_op(
                    "work.show_composite",
                    json!({"id":item.id,"callerDirectory":rt.core_ctx.project_root}),
                )
                .unwrap();
            let rendered = crate::work_view_render::dispatch(
                "work.render_show",
                &json!({"value":value,"now_ms":now}),
            )
            .unwrap();
            let text = rendered["rendered_text"].as_str().unwrap();
            assert!(
                text.contains(&format!(
                    "the worker hasn't started yet; Prefrontal sends the brief again at {}",
                    crate::clock::iso(kept.retry_at)
                )),
                "{text}"
            );
        }
        // A crash between saving the retry and clearing the queued send can
        // leave both records on disk. Re-read the run error and send refusal.
        store
            .set_task_substrate_run_json(ID, still_waiting.substrate_run_json.as_deref(), now)
            .unwrap();
        let restarted = runtime();
        runner.replies.lock().unwrap().push_back(terminal.clone());
        run_read(&restarted).await;
        executor().follow_queued_sends("worker").await.unwrap();
        let for_retry = read_slot_prompt(&store.get_task(ID).unwrap().unwrap()).unwrap();
        assert_eq!(for_retry.refused_sends.len(), 1);
        assert_eq!(for_retry.refused_sends[0].retry_at, kept.retry_at);
        assert_eq!(for_retry.refused_sends[0].attempts, 0);
        assert_eq!(
            for_retry.refused_sends[0].first_refused_at,
            kept.first_refused_at
        );
        runner.replies.lock().unwrap().push_back(delivered);
        clock.store(kept.retry_at, Relaxed);
        assert!(matches!(
            executor()
                .execute_effect(effect, "prompt_session", payload, None)
                .await
                .unwrap()
                .0,
            DispatchOutcome::Result { .. }
        ));
        run_read(&restarted).await;
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 2);
        let mut original = sends[0].clone();
        original["send_id"] = json!(kept.recorded.send_id);
        if first {
            assert!(original["plan"].is_object());
            assert_eq!(
                parse_run_state(&store.get_task(ID).unwrap().unwrap())
                    .plan
                    .unwrap()
                    .send_id,
                kept.recorded.send_id
            );
        }
        assert_eq!(sends[1], original);
    }
}

#[tokio::test]
async fn vault_wait_preflight_defers_bare_error_but_the_next_poll_settles_an_ordinary_failure() {
    let ordinary = json!({"state":"error","run_id":"run-new","error":{"class":"permanent","provider_code":"request_invalid","message":"ordinary refusal"}});
    let runner = ScriptedRunner::new(
        [
            crate::llm_runner_consumer::send_terminal_0853_tests::pending_sample(),
            json!({"state":"finished","run_id":"run-new","reason":"error"}),
        ],
        true,
    );
    let (_scratch, rt, _) = queued_worker(&runner).await;
    // The event arrives before the result is available. The next ordinary poll
    // follows the send receipt and reads the error without replaying the end event.
    *runner.run_status_reply.lock().unwrap() = Some(json!({"run_id":"run-new","state":"unknown"}));
    let task = || rt.store.get_task("bg_scope_refusal").unwrap().unwrap();
    assert!(
        !rt.work
            .task_lifecycle_reconcile_broca_run(
                rt.work_context().ports,
                "worker",
                &end_event(&ordinary)
            )
            .await
    );
    assert_eq!(parse_run_state(&task()).queued_send_ids, ["send-S"]);
    *runner.run_status_reply.lock().unwrap() = Some(ordinary);
    let (_, snapshot) = rt
        .work
        .llm_runner_status_snapshot_for_task(rt.work_context().ports, &task(), "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Error));
    assert_eq!(
        snapshot.error.as_ref().unwrap()["provider_code"],
        "request_invalid"
    );
    assert!(parse_run_state(&task()).queued_send_ids.is_empty());
    rt.work
        .worker_liveness_apply_broca_terminal(
            rt.work_context().ports,
            &task(),
            &snapshot,
            now_ms(),
            false,
        )
        .await;
    assert_eq!(task().task_state.as_deref(), Some("error"));
    assert_eq!(task().terminal_reason.as_deref(), Some("session_error"));
}

#[tokio::test]
async fn vault_wait_run_error_ends_a_worker_that_has_no_message_left_to_send() {
    let runner = ScriptedRunner::new([vault::pending()[0].clone()], true);
    let (_scratch, rt, _) = queued_worker(&runner).await;
    let task = || rt.store.get_task("bg_scope_refusal").unwrap().unwrap();
    let mut state = parse_run_state(&task());
    // Every record of the fixture's message that could still deliver it.
    state.queued_send_ids.clear();
    state.queued_submission_ids.clear();
    state.pending_steers.clear();
    // The run that failed is the worker's current one. The error of any other run
    // says nothing about the worker.
    state.active_run_id = Some(vault::RUN.into());
    state.latest_run_id = Some(vault::RUN.into());
    rt.store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    *runner.run_status_reply.lock().unwrap() = Some(vault::run_error());
    let (_, status) = rt
        .work
        .llm_runner_status_snapshot_for_task(rt.work_context().ports, &task(), "worker")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
    rt.work
        .worker_liveness_apply_broca_terminal(
            rt.work_context().ports,
            &task(),
            &status,
            now_ms(),
            false,
        )
        .await;
    assert_eq!(task().task_state.as_deref(), Some("error"));
}

#[tokio::test]
async fn vault_wait_started_run_error_takes_the_ordinary_failure_path_without_replay() {
    for (steps, already_active) in [(1, false), (0, true)] {
        let mut error = vault::run_error();
        error["run_id"] = json!("run-new");
        error["usage"] = json!({"steps": steps});
        let send_status = if already_active {
            delivered("turn", "run-new")
        } else {
            json!({"state":"finished","run_id":"run-new","reason":"error"})
        };
        let runner = ScriptedRunner::new([vault::pending()[0].clone(), send_status], true);
        let (_scratch, rt, _) = queued_worker(&runner).await;
        *runner.run_status_reply.lock().unwrap() = Some(error.clone());
        let task = || rt.store.get_task("bg_scope_refusal").unwrap().unwrap();
        let (_, status) = rt
            .work
            .llm_runner_status_snapshot_for_task(rt.work_context().ports, &task(), "worker")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
        rt.work
            .worker_liveness_apply_broca_terminal(
                rt.work_context().ports,
                &task(),
                &status,
                now_ms(),
                false,
            )
            .await;
        assert_eq!(
            task().task_state.as_deref(),
            Some("error"),
            "steps={steps}, already_active={already_active}"
        );
        assert_eq!(task().terminal_reason.as_deref(), Some("session_error"));
        assert!(read_slot_prompt(&task()).is_none_or(|prompt| prompt.refused_sends.is_empty()));
        assert_eq!(runner.sends.lock().unwrap().len(), 1);
    }
}
