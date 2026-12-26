use crate::clock::now_ms;
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::work_recovery_items::{
    broca_provider_error_message, model_side_refusal_code, BROCA_PROVIDER_OUTAGE_LIMIT_MS,
    BROCA_PROVIDER_RETRY_MAX,
};
use crate::manager_runtime::work_session_items::broca_context_overflow_cause;
use crate::manager_runtime::work_settlement_items::run_scoped_finalization_ids;
use crate::runtime_tests::lifecycle::task_lifecycle::{
    completion_notice, notice_text, observe_provider_retry_fixture, parent_notices, poll_broca,
    provider_retry_fixture, register_parent_heads, script_broca_status, seed_auth_paused_task,
    seed_noticed_broca_task, set_pending_error, stream_cut_transcript_message,
    substrate_wait_notice_count, worker_prompts,
};
use crate::task_lifecycle::broca_provider_retry::{
    broca_admission_retry_wait, broca_provider_retry, broca_provider_retry_wait,
    BROCA_PROVIDER_RETRY_KEY,
};
use crate::task_lifecycle::broca_resume::{
    broca_admission_refusal, broca_previous_process_ended_cause, broca_resume_cause,
    broca_runner_interruption_cause,
};
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::ReconcileBackoff;
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use serde_json::{json, Value};

#[tokio::test]
async fn thalamus_chatgpt_usage_limit_worker_waits_at_the_account_reset() {
    use crate::llm_runner_consumer::{parse_subscription_event, LlmRunnerLineageRunState};
    use crate::manager_runtime::work_recovery_items::BROCA_QUOTA_EXHAUSTED_KEY;
    use crate::manager_runtime::work_session_items::BrocaStallObservation;

    const TASK: &str = "bg_provider_retry";
    const SESSION: &str = "ses_provider_retry";
    const RESET: i64 = 1_797_653_100_000;
    let status: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-chatgpt-usage-limit-v1/run-status.json"
    ))
    .unwrap();
    let event: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-chatgpt-usage-limit-v1/run-finished.json"
    ))
    .unwrap();
    let run = event["run_id"].as_str().unwrap();
    let now = RESET - 120_000;
    let (rt, _, sends) = provider_retry_fixture("permanent", false);
    let mut snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(status);
    // The per-run reply omits run_id; the consumer fills it from the request.
    snapshot.run_id = Some(run.to_owned());
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot.clone());
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    let send = state.run_sends.remove("run-provider-1").unwrap();
    state.run_sends.insert(run.to_owned(), send);
    state.active_run_id = Some(run.to_owned());
    state.latest_run_id = Some(run.to_owned());
    rt.store
        .set_task_substrate_run_json(TASK, Some(&serde_json::to_string(&state).unwrap()), now)
        .unwrap();
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert!(
        !rt.work
            .worker_runner_wait(rt.work_context().ports, &task, SESSION, now)
            .await,
        "the finished run is not waiting inside the runner"
    );
    assert!(BrocaStallObservation::from_status(
        &task,
        crate::llm_runner_consumer::map_status_snapshot(&snapshot, false),
        Some(&snapshot),
        now,
    )
    .is_none());

    let bytes = serde_json::to_vec(&json!({"kind":"control", "event":event})).unwrap();
    let event = parse_subscription_event(SESSION, &bytes, false).unwrap();
    let outcome = event.run_outcome.as_ref().unwrap();
    assert_eq!(outcome.state, LlmRunnerLineageRunState::Error);
    assert_eq!(outcome.run_id.as_deref(), Some(run));
    assert!(event.display_flush);
    assert!(
        rt.work
            .task_lifecycle_reconcile_broca_run(rt.work_context().ports, SESSION, &event)
            .await
    );
    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert_eq!(
        parse_llm_runner_run_state(&task)
            .control_terminal_run_id
            .as_deref(),
        Some(run)
    );
    observe_provider_retry_fixture(&rt, now).await;

    let task = rt.store.get_task(TASK).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert!(task.terminal_reason.is_none());
    assert_eq!(broca_provider_retry(&task).attempts, 0);
    let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    assert_eq!(progress[BROCA_QUOTA_EXHAUSTED_KEY]["resetsAtMs"], RESET);
    let (reason, _, retry_at) = crate::routing_wait::mason_task_wait(&rt.store, &task)
        .expect("the terminated account must enter routing wait");
    assert_eq!(
        (reason.as_str(), retry_at),
        ("account_limit_exhausted", RESET)
    );
    assert!(sends.lock().unwrap().is_empty(), "no send before the reset");
}

#[tokio::test]
async fn thalamus_run_media_limit_worker_readers_preserve_permanent_failure() {
    use crate::llm_runner_consumer::{parse_subscription_event, LlmRunnerLineageRunState};
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    use crate::thalamus_run_media_limit_samples_tests::{CODE, SAMPLES};
    use std::sync::Arc;

    const TASK: &str = "bg_provider_retry";
    const SESSION: &str = "ses_provider_retry";
    for sample in SAMPLES {
        for via_finished in [false, true] {
            let (rt, _, _) = provider_retry_fixture("permanent", false);
            let now = now_ms();
            let status = sample.body("status", sample.status);
            let result = sample.body("result", sample.result);
            let run = result["run_id"].as_str().unwrap().to_owned();
            let label = format!("{} via_finished={via_finished}", sample.harness);
            let task = rt.store.get_task(TASK).unwrap().unwrap();
            let mut model: Value =
                serde_json::from_str(task.model_json.as_deref().unwrap()).unwrap();
            model["runner"]["module"] = json!("thalamus-harness");
            model["runner"]["harness"] = json!(sample.harness);
            rt.store
                .set_live_task_model_and_routing(
                    TASK,
                    &model.to_string(),
                    task.routing_json.as_deref().unwrap(),
                    task.row_version,
                    now,
                )
                .unwrap();
            let mut state = parse_llm_runner_run_state(&task);
            let send = state.run_sends.remove("run-provider-1").unwrap();
            state.run_sends.insert(run.clone(), send);
            state.active_run_id = Some(run.clone());
            state.latest_run_id = Some(run.clone());
            rt.store
                .set_task_substrate_run_json(
                    TASK,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now,
                )
                .unwrap();

            let request_run = run.clone();
            let runner = ScriptedBroca::new(Arc::new(move |_, request| {
                let (status, result, request_run) =
                    (status.clone(), result.clone(), request_run.clone());
                Box::pin(async move {
                    match request["method"].as_str().unwrap() {
                        "run.status" if request["params"]["run_id"].is_null() => {
                            Ok(json!({"state":"error"}))
                        }
                        "run.status" => {
                            assert_eq!(request["params"]["run_id"], request_run);
                            // A status without an error body must fall back to run.result.
                            Ok(if via_finished {
                                json!({"state":"error"})
                            } else {
                                status
                            })
                        }
                        "run.result" => {
                            assert_eq!(request["params"]["run_id"], request_run);
                            Ok(result)
                        }
                        "session.read" => Ok(
                            json!({"history_version":1,"incarnation":"media-limit","messages":[]}),
                        ),
                        method => panic!("unexpected worker request {method}: {request}"),
                    }
                })
            }));
            rt.work
                .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));

            if via_finished {
                let frame =
                    json!({"kind":"control", "event":sample.body("finished", sample.finished)});
                let event =
                    parse_subscription_event(SESSION, &serde_json::to_vec(&frame).unwrap(), false)
                        .unwrap();
                let outcome = event.run_outcome.as_ref().unwrap();
                assert_eq!(outcome.run_id.as_deref(), Some(run.as_str()), "{label}");
                assert_eq!(outcome.state, LlmRunnerLineageRunState::Error, "{label}");
                assert!(
                    rt.work
                        .task_lifecycle_reconcile_broca_run(
                            rt.work_context().ports,
                            SESSION,
                            &event
                        )
                        .await,
                    "{label}"
                );
                let task = rt.store.get_task(TASK).unwrap().unwrap();
                assert_eq!(
                    parse_llm_runner_run_state(&task)
                        .control_terminal_run_id
                        .as_deref(),
                    Some(run.as_str()),
                    "{label}"
                );
            }
            observe_provider_retry_fixture(&rt, now).await;
            let task = rt.store.get_task(TASK).unwrap().unwrap();
            assert_eq!(task.task_state.as_deref(), Some("error"), "{label}");
            assert_eq!(
                task.terminal_reason.as_deref(),
                Some("session_error"),
                "{label}"
            );
            assert_eq!(task.session_id.as_deref(), Some(SESSION), "{label}");
            let error = task.last_error.as_deref().unwrap();
            assert!(
                error.contains(&format!("class permanent; provider code {CODE}")),
                "{label}: {error}"
            );
            assert_eq!(broca_provider_retry(&task).attempts, 0, "{label}");
            assert!(broca_provider_retry_wait(&task).is_none(), "{label}");
            assert!(broca_admission_retry_wait(&task).is_none(), "{label}");
            assert!(
                crate::routing_wait::mason_task_wait(&rt.store, &task).is_none(),
                "{label}"
            );
        }
    }
}

#[tokio::test]
async fn worker_placement_provider_failure_names_the_runner() {
    let (rt, _, _) = provider_retry_fixture("permanent", false);
    let id = "bg_provider_retry";
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET model_json=json_set(model_json,'$.runner',json(?2)) WHERE background_task_id=?1",
            rusqlite::params![id, r#"{"module":"thalamus-harness","harness":"opencode2"}"#],
        )
        .unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.worker_placement().module, "thalamus-harness");
    let status = crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
        run_id: Some("run-provider-1".into()),
        error: Some(json!({"class":"permanent", "message":"synthetic provider refusal"})),
        ..Default::default()
    };
    assert!(
        rt.work
            .handle_broca_provider_error(
                rt.work_context().ports,
                &task,
                "ses_provider_retry",
                &status,
                now_ms()
            )
            .await
    );
    let stored = rt.store.get_task(id).unwrap().unwrap();
    let error = stored.last_error.as_deref().unwrap();
    assert!(
        error.contains("thalamus-harness run run-provider-1: provider error"),
        "{error}"
    );
    assert!(error.contains("class permanent"), "{error}");
    assert!(!error.contains("synthetic provider refusal"), "{error}");
    assert!(!error.contains("Broca"), "{error}");
}

#[tokio::test]
async fn terminal_concurrency_full_worker_resumes_at_the_reset_without_a_provider_retry() {
    let (rt, _, sends) = provider_retry_fixture("transient", false);
    let now = now_ms();
    let reset = now + 60_000;
    script_broca_status(
        &rt,
        json!({
            "state":"error", "run_id":"run-provider-1",
            "error":{"class":"transient", "message":"No account has available capacity",
                     "provider_code":"concurrency_full", "routing_code":"no_route", "resets_at_ms":reset},
            "awaits":{"party":"caller", "since_ms":now, "next_ms":reset}
        }),
    );
    observe_provider_retry_fixture(&rt, now).await;

    let id = "bg_provider_retry";
    let task = rt.store.get_task(id).unwrap().unwrap();
    let (reason, _, retry_at) = crate::routing_wait::mason_task_wait(&rt.store, &task)
        .expect("the capacity ending must create a durable routing wait");
    assert_eq!((reason.as_str(), retry_at), ("concurrency_full", reset));
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert!(task.terminal_reason.is_none());
    assert_eq!(broca_provider_retry(&task).attempts, 0);
    assert!(broca_provider_retry_wait(&task).is_none());

    let effect_id = "mason-account-resume-bg_provider_retry-run-provider-1";
    let intent = rt.store.get_intent(effect_id).unwrap().unwrap();
    assert_eq!(intent.next_reconcile_at, Some(reset));
    rt.store
        .release_routing_effect_hold(effect_id, 0, reset - 1)
        .unwrap();
    assert_eq!(
        rt.store
            .get_intent(effect_id)
            .unwrap()
            .unwrap()
            .error_code
            .as_deref(),
        Some("concurrency_full")
    );
    assert!(sends.lock().unwrap().is_empty());

    rt.store
        .release_routing_effect_hold(effect_id, 0, reset)
        .unwrap();
    let due = rt.store.get_intent(effect_id).unwrap().unwrap();
    rt.reconcile_substrate_intent(&due, reset, &ReconcileBackoff::default())
        .await;
    assert_eq!(
        rt.store.get_intent(effect_id).unwrap().unwrap().status,
        EffectStatus::Completed
    );
    assert_eq!(
        sends.lock().unwrap().len(),
        1,
        "the existing continuation sends once at reset"
    );
    assert_eq!(
        broca_provider_retry(&rt.store.get_task(id).unwrap().unwrap()).attempts,
        0
    );
}

#[tokio::test]
async fn captured_broca_quota_continuation_waits_for_provider_reset_then_resumes() {
    let (rt, _, sends) = provider_retry_fixture("transient", false);
    let raw: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/broca-capacity-refusal-1125/continuation.run.status.json"
    ))
    .unwrap();
    let mut status = raw["result"].clone();
    let reset = status["error"]["resets_at_ms"].as_i64().unwrap();
    status["run_id"] = json!("run-provider-1");
    script_broca_status(&rt, status);
    let now = now_ms();
    observe_provider_retry_fixture(&rt, now).await;
    let id = "mason-account-resume-bg_provider_retry-run-provider-1";
    let intent = rt
        .store
        .get_intent(id)
        .unwrap()
        .expect("a terminal caller hint does not mean the runner is holding the run");
    assert_eq!(intent.next_reconcile_at, Some(reset));
    rt.reconcile_substrate_intent(&intent, reset - 1, &ReconcileBackoff::default())
        .await;
    assert!(sends.lock().unwrap().is_empty());
    rt.store.release_routing_effect_hold(id, 0, reset).unwrap();
    let due = rt.store.get_intent(id).unwrap().unwrap();
    rt.reconcile_substrate_intent(&due, reset, &ReconcileBackoff::default())
        .await;
    assert_eq!(sends.lock().unwrap().len(), 1);
    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(broca_provider_retry(&task).attempts, 0);
}

#[tokio::test]
async fn terminal_concurrency_full_worker_uses_caller_next_ms_and_caps_its_recheck() {
    let (rt, _, sends) = provider_retry_fixture("transient", false);
    let session = "ses_provider_retry";
    let now = now_ms();
    let reset = now + 3_600_000;
    script_broca_status(
        &rt,
        json!({
            "state":"error", "run_id":"run-provider-1",
            "error":{"class":"transient", "message":"No account has available capacity",
                     "provider_code":"concurrency_full", "routing_code":"no_route"},
            "awaits":{"party":"caller", "since_ms":now, "next_ms":reset}
        }),
    );
    rt.bootstrap_running_candidacy(session);
    set_pending_error(&rt, session, "Broca run finished with reason error");
    rt.work.drain_pending_errors(rt.work_context().ports).await;

    let id = "bg_provider_retry";
    let task = rt.store.get_task(id).unwrap().unwrap();
    let (reason, since, retry_at) = crate::routing_wait::mason_task_wait(&rt.store, &task).unwrap();
    assert_eq!((reason.as_str(), retry_at), ("concurrency_full", reset));
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(broca_provider_retry(&task).attempts, 0);
    assert!(broca_provider_retry_wait(&task).is_none());
    assert!(sends.lock().unwrap().is_empty());
    let intent = rt
        .store
        .get_intent("mason-account-resume-bg_provider_retry-run-provider-1")
        .unwrap()
        .unwrap();
    assert_eq!(intent.next_reconcile_at, Some(since + 15 * 60_000));
    let wait =
        crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref()).unwrap();
    assert_eq!(wait.provider_resets_at_ms, Some(reset));
    let shown = rt
        .work
        .task_lifecycle_prepare_render_show(
            rt.work_context().ports,
            json!({"value":{"executions":[{"backgroundTaskId":id}]}}),
        )
        .unwrap();
    assert!(shown["value"]["executions"][0]["routingWait"]
        .as_str()
        .unwrap()
        .contains("concurrency_full"));
}

#[tokio::test]
async fn terminal_plain_transient_worker_still_consumes_a_provider_retry() {
    let (rt, _, _) = provider_retry_fixture("transient", false);
    let now = now_ms();
    script_broca_status(
        &rt,
        json!({
            "state":"error", "run_id":"run-provider-1",
            "error":{"class":"transient", "message":"provider temporarily unavailable",
                     "provider_code":"provider_error", "retry_after_secs":12},
            "awaits":{"party":"caller", "since_ms":now}
        }),
    );
    observe_provider_retry_fixture(&rt, now).await;

    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(broca_provider_retry(&task).attempts, 1);
    assert_eq!(
        broca_provider_retry_wait(&task).unwrap().retry_at,
        now + 15_000
    );
    assert!(crate::routing_wait::mason_task_wait(&rt.store, &task).is_none());
}

#[tokio::test]
async fn transient_http_410_still_consumes_a_provider_retry_without_rerouting() {
    for error in [
        json!({"class":"transient", "status":410}),
        json!({"class":"transient", "provider_code":"ModelDeprecated", "status":410}),
    ] {
        assert_eq!(model_side_refusal_code(&error), None, "{error}");
        let (rt, _, _) = provider_retry_fixture("transient", false);
        let now = now_ms();
        script_broca_status(
            &rt,
            json!({"state":"error", "run_id":"run-provider-1", "error":error}),
        );
        observe_provider_retry_fixture(&rt, now).await;

        let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("running"), "{error}");
        let retry = broca_provider_retry(&task);
        assert_eq!(retry.attempts, 1, "{error}");
        assert!(retry.terminal_model_refusal.is_none(), "{error}");
    }
}

#[tokio::test]
async fn runner_length_refusal_worker_fails_without_retry_and_notifies_parent() {
    use crate::llm_runner_consumer::runner_length_refusal_tests::{sample, PROVIDER_MESSAGE};

    for via_run_finished in [false, true] {
        let rt = runtime();
        register_parent_heads(&rt);
        let (task_id, session_id) = ("bg_length_refusal", "ses_length_refusal");
        seed_noticed_broca_task(&rt, task_id, session_id);
        rt.bootstrap_running_candidacy(session_id);
        let error = sample()["error"].clone();
        assert_eq!(error["class"], "permanent");
        assert!(
            broca_context_overflow_cause(&error).is_none(),
            "not the legacy class=context_overflow revival"
        );
        assert!(crate::routing_wait::mason_run_wait(&error, None, now_ms()).is_none());
        script_broca_status(&rt, sample());
        if via_run_finished {
            // A reason-only run_finished control asks the status reader for the error.
            set_pending_error(&rt, session_id, "Broca run finished with reason error");
            rt.work.drain_pending_errors(rt.work_context().ports).await;
        } else {
            poll_broca(&rt, session_id).await;
        }
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("error"));
        assert_eq!(task.terminal_reason.as_deref(), Some("session_error"));
        assert_eq!(broca_provider_retry(&task).attempts, 0);
        assert!(broca_provider_retry_wait(&task).is_none());
        assert!(broca_admission_retry_wait(&task).is_none());
        assert_eq!(task.session_id.as_deref(), Some(session_id));
        assert!(
            worker_prompts(&rt, "").is_empty(),
            "no retry, continuation or context revival"
        );
        let last_error = task.last_error.as_deref().unwrap();
        assert!(last_error.contains("class permanent"), "{last_error}");
        assert!(
            last_error.contains("provider code context_overflow"),
            "{last_error}"
        );
        assert!(!last_error.contains(PROVIDER_MESSAGE), "{last_error}");
        let (_, notify_id) = run_scoped_finalization_ids(&task);
        let failure = completion_notice(&rt, &notify_id)
            .unwrap()
            .expect("parent failure notice");
        let payload: Value = serde_json::from_str(&failure.payload_json).unwrap();
        assert_eq!(payload["no_reply"], false);
        let text = notice_text(&payload);
        assert!(!text.contains(PROVIDER_MESSAGE), "{text}");
        assert!(text.contains("context_overflow"), "{text}");
    }
}

#[tokio::test]
async fn open_transient_1113_queued_worker_retries_or_continues_with_a_bound() {
    use crate::broca_open_transient_samples::{status, QUEUED};
    for pair in QUEUED {
        for bytes in [pair.before, pair.after] {
            for replay in [false, true] {
                let (rt, _, sends) = provider_retry_fixture("transient", false);
                if !replay {
                    rt.work
                        .unconditional_completion_sweep_transcripts
                        .lock()
                        .unwrap()
                        .insert(
                            "ses_provider_retry".into(),
                            vec![stream_cut_transcript_message(
                                "assistant",
                                now_ms(),
                                false,
                                vec![CanonicalPart::ToolCall {
                                    name: "bash".into(),
                                    in_flight: None,
                                    input: json!({"command":"git commit"}),
                                    state: None,
                                    call_id: Some("side-effect-call".into()),
                                    started_at: Some(now_ms()),
                                }],
                            )],
                        );
                }
                let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
                let now = now_ms();
                let snapshot = status(bytes);
                assert!(broca_admission_refusal(&snapshot).is_none());
                assert!(
                    rt.work
                        .handle_broca_terminal_status(
                            rt.work_context().ports,
                            &task,
                            "ses_provider_retry",
                            BROCA_SUBSTRATE_OWNER,
                            &snapshot,
                            now
                        )
                        .await
                );
                let stored = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
                assert_eq!(
                    stored.task_state.as_deref(),
                    Some("running"),
                    "{}",
                    pair.name
                );
                let wait = broca_provider_retry_wait(&stored)
                    .expect("transient class reserves a provider retry");
                assert_eq!(wait.retry_at, now + 15_000);
                assert_eq!(wait.replay_turn, replay);
                assert_eq!(broca_provider_retry(&stored).attempts, 1);
                assert!(sends.lock().unwrap().is_empty());
                // Re-observing one failed run must not spend another retry or slide the wait.
                rt.work
                    .handle_broca_terminal_status(
                        rt.work_context().ports,
                        &stored,
                        "ses_provider_retry",
                        BROCA_SUBSTRATE_OWNER,
                        &snapshot,
                        now + 1,
                    )
                    .await;
                let stored = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
                assert_eq!(broca_provider_retry(&stored).attempts, 1);
                assert_eq!(
                    broca_provider_retry_wait(&stored).unwrap().retry_at,
                    wait.retry_at
                );
            }

            for missing_send in [false, true] {
                let (rt, _, sends) = provider_retry_fixture("transient", false);
                let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
                let now = now_ms();
                if missing_send {
                    let mut state = parse_llm_runner_run_state(&task);
                    state.last_send = None;
                    state.run_sends.clear();
                    rt.store
                        .set_task_substrate_run_json(
                            &task.background_task_id,
                            Some(&serde_json::to_string(&state).unwrap()),
                            now,
                        )
                        .unwrap();
                } else {
                    let mut retry = broca_provider_retry(&task);
                    retry.attempts = BROCA_PROVIDER_RETRY_MAX;
                    retry.failing_since_ms = Some(now - BROCA_PROVIDER_OUTAGE_LIMIT_MS);
                    assert!(rt.work.persist_progress_key(
                        &task.background_task_id,
                        BROCA_PROVIDER_RETRY_KEY,
                        Some(json!(retry)),
                        now
                    ));
                }
                let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
                rt.work
                    .handle_broca_terminal_status(
                        rt.work_context().ports,
                        &task,
                        "ses_provider_retry",
                        BROCA_SUBSTRATE_OWNER,
                        &status(bytes),
                        now,
                    )
                    .await;
                let stored = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
                assert_eq!(stored.task_state.as_deref(), Some("error"), "{}", pair.name);
                let expected = if missing_send {
                    "cannot retry safely: the admitting turn is not recorded"
                } else {
                    "it failed again after 4 retries in a row, so the worker stopped"
                };
                assert!(stored.last_error.as_deref().unwrap().contains(expected));
                assert!(sends.lock().unwrap().is_empty());
            }
        }
    }
}

#[test]
fn run_provider_code_resume_context_and_account_classifiers_match() {
    use crate::broca_run_provider_code_samples::PAIRS;

    for pair in PAIRS {
        for sample in [&pair.before, &pair.after] {
            let status = sample.status();
            assert!(broca_admission_refusal(&status).is_none(), "{}", pair.name);
            assert!(broca_runner_interruption_cause(
                status.reason.as_deref(),
                &[json!("interrupt_reason")]
            )
            .is_none());
            assert!(broca_previous_process_ended_cause(status.error.as_ref()).is_none());
            let cause = broca_resume_cause(
                status.reason.as_deref(),
                status.error.as_ref(),
                &[],
                None,
                None,
                0,
                None,
                1_000,
            );
            assert_eq!(cause.kind, "worker_or_unknown", "{}", pair.name);
            let result = sample.result();
            let head = sample.head();
            let control: Value = serde_json::from_slice(sample.control).unwrap();
            for error in [
                status.error.as_ref(),
                result.error.as_ref(),
                head.get("last_run_error"),
                control["unit"].get("error"),
            ]
            .into_iter()
            .flatten()
            {
                assert!(
                    broca_context_overflow_cause(error).is_none(),
                    "{}",
                    pair.name
                );
                // Since permanent provider_error HTTP 400 counts as a model-side
                // refusal, the after sample (with a provider code) excludes the
                // route; the before sample (without one) does not.
                assert_eq!(
                    model_side_refusal_code(error).is_some(),
                    error.get("provider_code").and_then(Value::as_str) == Some("provider_error")
                        && error.get("status").and_then(Value::as_u64) == Some(400),
                    "{}",
                    pair.name
                );
                assert!(crate::llm_runner_consumer::broca_quota_exhaustion(error, 1_000).is_none());
                assert!(crate::llm_runner_consumer::account_scoped_limit(error).is_none());
                assert!(crate::routing_wait::mason_run_wait(error, None, 1_000).is_none());
                assert!(!crate::routing_wait::terminal_account_limit(error));
                assert!(
                    prefrontal_core::manager::provider_policy::ProviderPolicyRefusal::from_error(
                        "stub", error, 1_000
                    )
                    .is_none()
                );
            }
        }
    }
}

#[tokio::test]
async fn run_provider_code_terminal_provider_retry_and_work_show_match() {
    use crate::broca_run_provider_code_samples::{Case, PAIRS};

    for pair in PAIRS.iter().filter(|pair| pair.case != Case::Auth) {
        let now = now_ms();
        let mut decisions = Vec::new();
        for (sample, after) in [(&pair.before, false), (&pair.after, true)] {
            let (rt, _, sends) = provider_retry_fixture("transient", false);
            let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
            let mut status = sample.status();
            // Bind the captured ending to the fixture's already-admitted run. Error bytes
            // and state are untouched; only the independent run identity is substituted.
            status.run_id = parse_llm_runner_run_state(&task)
                .status_run_id()
                .map(str::to_owned);
            assert!(
                rt.work
                    .handle_broca_terminal_status(
                        rt.work_context().ports,
                        &task,
                        "ses_provider_retry",
                        BROCA_SUBSTRATE_OWNER,
                        &status,
                        now
                    )
                    .await,
                "{}",
                pair.name
            );
            let stored = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
            let retry = broca_provider_retry(&stored);
            let wait = broca_provider_retry_wait(&stored);
            let transient = pair.case == Case::Transient;
            assert_eq!(retry.attempts, u32::from(transient), "{}", pair.name);
            assert_eq!(wait.is_some(), transient, "{}", pair.name);
            assert_eq!(
                retry.terminal_model_refusal.is_some(),
                after && !transient,
                "{}",
                pair.name
            );
            assert_eq!(stored.session_id.as_deref(), Some("ses_provider_retry"));
            assert!(
                sends.lock().unwrap().is_empty(),
                "a poll reserves retry, it does not send"
            );
            assert!(worker_prompts(&rt, "broca-context-overflow-revive-").is_empty());
            assert!(worker_prompts(&rt, "broca-interrupt-resume-").is_empty());
            let detail = broca_provider_error_message(
                &task,
                "run-provider-1",
                status.error.as_ref().unwrap(),
            );
            let code = if transient {
                "transient"
            } else {
                "provider_error"
            };
            assert_eq!(
                detail.contains(&format!("provider code {code}")),
                after,
                "{}",
                pair.name
            );
            assert!(!detail.contains("upstream_detail"));
            assert!(!detail.contains("synthetic codeless provider refusal"));
            if transient {
                let shown = rt
                    .work
                    .task_lifecycle_prepare_render_show(
                        rt.work_context().ports,
                        json!({"value":{"executions":[{"backgroundTaskId":"bg_provider_retry"}]}}),
                    )
                    .unwrap();
                let wording = shown["value"]["executions"][0]["routingWait"]
                    .as_str()
                    .unwrap();
                assert!(wording.contains("waiting on provider retry"), "{wording}");
                assert_eq!(
                    wording.contains("provider code transient"),
                    after,
                    "{wording}"
                );
                assert_eq!(wait.as_ref().unwrap().retry_at, now + 15_000);
            } else {
                assert_eq!(stored.terminal_reason.as_deref(), Some("session_error"));
                assert!(stored.last_error.as_deref().unwrap().contains(&detail));
            }
            decisions.push((
                stored.task_state,
                stored.terminal_reason,
                retry.attempts,
                wait.map(|wait| (wait.retry_at, wait.replay_turn)),
            ));
        }
        assert_eq!(decisions[0], decisions[1], "{}", pair.name);
    }
}

#[tokio::test]
async fn run_provider_code_auth_pause_retains_one_credential_notice() {
    use crate::broca_run_provider_code_samples::{Case, PAIRS};

    for pair in PAIRS.iter().filter(|pair| pair.case == Case::Auth) {
        let mut decisions = Vec::new();
        for sample in [&pair.before, &pair.after] {
            let rt = runtime();
            let (task_id, session_id) = ("bg_code_auth", "ses_code_auth");
            seed_auth_paused_task(&rt, task_id, session_id);
            let task = rt.store.get_task(task_id).unwrap().unwrap();
            let mut status = sample.status();
            status.run_id = parse_llm_runner_run_state(&task)
                .status_run_id()
                .map(str::to_owned);
            *rt.work.llm_runner_status_override.lock().unwrap() = Some(status);
            poll_broca(&rt, session_id).await;
            poll_broca(&rt, session_id).await;
            assert_eq!(substrate_wait_notice_count(&rt), 1, "{}", pair.name);
            assert!(parent_notices(&rt, "broca-stall-").is_empty());
            let stored = rt.store.get_task(task_id).unwrap().unwrap();
            assert_eq!(stored.task_state.as_deref(), Some("running"));
            assert_eq!(stored.session_id.as_deref(), Some(session_id));
            assert!(broca_provider_retry_wait(&stored).is_none());
            decisions.push((
                stored.task_state,
                stored.session_id,
                substrate_wait_notice_count(&rt),
            ));
        }
        assert_eq!(decisions[0], decisions[1], "{}", pair.name);
    }
}

#[tokio::test]
async fn reader_0854_mason_handover_error_fails_task_without_retry_or_resume() {
    for error in crate::llm_runner_consumer::reader_0854_tests::handover_errors() {
        let (rt, _, sends) = provider_retry_fixture("transient", false);
        let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
        let run = parse_llm_runner_run_state(&task)
            .status_run_id()
            .unwrap()
            .to_owned();
        let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"run_id":run,"state":"error","error":error}),
        );
        assert!(
            rt.work
                .handle_broca_terminal_status(
                    rt.work_context().ports,
                    &task,
                    "ses_provider_retry",
                    BROCA_SUBSTRATE_OWNER,
                    &status,
                    now_ms()
                )
                .await
        );
        let stored = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
        assert_eq!(stored.task_state.as_deref(), Some("error"));
        assert_eq!(stored.terminal_reason.as_deref(), Some("session_error"));
        assert_eq!(broca_provider_retry(&stored).attempts, 0);
        assert!(broca_provider_retry_wait(&stored).is_none());
        assert!(sends.lock().unwrap().is_empty());
        assert!(worker_prompts(&rt, "broca-interrupt-resume-").is_empty());
        assert!(worker_prompts(&rt, "broca-context-overflow-revive-").is_empty());
        let detail = stored.last_error.as_deref().unwrap();
        assert!(
            detail.contains("class handover_failed; provider code provider_error"),
            "{detail}"
        );
        assert!(!detail.contains("prompt hand-over failed"), "{detail}");
    }
}
