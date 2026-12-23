use super::*;
use crate::effect_dispatch::EffectExecutor;
use crate::test_support::runner::{store_with_broca_task, ScriptedBroca};

const SESSION: &str = "cache-policy-worker";

fn cache_policy_runner() -> Arc<ScriptedBroca> {
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            match request["method"].as_str().unwrap() {
                "session.baseline" => Ok(json!({"state":"not_yet"})),
                // Broca can accept a send while ignoring the old top-level keep_warm.
                OP_SESSION_SEND => Ok(json!({"state":"active", "run_id":"run-after-restart"})),
                method => panic!("unexpected runner call: {method}"),
            }
        })
    }));
    *runner.description.lock().unwrap() = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/broca-role-describe-0.4.112/role-describe-reply.json"
    ))
    .unwrap();
    runner
}

fn initial_prompt() -> Value {
    let plan = crate::fetch_plan::plan::build_plan(&Default::default()).unwrap();
    json!({
        "target_session_id": SESSION,
        "prompt": "Start work",
        "model": {"providerID":"anthropic", "modelID":"claude-haiku"},
        (SEND_PLAN_KEY): {"plan":plan.value, "identity":plan.identity, "composition_digest":plan.composition_digest},
        (SESSION_SEND_FRAME_KEY): true,
    })
}

fn worker_executor(
    runner: &Arc<ScriptedBroca>,
    root: &prefrontal_core_store::ScratchDir,
) -> LlmRunnerEffectExecutor {
    let store = store_with_broca_task(root, SESSION);
    LlmRunnerEffectExecutor::new(
        runner.consumer_with_store(store.clone()),
        store,
        root.path().to_owned(),
        Default::default(),
    )
}

fn assert_cache_policy_send(runner: &ScriptedBroca) {
    let calls = runner.calls.lock().unwrap();
    let sends: Vec<_> = calls
        .iter()
        .filter(|(_, _, call)| call["method"] == OP_SESSION_SEND)
        .collect();
    assert_eq!(sends.len(), 1, "{calls:?}");
    let (_, _, request) = sends[0];
    let sent = &request["params"];
    assert_eq!(
        sent["plan"]["cache"],
        json!({"ttl":"short","keep_warm":"off"})
    );
    assert!(sent.get("cache").is_none(), "{sent}");
    assert!(sent.get("keep_warm").is_none(), "{sent}");
}

#[tokio::test]
async fn cache_policy_worker_send_reads_a_cold_description_before_projection() {
    let root = prefrontal_core_store::ScratchDir::new("cache-policy-cold-send");
    let runner = cache_policy_runner();
    let executor = worker_executor(&runner, &root);
    let (outcome, _) = executor
        .execute_effect("first", "prompt_session", initial_prompt(), None)
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Result { .. }),
        "{outcome:?}"
    );
    assert_cache_policy_send(&runner);
}

#[tokio::test]
async fn cache_policy_worker_send_waits_for_description_when_broca_is_restarting() {
    let root = prefrontal_core_store::ScratchDir::new("cache-policy-restarting-send");
    let runner = cache_policy_runner();
    *runner.describe_error.lock().unwrap() =
        Some(json!({"code":"module_reloading", "message":"runner restarting"}));
    let executor = worker_executor(&runner, &root);
    let (outcome, _) = executor
        .execute_effect("first", "prompt_session", initial_prompt(), None)
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Deferred { .. }),
        "{outcome:?}"
    );
    assert!(runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(_, _, call)| call["method"] == "role.describe"));
    *runner.describe_error.lock().unwrap() = None;
    let (outcome, _) = executor
        .execute_effect("first", "prompt_session", initial_prompt(), None)
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Result { .. }),
        "{outcome:?}"
    );
    assert_cache_policy_send(&runner);
}

#[tokio::test]
async fn cache_policy_creating_sends_use_short_for_claude_masons_and_long_for_heads() {
    let root = prefrontal_core_store::ScratchDir::new("cache-policy-mason-and-head");
    let runner = cache_policy_runner();
    runner.description.lock().unwrap()["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("cache_tool_waits"));
    let executor = worker_executor(&runner, &root);
    let mut mason = initial_prompt();
    mason["work_class"] = json!("mason");
    let (outcome, _) = executor
        .execute_effect("first-mason", "prompt_session", mason, None)
        .await
        .unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Result { .. }),
        "{outcome:?}"
    );

    let mut head_plan = crate::fetch_plan::plan::build_plan(&Default::default()).unwrap();
    let policy = crate::cache_policy::for_root(root.path()).await.unwrap();
    crate::cache_policy::decorate_plan(
        &mut head_plan,
        crate::cache_policy::head_plan_policy(policy),
    )
    .unwrap();
    runner
        .consumer()
        .raw_call(
            root.path(),
            "alfonso:head:cache-policy-test",
            OP_SESSION_SEND,
            json!({
                "send_id": "first-head", "prompt": "Start work", "plan": head_plan.value,
                "model": {"provider":"anthropic", "model":"claude-haiku"},
                (RAW_OPENS_SESSION_KEY): true,
            }),
        )
        .await
        .unwrap();

    let calls = runner.calls.lock().unwrap();
    let sends: Vec<_> = calls
        .iter()
        .filter(|(_, _, call)| call["method"] == OP_SESSION_SEND)
        .map(|(_, _, call)| &call["params"])
        .collect();
    assert_eq!(sends.len(), 2, "{calls:?}");
    assert_eq!(sends[0]["work_class"], "mason");
    assert_eq!(
        sends[0]["plan"]["cache"],
        json!({"ttl":"short", "keep_warm":"tool_waits"})
    );
    assert_eq!(
        sends[1]["plan"]["cache"],
        json!({"ttl":"long", "keep_warm":"auto"})
    );
}

fn cache_description(policy: bool, tool_waits: bool) -> Value {
    let capabilities: Vec<_> = [(policy, "cache_policy"), (tool_waits, "cache_tool_waits")]
        .into_iter()
        .filter_map(|(declared, name)| declared.then_some(name))
        .collect();
    json!({"majors":[{"version":"llm-runner/v1"}], "capabilities": capabilities})
}

fn mason_request(planned: bool) -> Value {
    let mut request = json!({
        "send_id":"first-worker", "prompt":"Start work", "work_class":"mason",
        "model":{"provider":"anthropic","model":"claude-haiku"},
        "keep_warm":"auto", "cache":{"role":"primary","ttl":"5m"},
    });
    if planned {
        request["plan"] = crate::fetch_plan::plan::build_plan(&Default::default())
            .unwrap()
            .value;
    }
    request
}

fn wire_sends(runner: &ScriptedBroca) -> Vec<Value> {
    runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, _, call)| call["method"] == OP_SESSION_SEND)
        .map(|(_, _, call)| call["params"].clone())
        .collect()
}

fn assert_worker_cache(sent: &Value, planned: bool, broca: bool, policy: bool, tool_waits: bool) {
    if policy {
        let expected =
            json!({"ttl":"short", "keep_warm": if tool_waits { "tool_waits" } else { "auto" }});
        if planned {
            assert_eq!(sent["plan"]["cache"], expected, "{sent}");
            assert!(sent.get("cache").is_none(), "{sent}");
        } else {
            assert_eq!(sent["cache"], expected, "{sent}");
        }
    } else {
        assert!(sent["plan"].get("cache").is_none(), "{sent}");
        if broca {
            assert_eq!(sent["cache"], json!({"role":"primary","ttl":"5m"}));
        } else {
            assert!(sent.get("cache").is_none(), "{sent}");
        }
    }
    if broca && !policy {
        assert_eq!(sent["keep_warm"], "auto");
    } else {
        assert!(sent.get("keep_warm").is_none(), "{sent}");
    }
    assert!(sent.get("core_worker_cache_fallback").is_none(), "{sent}");
}

#[tokio::test]
async fn cache_policy_worker_tool_waits_follows_the_placed_harness_description() {
    use prefrontal_core::manager::substrate::WorkerPlacement;

    let root = prefrontal_core_store::ScratchDir::new("cache-policy-worker-harnesses");
    let runner = cache_policy_runner();
    let store = store_with_broca_task(&root, SESSION);
    for (module, harness, policy, tool_waits) in [
        (MODULE_ID, "broca", true, true),
        (MODULE_ID, "broca", true, false),
        (MODULE_ID, "broca", false, false),
        (THALAMUS_MODULE_ID, "claude-code", true, true),
        (THALAMUS_MODULE_ID, "claude-code", true, false),
        (THALAMUS_MODULE_ID, "opencode", false, false),
    ] {
        let consumer =
            runner.placed_consumer(store.clone(), WorkerPlacement::new(module, Some(harness)));
        *runner.description.lock().unwrap() = cache_description(policy, tool_waits);
        runner.calls.lock().unwrap().clear();
        for planned in [true, false] {
            let mut request = mason_request(planned);
            request["send_id"] = json!(format!("{harness}-{policy}-{tool_waits}-{planned}"));
            consumer
                .apply_session_send_capabilities(root.path(), SESSION, &mut request, true)
                .await
                .unwrap();
            consumer
                .send_call(root.path(), SESSION, None, OP_SESSION_SEND, request)
                .await
                .unwrap();
            assert_worker_cache(
                wire_sends(&runner).last().unwrap(),
                planned,
                module == MODULE_ID,
                policy,
                tool_waits,
            );
        }
        let calls = runner.calls.lock().unwrap();
        let (_, binding, _) = calls
            .iter()
            .find(|(_, _, call)| call["method"] == "role.describe")
            .unwrap();
        if module == THALAMUS_MODULE_ID {
            assert_eq!(binding.harness, harness);
        }
    }
}

#[tokio::test]
async fn cache_policy_worker_refused_tool_waits_falls_back_after_restart() {
    let root = prefrontal_core_store::ScratchDir::new("cache-policy-worker-downgrade");
    for module in [MODULE_ID, THALAMUS_MODULE_ID] {
        for (planned, policy) in [(true, true), (true, false), (false, true), (false, false)] {
            let runner = ScriptedBroca::new(Arc::new(move |_, request| {
                Box::pin(async move {
                    match request["method"].as_str().unwrap() {
                        "session.baseline" => Ok(json!({"state":"not_yet"})),
                        OP_SESSION_SEND => {
                            let params = &request["params"];
                            if params["cache"]["keep_warm"] == "tool_waits"
                                || params["plan"]["cache"]["keep_warm"] == "tool_waits"
                            {
                                return Err(
                                    json!({"code":"invalid_params","message":"unsupported cache mode",
                                    "detail":{"field": if planned { "plan.cache" } else { "cache" }}}),
                                );
                            }
                            Ok(json!({"state":"active", "run_id":"run-after-restart"}))
                        }
                        method => panic!("unexpected runner call: {method}"),
                    }
                })
            }));
            let mut consumer =
                crate::test_support::runner::consumer_with_raw_call_transport(runner.clone());
            consumer.target = RouteTarget::ManagementSurface {
                module_id: module.into(),
            };
            *runner.description.lock().unwrap() = cache_description(true, true);
            let mut request = mason_request(planned);
            consumer
                .apply_session_send_capabilities(root.path(), SESSION, &mut request, true)
                .await
                .unwrap();
            *runner.description.lock().unwrap() = cache_description(policy, false);
            consumer
                .send_call(root.path(), SESSION, None, OP_SESSION_SEND, request)
                .await
                .unwrap();
            let sends = wire_sends(&runner);
            assert_eq!(sends.len(), 2, "{sends:?}");
            assert_eq!(sends[0]["send_id"], sends[1]["send_id"]);
            assert_worker_cache(&sends[0], planned, module == MODULE_ID, true, true);
            assert_worker_cache(&sends[1], planned, module == MODULE_ID, policy, false);
        }
    }
}

#[tokio::test]
async fn cache_policy_worker_without_a_cache_does_not_warm() {
    let root = prefrontal_core_store::ScratchDir::new("cache-policy-worker-no-cache");
    let runner = cache_policy_runner();
    *runner.description.lock().unwrap() = cache_description(true, true);
    let mut request = mason_request(false);
    request["cache"] = json!({"mode":"none"});
    runner
        .consumer()
        .raw_call(root.path(), SESSION, OP_SESSION_SEND, request)
        .await
        .unwrap();
    assert_eq!(
        wire_sends(&runner)[0]["cache"],
        json!({"ttl":"none","keep_warm":"off"})
    );
}

#[tokio::test]
async fn cache_policy_raw_send_is_retryable_when_description_is_unavailable() {
    let root = prefrontal_core_store::ScratchDir::new("cache-policy-raw-send");
    let runner = cache_policy_runner();
    let consumer = runner.consumer();
    *runner.describe_error.lock().unwrap() =
        Some(json!({"code":"module_reloading", "message":"runner restarting"}));
    let send = json!({
        "send_id": "first", "prompt": "Start work", "plan": {"tool_items": []},
        "cache": {"role": "primary", "ttl": "5m"}, (RAW_OPENS_SESSION_KEY): true,
    });
    let result = consumer
        .raw_call(root.path(), SESSION, OP_SESSION_SEND, send.clone())
        .await;
    let error = result.expect_err("capability discovery was refused");
    assert!(matches!(error, CallError::NotSent(_)), "{error:?}");
    let cause = mapped_read_call_error(OP_SESSION_SEND, error);
    assert!(
        matches!(&cause, LlmRunnerConsumerError::Module { method, code, .. }
        if method == "role.describe" && code == "module_reloading"),
        "{cause:?}"
    );
    assert!(runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(_, _, call)| call["method"] == "role.describe"));

    *runner.describe_error.lock().unwrap() = None;
    consumer
        .raw_call(root.path(), SESSION, OP_SESSION_SEND, send)
        .await
        .unwrap();
    assert_cache_policy_send(&runner);
}
