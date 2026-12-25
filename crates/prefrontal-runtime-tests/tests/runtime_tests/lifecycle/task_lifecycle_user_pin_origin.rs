use crate::clock::now_ms;
use crate::manager_runtime::tests::runtime_with_cooldown_recorder;
use crate::runtime_tests::lifecycle::task_lifecycle::{
    host_routed_go_plan_launch_params, observe_provider_retry_fixture, provider_retry_fixture,
    GO_PLAN_ROUTE,
};
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry_wait;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::manager::WorkerSubstrate;
use serde_json::{json, Value};

#[tokio::test]
async fn pinned_and_frozen_capacity_holds_reprobe_the_same_workload_at_reset() {
    use crate::routing_cooldown::concurrency_full_tests as sample;
    for (workload, explicit) in [("mason", true), ("mason", false), ("lab", false)] {
        let reset = now_ms() + 60_000;
        let (router, link) =
            sample::recorder_refusing(Some(sample::select_refusal_resetting_at(reset)));
        let rt = runtime_with_cooldown_recorder(router);
        let project = crate::task_lifecycle::launch_admission::tests::Fixture::new();
        rt.core_ctx
            .projects_consumer
            .store(project.authority.clone());
        let mut params = host_routed_go_plan_launch_params(&project.home);
        params["agent"] = json!(workload);
        params["workload"] = json!(workload);
        if explicit {
            params["routing"]["modelPin"] = json!(GO_PLAN_ROUTE);
        } else {
            params["model"] = json!({"providerID":"opencode-go","modelID":"deepseek-v4.1-flash",
                "runner":crate::routing_wire::RunnerModel::broca("opencode-go","deepseek-v4.1-flash",None)});
            params["routing"] = json!({"routeKey":GO_PLAN_ROUTE,"requirements":{"iq":90,"eq":0}});
        }
        let reply = rt.launch(params).await.unwrap();
        assert_eq!(reply["state"], "waiting", "{workload}/{explicit}: {reply}");
        assert_eq!(reply["reason"], "concurrency_full");
        assert_eq!(reply["retryAt"], reset);
        let id = reply["backgroundTaskId"].as_str().unwrap();
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(rt
            .work
            .reprobe_account_launch(rt.work_context().ports, &task, reset - 1)
            .await
            .is_none());
        let calls = || {
            link.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call["method"] == "route.select")
                .map(|call| call["params"].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(calls().len(), 1);
        assert!(rt
            .work
            .reprobe_account_launch(rt.work_context().ports, &task, reset)
            .await
            .is_none());
        let calls = calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["consumer"], calls[1]["consumer"]);
        if workload == "lab" {
            assert_eq!(calls[1]["consumer"], prefrontal_core::module_name!(".lab"));
        }
        assert_eq!(calls[0]["pin"], calls[1]["pin"]);
        assert!(calls[1].get("pin_fallback").is_none());
        assert!(rt
            .store
            .get_task(id)
            .unwrap()
            .unwrap()
            .finalized_at
            .is_none());
    }
}

#[tokio::test]
async fn mason_launch_user_pin_origin_is_capability_gated() {
    let f = crate::task_lifecycle::launch_admission::tests::Fixture::new();
    let mut baseline = None;
    for supports_origin in [false, true] {
        let (recorder, requests) =
            crate::routing_cooldown::v1_select_wire_tests::pin_origin_recorder(
                supports_origin,
                "opencode-go",
                "deepseek-v4.1-flash",
                None,
            );
        let rt = runtime_with_cooldown_recorder(recorder);
        rt.core_ctx.projects_consumer.store(f.authority.clone());
        rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}}))
            .unwrap();
        let held = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);
        let mut params = host_routed_go_plan_launch_params(&f.home);
        params["routing"]["modelPin"] = json!(GO_PLAN_ROUTE);
        let reply = rt.launch(params).await.unwrap();
        assert_eq!(reply["state"], "queued", "{reply}");
        drop(held);
        let calls = requests();
        assert_eq!(calls.len(), 1);
        let mut body = calls[0]["params"].clone();
        assert_eq!(body["pin"], GO_PLAN_ROUTE);
        if supports_origin {
            assert_eq!(
                body.as_object_mut().unwrap().remove("pin_origin"),
                Some(json!("user"))
            );
            assert_eq!(
                &serde_json::to_vec(&body).unwrap(),
                baseline.as_ref().unwrap()
            );
        } else {
            assert!(body.get("pin_origin").is_none());
            baseline = Some(serde_json::to_vec(&body).unwrap());
        }
    }
}

#[tokio::test]
async fn frozen_launch_user_pin_origin_follows_the_callers_model_pin() {
    for user_pin in [false, true] {
        let (recorder, requests) =
            crate::routing_cooldown::v1_select_wire_tests::pin_origin_recorder(
                true,
                "opencode-go",
                "deepseek-v4.1-flash",
                None,
            );
        let rt = runtime_with_cooldown_recorder(recorder);
        let mut params = host_routed_go_plan_launch_params("");
        params["routing"]
            .as_object_mut()
            .unwrap()
            .remove("decisionID");
        if user_pin {
            params["routing"]["modelPin"] = json!(GO_PLAN_ROUTE);
        }
        rt.work
            .complete_frozen_launch_decision(
                &mut params,
                "mason",
                WorkerSubstrate::Broca,
                "bg_frozen_pin",
                None,
                "parent",
            )
            .await
            .unwrap();
        let calls = requests();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["params"]["pin"], GO_PLAN_ROUTE);
        // A frozen model without the caller's pin may be routing's own earlier
        // choice, which must not spend into routing's Claude keep-free margin.
        assert_eq!(
            calls[0]["params"].get("pin_origin"),
            user_pin.then_some(&json!("user"))
        );
    }
}

#[tokio::test]
async fn service_tier_user_pin_origin_excludes_routing_chosen_route_keys() {
    for user_pin in [false, true] {
        let (recorder, requests) =
            crate::routing_cooldown::v1_select_wire_tests::pin_origin_recorder(
                true,
                "opencode-go",
                "deepseek-v4.1-flash",
                Some(cortexkit_role_routing::service_tier::ServiceTier::Standard),
            );
        let rt = runtime_with_cooldown_recorder(recorder);
        let mut routing = json!({"targetAgent":"mason", "consumer":prefrontal_core::module_name!(".mason"),
            "requirements":{"iq":90,"eq":0}, "routeKey":GO_PLAN_ROUTE, "service_tier":"fast", "service_tier_override":"standard"});
        if user_pin {
            routing["modelPin"] = json!(GO_PLAN_ROUTE);
        }
        let task = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_tier_pin_origin".into(),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    initial_prompt_json: Some(json!({"workload":"mason"}).to_string()),
                    routing_json: Some(routing.to_string()),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        rt.work
            .refresh_mason_service_tier(
                rt.work_context().ports,
                &task,
                crate::task_lifecycle::work_service_launch::TierRefresh::Revival(now_ms()),
            )
            .await
            .unwrap();
        let calls = requests();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["params"]["pin"], GO_PLAN_ROUTE);
        assert_eq!(
            calls[0]["params"].get("pin_origin"),
            user_pin.then_some(&json!("user"))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn service_tier_capacity_wait_reprobes_for_revival_and_follow_up() {
    use crate::routing_cooldown::concurrency_full_tests as sample;
    use crate::task_lifecycle::work_service_launch::TierRefresh;
    use std::time::Duration;

    for durable in [true, false] {
        let now = now_ms();
        let reset = now + 60_000;
        let (router, link) =
            sample::recorder_refusing(Some(sample::select_refusal_resetting_at(reset)));
        let rt = runtime_with_cooldown_recorder(router);
        let task = rt.store.record_task(&RecordTaskInput {
            background_task_id: "bg_capacity_tier".into(),
            agent: Some("mason".into()),
            substrate: Some("broca".into()),
            task_state: Some(if durable { "running" } else { "completed" }.into()),
            status_snapshot: if durable { "running" } else { "completed" }.into(),
            initial_prompt_json: Some(json!({"workload":"mason"}).to_string()),
            routing_json: Some(json!({"targetAgent":"mason","consumer":prefrontal_core::module_name!(".mason"),
                "requirements":{"iq":90,"eq":0},"modelPin":GO_PLAN_ROUTE,"routeKey":GO_PLAN_ROUTE,
                "service_tier":"fast","service_tier_override":"standard"}).to_string()),
            ..Default::default()
        }, now).unwrap();
        let calls = || {
            link.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call["method"] == "route.select")
                .map(|call| call["params"].clone())
                .collect::<Vec<_>>()
        };
        if durable {
            assert!(rt
                .work
                .refresh_mason_service_tier(
                    rt.work_context().ports,
                    &task,
                    TierRefresh::Revival(now)
                )
                .await
                .unwrap()
                .is_none());
            let task = rt
                .store
                .get_task(&task.background_task_id)
                .unwrap()
                .unwrap();
            assert!(rt
                .work
                .refresh_mason_service_tier(
                    rt.work_context().ports,
                    &task,
                    TierRefresh::Revival(reset - 1)
                )
                .await
                .unwrap()
                .is_none());
            assert_eq!(calls().len(), 1);
            assert!(rt
                .work
                .refresh_mason_service_tier(
                    rt.work_context().ports,
                    &task,
                    TierRefresh::Revival(reset)
                )
                .await
                .unwrap()
                .is_none());
        } else {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(100);
            let rt = rt.clone();
            let handle = tokio::spawn(async move {
                rt.work
                    .refresh_mason_service_tier(
                        rt.work_context().ports,
                        &task,
                        TierRefresh::FollowUp(deadline),
                    )
                    .await
            });
            while calls().is_empty() && !handle.is_finished() {
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_secs(30)).await;
            assert_eq!(calls().len(), 1);
            assert!(!handle.is_finished());
            tokio::time::advance(Duration::from_secs(31)).await;
            for _ in 0..100 {
                if calls().len() >= 2 || handle.is_finished() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            handle.abort();
            let _ = handle.await;
        }
        let calls = calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["pin"], GO_PLAN_ROUTE);
        assert_eq!(calls[0], calls[1]);
    }
}

#[tokio::test]
async fn broca_retry_user_pin_waits_for_capacity_and_reprobes_its_saved_model_pin() {
    let (rt, recorder, sends) = provider_retry_fixture("Transient", false);
    let now = now_ms();
    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    let mut routing: Value = serde_json::from_str(task.routing_json.as_deref().unwrap()).unwrap();
    routing["consumer"] = json!(prefrontal_core::module_name!(".mason"));
    routing["requirements"] = json!({"iq":90,"eq":0});
    routing["modelPin"] = json!("openai/gpt-6.1-sol:xhigh");
    rt.store
        .set_live_task_model_and_routing(
            &task.background_task_id,
            task.model_json.as_deref().unwrap(),
            &routing.to_string(),
            task.row_version,
            now,
        )
        .unwrap();
    observe_provider_retry_fixture(&rt, now).await;
    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    let wait = broca_provider_retry_wait(&task).unwrap();
    assert!(wait.replay_turn);
    let reset = wait.routing_deadline + 60_000;
    let pin = "openai/gpt-6.1-sol:xhigh";
    recorder
        .timed_pin_rejections
        .lock()
        .unwrap()
        .insert(pin.into(), ("concurrency_full".into(), reset));
    rt.work
        .drain_session_error_auto_resumes(rt.work_context().ports, wait.retry_at)
        .await;
    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    assert_eq!(broca_provider_retry_wait(&task).unwrap().retry_at, reset);
    recorder.timed_pin_rejections.lock().unwrap().clear();
    rt.work
        .drain_session_error_auto_resumes(rt.work_context().ports, reset - 1)
        .await;
    assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 1);
    assert!(sends.lock().unwrap().is_empty());
    rt.work
        .drain_session_error_auto_resumes(rt.work_context().ports, reset)
        .await;
    let pins = recorder.pin_select_calls.lock().unwrap();
    assert_eq!(pins.len(), 2);
    assert_eq!(pins[0].pin, pins[1].pin);
    let request = crate::routing_cooldown::v1_select_request(&pins[1], true).unwrap();
    let body = serde_json::to_value(request).unwrap();
    assert_eq!(body["pin"], "openai/gpt-6.1-sol:xhigh");
    assert_eq!(body["pin_origin"], "user");
    assert_eq!(sends.lock().unwrap().len(), 1);
}
