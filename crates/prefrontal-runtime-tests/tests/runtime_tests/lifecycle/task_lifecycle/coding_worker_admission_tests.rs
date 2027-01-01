#[tokio::test]
async fn coding_worker_admission_reaches_manager_launch_and_retry_entries() {
    use prefrontal_core::work_graph::types::{CreateWorkItemInput, WorkItemType};

    let router = Arc::new(MasonPinRouter {
        calls: Mutex::new(Vec::new()),
    });
    let rt = runtime_with_cooldown_recorder(router.clone());
    let project = crate::task_lifecycle::launch_admission::tests::Fixture::new();
    rt.core_ctx
        .projects_consumer
        .store(project.authority.clone());
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::plan_consumer_for_test(true),
    ));
    rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}}))
        .unwrap();
    let _held = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);

    let agent_id = "agent_launch_workspace_head";
    rt.store
        .register_inbox_test_head(agent_id, "opencode", "parent")
        .unwrap();
    let mut launch = mason_pin_launch_params(&project.home);
    let admitted = rt.launch(launch.clone()).await.unwrap();
    assert_eq!(admitted["state"], "queued", "{admitted}");
    let queued = admitted["backgroundTaskId"].as_str().unwrap();
    assert!(rt.store.get_task(queued).unwrap().is_some());
    assert_eq!(router.calls.lock().unwrap().len(), 1);

    rt.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE agent SET role='workspace_head', project_id=NULL, workspace_id='test-workspace' WHERE agent_id=?1",
        [agent_id],
    )).unwrap();
    launch["backgroundTaskId"] = json!("bg_workspace_head_refused_mason");
    launch["parentAgent"] = json!("not-the-workspace-head");
    for (worker, workload) in [
        ("mason", "mason"),
        ("\u{200b}Mason", "other"),
        ("other", "mason"),
    ] {
        launch["agent"] = json!(worker);
        launch["workload"] = json!(workload);
        let error = rt.launch(launch.clone())
            .await
            .unwrap_err();
        assert_eq!(error.code, "workspace_head_no_coding_workers", "{error:?}");
    }
    launch["agent"] = json!("mason");
    let item = rt
        .store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Task,
            "Queued Mason",
        ))
        .unwrap();
    rt.store.link_execution(&item.id, queued).unwrap();
    let error = rt.retry_queued_launch_op(json!({
        "parentSessionId":"parent", "callerDirectory":project.home, "workItemId":item.id,
    }))
        .await
        .unwrap_err();
    assert_eq!(error.code, "workspace_head_no_coding_workers", "{error:?}");

    let mut retries = crate::task_lifecycle::retry_queue::Queue::default();
    retries.intents.insert(
        queued.into(),
        crate::task_lifecycle::retry_queue::Intent {
            previous: queued.into(),
            started_at: now_ms(),
            params: launch,
            reviewed_at: None,
            host_crash_at: None,
        },
    );
    rt.work
        .resume_retry_launches_locked(rt.owned_work_ports(), &mut retries)
        .unwrap();
    let mut receipt = retries.active.remove(queued).unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(3), receipt.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap()
        .clone()
        .unwrap();
    let error = reply.unwrap_err();
    assert_eq!(error.code, "workspace_head_no_coding_workers", "{error:?}");
    assert!(rt.store.get_task("bg_workspace_head_refused_mason").unwrap().is_none());
    assert_eq!(rt.store.executions(&item.id).unwrap(), [queued]);
    assert_eq!(router.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn worker_role_acceptance_mason_dispatches_for_both_callers_and_harnesses() {
    use std::path::Path;

    use crate::llm_runner_consumer::{prepare_task_worker_send, SendDelivery, SEND_PLAN_KEY};
    use crate::routing_cooldown::{PoolCallError, RouteCooldownUpdate, RouteSelectResult};
    use crate::worker_role_acceptance::{
        assert_material, assert_tools,
        catalog::{check_install, Wire, MASON},
        parity_template, provider, Mode,
    };

    struct Router { base: MasonPinRouter, module: &'static str, harness: &'static str }
    impl RouteCooldownRecorder for Router {
        fn record_cooldown<'a>(&'a self, update: RouteCooldownUpdate) -> crate::peer_presence::BoxFuture<'a, Result<(), String>> {
            self.base.record_cooldown(update)
        }

        fn select_route(&self, input: RouteSelectInput) -> crate::peer_presence::BoxFuture<'_, Result<RouteSelectResult, String>> {
            self.base.select_route(input)
        }

        fn select_pinned_route<'a>(&'a self, input: RouteSelectInput, pin: &'a str) -> crate::peer_presence::BoxFuture<'a, Result<RouteSelectResult, PoolCallError>> {
            Box::pin(async move {
                let mut selected = self.base.select_pinned_route(input, pin).await?;
                selected.selected.prompt_params["runner"]["module"] = json!(self.module);
                selected.selected.prompt_params["runner"]["harness"] = json!(self.harness);
                Ok(selected)
            })
        }
    }

    for (module, harness) in [("broca", "broca"), ("thalamus-harness", "opencode2")] {
        for alfonso in [false, true] {
            let rt = runtime_with_cooldown_recorder(Arc::new(Router { base: MasonPinRouter { calls: Mutex::new(Vec::new()) }, module, harness }));
            let project = crate::task_lifecycle::launch_admission::tests::Fixture::new();
            rt.core_ctx.projects_consumer.store(project.authority.clone());
            rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}})).unwrap();
            rt.work.set_llm_runner_consumer_for_test(Arc::new(
                crate::runtime_tests::runner::llm_runner_consumer::plan_consumer_for_test(true),
            ));
            let _held = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);
            let mut launch = mason_pin_launch_params(&project.home);
            if alfonso {
                rt.store.register_inbox_test_head("agent_acceptance_mason", "opencode", "parent").unwrap();
            } else {
                launch["parentSessionId"] = json!("module-parent");
            }
            let scratch = prefrontal_test_support::ScratchDir::new("worker-role-mason");
            let mut wire = Wire::default();
            let pin = wire.worker("@example/mason-parity", MASON, &parity_template(MASON));
            wire.set_install("mason-parity", std::slice::from_ref(&pin));
            let consumer = Arc::new(wire).attach(&rt, &scratch);
            assert_eq!(check_install(&consumer, &[pin]).await.unwrap()["ok"], true);
            let follower = tokio::spawn(async move { consumer.follow_install_roles(&Default::default()).await });
            let reply = rt.launch(launch).await.unwrap_or_else(|error| panic!("{harness} (Alfonso={alfonso}): {error:?}"));
            assert_eq!(reply["state"], "queued", "{harness} (Alfonso={alfonso}): {reply}");
            let task = rt.store.get_task(reply["backgroundTaskId"].as_str().unwrap()).unwrap().unwrap();
            assert_eq!(task.worker_role.as_ref().unwrap().id, "@example/mason-parity@1.0.0");
            assert_eq!(task.worker_placement().harness, harness);

            for (submit, mode) in [(false, Mode::Text), (true, Mode::SubmitResult)] {
                let spec = rt.work.compose_catalog_mason_for_test(&task, &provider::preflighter(), &[provider::module()], Path::new(&project.home), submit).await.unwrap();
                let plan_names = crate::fetch_plan::plan::build_plan(&spec).unwrap().tool_names;
                *rt.work.broca_worker_test.lock().unwrap() = Some(BrocaWorkerTest {
                    compositions: vec![Ok(spec)].into(), sends: Default::default(), allow_paths: Vec::new(),
                });
                let mut payload = json!({"prompt":"Implement the change", "substrate_session_send_frame":true});
                rt.work.prepare_broca_mason_plan(&task, &mut payload, false).await.unwrap_or_else(|outcome| panic!("{}", plan_failure(outcome)));
                let plan = &payload[SEND_PLAN_KEY]["plan"];
                let items = plan["system_text_items"].as_array().unwrap();
                assert_eq!(items.len(), 1);
                let entry = &items[0]["params"];
                assert_eq!(entry["role"], "mason");
                let facts = serde_json::from_value(entry["catalog_mason"].clone()).unwrap();
                let material = rt.work.task_catalog_mason_text(&task, "mason", Some(&facts), &plan_names).unwrap().unwrap();
                assert_material(material.fixed_prefix(), "mason", harness, mode);
                let external = plan["tool_items"].as_array().unwrap().iter().find(|item| item["provider"] == provider::MODULE).unwrap();
                let fetched = provider::catalog(external);
                let mut names = plan_names.iter().map(String::as_str).collect::<Vec<_>>();
                let mut provider_grants = fetched["tools"].as_array().unwrap().iter().map(|tool| tool["name"].as_str().unwrap()).collect::<Vec<_>>();
                provider_grants.sort_unstable();
                assert_eq!(provider_grants, ["acceptance_edit", "acceptance_extra", "acceptance_read", "status"]);
                let mut state = LlmRunnerRunState { mason_submit_tool: Some(submit), ..Default::default() };
                let request = prepare_task_worker_send(&task, "mason-session", "initial", payload, SendDelivery::Queue, &mut state).unwrap();
                let output = &request["structured_output"];
                assert_eq!(output["mode"] == "submit_tool", submit);
                if submit {
                    assert_eq!(output["name"], "mason_result");
                    names.push("submit_result");
                }
                assert_tools(names, "mason", mode);
            }
            follower.abort();
            assert!(follower.await.unwrap_err().is_cancelled());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn mason_launch_refuses_unread_roles_before_recording_or_routing() {
    use crate::catalog_blob::{BlobCache, CatalogWire};
    use crate::catalog_consumer::CatalogConsumer;
    use crate::catalog_generation::CatalogRefusal;
    use prefrontal_base::catalog_install::INSTALL_GENERATION_OP;
    use prefrontal_core_store::agent_configuration::{ApplyAgentConfiguration, ConfigurationActor};

    struct EmptyInstall;

    #[async_trait::async_trait]
    impl CatalogWire for EmptyInstall {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, CatalogRefusal> {
            match method {
                INSTALL_GENERATION_OP => tokio::time::sleep(Duration::from_secs(3)).await,
                _ => panic!("unexpected catalog method {method}"),
            }
            Ok(serde_json::to_vec(&json!({"result":{"generation":1,"locked":[{"name":"@example/unread-persona","incarnation":"fixture-install"}],"active":null,"ready":[]}})).unwrap())
        }
    }

    let router = Arc::new(MasonPinRouter { calls: Mutex::new(Vec::new()) });
    let rt = runtime_with_cooldown_recorder(router.clone());
    let project = crate::task_lifecycle::launch_admission::tests::Fixture::new();
    rt.core_ctx.projects_consumer.store(project.authority.clone());
    rt.work.set_llm_runner_consumer_for_test(Arc::new(crate::runtime_tests::runner::llm_runner_consumer::plan_consumer_for_test(true)));
    rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}})).unwrap();
    let _held = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);
    let blobs = prefrontal_test_support::ScratchDir::new("mason-role-gate");
    let consumer = rt.persona.attach_catalog_consumer(Arc::new(CatalogConsumer::new(Arc::new(EmptyInstall), BlobCache::new(blobs.path().to_path_buf()))));
    let params = mason_pin_launch_params(&project.home);

    let before = tokio::time::Instant::now();
    let refused = rt.launch(params.clone()).await.unwrap();
    assert_eq!(refused["code"], "catalog_roles_unavailable", "{refused}");
    assert_eq!(refused["retryable"], true);
    assert_eq!(refused["retry_after_ms"], 5000);
    assert!(before.elapsed() >= Duration::from_secs(10));
    assert!(router.calls.lock().unwrap().is_empty());
    assert!(rt.store.get_task("bg_mason_pin").unwrap().is_none());

    let follow = tokio::spawn(async move {
        consumer.follow_install_roles(&Default::default()).await;
    });
    let ready = rt.launch(params.clone()).await.unwrap();
    assert_eq!(ready["state"], "queued", "{ready}");
    let task = rt.store.get_task("bg_mason_pin").unwrap().unwrap();
    assert_eq!(json!(task.worker_role), json!({"id":"builtin:mason","digest":null,"source":"builtin","agent_id":null}));

    rt.store.register_inbox_test_head("agent_role_unread", "opencode", "parent").unwrap();
    rt.store.apply_agent_configuration(ApplyAgentConfiguration {
        agent_id: "agent_role_unread",
        persona_id: "@example/unread-persona",
        persona_incarnation: Some("fixture-install"),
        expected_revision: 0,
        updated_at_ms: crate::clock::now_ms(),
        updated_by: ConfigurationActor::Person,
        request_key: "fixture-select-unread-persona",
        changes: &[],
    }).unwrap();
    let mut params = params;
    params["backgroundTaskId"] = json!("bg_unread_persona");
    let before = tokio::time::Instant::now();
    let refused = rt.launch(params).await.unwrap();
    assert_eq!(refused["code"], "catalog_roles_unavailable", "{refused}");
    assert_eq!(refused["retry_after_ms"], 5000);
    assert!(before.elapsed() >= Duration::from_secs(10));
    assert_eq!(router.calls.lock().unwrap().len(), 1);
    assert!(rt.store.get_task("bg_unread_persona").unwrap().is_none());
    follow.abort();
    assert!(follow.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn coding_worker_admission_refuses_quota_replacement() {

    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder.select_result.lock().unwrap() = Some(Ok(quota_move_broca_route("mock/model")));
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let project = crate::task_lifecycle::launch_admission::tests::Fixture::new();
    rt.core_ctx
        .projects_consumer
        .store(project.authority.clone());
    rt.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}}))
        .unwrap();
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::plan_consumer_for_test(true),
    ));
    let _held = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);
    let (item, _, _) = seed_standalone_retry(&rt, &project.home, "running", "");
    let previous = "bg_failed_retry";
    seed_quota_move_evidence(
        &rt,
        previous,
        &project.home,
        "account_pool_exhausted",
        false,
    );
    let task = rt.store.get_task(previous).unwrap().unwrap();
    let parent = task.parent_session_id.as_deref().unwrap();
    let workspace_head = format!("head-{parent}");
    rt.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE agent SET role='workspace_head', project_id=NULL, workspace_id='test-workspace' WHERE agent_id=?1",
        [&workspace_head],
    )).unwrap();
    rt.work
        .reconcile_mason_account_pause(rt.work_context().ports, &task, now_ms())
        .await;
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    let effect = "quota-model-move-bg_failed_retry";
    let intent = rt.store.get_intent(effect).unwrap().unwrap();

    rt.work
        .drive_quota_model_move(rt.owned_work_ports(), &intent, now_ms())
        .await;

    let after = rt.store.get_intent(effect).unwrap().unwrap();
    let payload: Value = serde_json::from_str(&after.payload_json).unwrap();
    assert_eq!(payload["selected"], true, "{payload}");
    assert_eq!(
        rt.store
            .get_task(previous)
            .unwrap()
            .unwrap()
            .terminal_reason
            .as_deref(),
        Some("quota_model_move")
    );
    assert_eq!(rt.store.executions(&item).unwrap(), [previous]);
    assert!(rt
        .store
        .operator_launch_receipt(parent, effect)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn worker_spend_move_uses_restricted_preflight_and_successor_scope_after_restart() {
    check_restarted_worker_spend_move(false).await;
}

#[tokio::test]
async fn worker_spend_move_waits_on_first_model_if_successor_selection_refuses() {
    check_restarted_worker_spend_move(true).await;
}

async fn check_restarted_worker_spend_move(refuse_successor: bool) {
    use cortexkit_role_routing::cost::Cost;
    use crate::llm_runner_consumer::spend_limit::{SpendRestriction, WorkerSpendRefusal};
    use crate::routing_cooldown::{PinOnlySelection, RouteCooldownUpdate, RouteSelectResult};

    struct SpendRouter {
        recorder: FakeRouteCooldownRecorder,
        refuse_successor: bool,
    }
    impl RouteCooldownRecorder for SpendRouter {
        fn record_cooldown<'a>(&'a self, update: RouteCooldownUpdate) -> crate::peer_presence::BoxFuture<'a, Result<(), String>> {
            self.recorder.record_cooldown(update)
        }

        fn select_route(&self, input: RouteSelectInput) -> crate::peer_presence::BoxFuture<'_, Result<RouteSelectResult, String>> {
            Box::pin(async move {
                let refuse = self.refuse_successor && input.task_id.as_deref() != Some("bg_failed_retry");
                let selected = self.recorder.select_route(input).await;
                if refuse { Err("cost_restriction_unconfirmed".into()) } else { selected }
            })
        }

        fn select_route_pin_only(&self, input: RouteSelectInput) -> crate::peer_presence::BoxFuture<'_, Result<PinOnlySelection, String>> {
            self.recorder.select_route_pin_only(input)
        }
    }

    let recorder = Arc::new(SpendRouter { recorder: FakeRouteCooldownRecorder::default(), refuse_successor });
    *recorder.recorder.select_result.lock().unwrap() = Some(Ok(quota_move_broca_route("mock/free")));
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let fixture = crate::task_lifecycle::launch_admission::tests::Fixture::new();
    rt.core_ctx.projects_consumer.store(fixture.authority.clone());
    let (item, checkout, _) = seed_standalone_retry(&rt, &fixture.home, "running", "");
    let previous = "bg_failed_retry";
    let routing = seed_quota_move_evidence_on(&rt, previous, &fixture.home, "unrelated_refusal", false, "mock/model");
    register_parent_heads(&rt);
    let task = rt.store.get_task(previous).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    state.worker_spend_refusal = Some(WorkerSpendRefusal {
        effect_id: "refused-send".into(),
        send_id: state.last_send.as_ref().unwrap().send_id.clone(),
        run_id: None,
        restriction: Some(SpendRestriction {
            limit_id: Some("project-limit".into()),
            scope: serde_json::from_value(json!("project")).unwrap(),
            resets_at_ms: None,
            next_try_at_ms: None,
            switch_attempts: 0,
        }),
    });
    rt.store.set_task_substrate_run_json(previous, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
    let task = rt.store.get_task(previous).unwrap().unwrap();
    assert!(rt.work.queue_spend_refused_send(&task, now_ms()));
    assert_eq!(rt.store.executions(&item).unwrap(), [previous]);

    let restarted = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        rt.store.clone(), rt.core_ctx.project_root.join("spend-move-restart.json"),
        rt.core_ctx.sqlite_path.clone(), rt.core_ctx.project_root.clone(), recorder.clone(),
    ));
    restarted.core_ctx.projects_consumer.store(fixture.authority.clone());
    *restarted.core_ctx.worktrees.lock().unwrap() = rt.core_ctx.worktrees.lock().unwrap().clone();
    restarted.set_substrate_config_op(json!({"substrates":{"workloads":{"mason":"broca"}}})).unwrap();
    restarted.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::plan_consumer_for_test(true),
    ));
    let _held = crate::manager_runtime::tests::hold_fixture_project_pools(&restarted);
    *restarted.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result { result_json: "{}".into() });
    let effect = "spend-model-move-bg_failed_retry-refused-send";
    for _ in 0..2 {
        let intent = restarted.store.get_intent(effect).unwrap().unwrap();
        restarted.work.drive_quota_model_move(restarted.owned_work_ports(), &intent, now_ms()).await;
    }
    let executions = restarted.store.executions(&item).unwrap();
    assert_eq!(executions.len(), 2);
    let successor = restarted.store.get_task(&executions[1]).unwrap().unwrap();
    let selected: Value = serde_json::from_str(successor.routing_json.as_deref().unwrap()).unwrap();
    assert_eq!(selected["routeKey"], if refuse_successor { "mock/model" } else { "mock/free" });
    assert_eq!(selected["spendRestriction"]["limit_id"], "project-limit");
    assert_eq!(selected["spendRestriction"]["switch_attempts"], 1);
    assert!(!matches!(successor.task_state.as_deref(), Some("error" | "interrupt")));
    assert_eq!(parse_worktree(&successor).unwrap().base_sha, checkout.base_sha);
    let calls = recorder.recorder.select_calls.lock().unwrap();
    assert_eq!(calls.len(), 2, "no extra selection on replay");
    for input in calls.iter() {
        assert_eq!(input.cost, Some(Cost::NothingExtra));
        assert_eq!(input.requirements, routing["requirements"]);
    }
    assert_eq!(calls[0].task_id.as_deref(), Some(previous));
    assert_eq!(calls[1].task_id.as_deref(), Some(executions[1].as_str()));
    let pins = recorder.recorder.pin_select_calls.lock().unwrap();
    assert_eq!(pins.len(), usize::from(refuse_successor));
    if refuse_successor {
        assert_eq!(selected["spendWaitingLaunch"], true);
        assert_eq!(pins[0].pin.as_ref().unwrap()["model"], "mock/model");
        assert_eq!(pins[0].cost, None, "only the original model may wait at the limit");
    }
}

#[tokio::test]
async fn worker_spend_move_missing_sign_in_evidence_queues_same_model_once_without_restriction() {
    use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};

    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let id = "bg_spend_no_keys_evidence";
    let session = "ses-spend-no-keys-evidence";
    let item = seed_routed_broca_launch(&rt, id, session, 0);
    let root = rt.core_ctx.project_root.to_str().unwrap();
    seed_quota_move_evidence(&rt, id, root, "unrelated_refusal", false);

    let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
    let run = "run-sid-paused";
    let accept = state.run_sends.get_mut(run).unwrap();
    let mut frozen = accept.request.as_ref().clone();
    frozen["on_spend_limit"] = json!("refuse");
    accept.request = frozen.into();
    rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();

    let task = rt.store.get_task(id).unwrap().unwrap();
    let snapshot = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Error),
        run_id: Some(run.into()),
        error: Some(json!({"provider_code":"spend_limit_reached", "detail":{
            "limit":{"scope":"sign_in","id":"per-sign-in","period":"day",
                "limit_nanos":100,"spent_nanos":100}
        }})),
        ..Default::default()
    };
    assert!(rt.work.handle_broca_terminal_status_inner(rt.work_context().ports, &task, session, BROCA_SUBSTRATE_OWNER, &snapshot, now_ms()).await);
    let effect = format!("spend-model-move-{id}-{run}");
    for _ in 0..2 {
        let intent = rt.store.get_intent(&effect).unwrap().unwrap();
        rt.work.drive_quota_model_move(rt.owned_work_ports(), &intent, now_ms()).await;
    }
    assert_eq!(rt.store.executions(&item).unwrap(), [id]);
    assert!(recorder.select_calls.lock().unwrap().is_empty());
    let pins = recorder.pin_select_calls.lock().unwrap();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].cost, None);
    assert_eq!(pins[0].pin.as_ref().unwrap()["model"], "xai/grok-4.7");
    let continuation = rt.store.get_intent(&format!("{effect}-continue")).unwrap().unwrap();
    assert_eq!(continuation.target_session.as_deref(), task.session_id.as_deref());
    let prompt: Value = serde_json::from_str(&continuation.payload_json).unwrap();
    assert_eq!(prompt["worker_spend_continuation"], true);
    let fresh = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(fresh.task_state.as_deref(), Some("running"));
    let routing: Value = serde_json::from_str(fresh.routing_json.as_deref().unwrap()).unwrap();
    assert!(routing.get("spendRestriction").is_none());
}

#[tokio::test]
async fn worker_spend_move_ends_when_the_original_model_is_no_longer_offered() {
    check_worker_spend_move_refused_pin(false).await;
}

#[tokio::test]
async fn worker_spend_move_keeps_a_timed_pin_wait() {
    check_worker_spend_move_refused_pin(true).await;
}

async fn check_worker_spend_move_refused_pin(timed: bool) {
    use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};

    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let id = "bg_spend_original_removed";
    let session = "ses-spend-original-removed";
    let item = seed_routed_broca_launch(&rt, id, session, 0);
    seed_quota_move_evidence(&rt, id, rt.core_ctx.project_root.to_str().unwrap(), "unrelated_refusal", false);
    register_parent_heads(&rt);

    let run = "run-sid-paused";
    let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
    let send = state.run_sends.get_mut(run).unwrap();
    let mut request = send.request.as_ref().clone();
    request["on_spend_limit"] = json!("refuse");
    send.request = request.into();
    let now = now_ms();
    let pin_reset = now + 30_000;
    let spend_reset = now + 60_000;
    rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now).unwrap();

    let refusal = json!({"code":"no_route","message":"no route at this cost"});
    *recorder.select_result.lock().unwrap() = Some(Err(format!("no_route routing_v1_refusal={refusal}")));
    if timed {
        recorder.timed_pin_rejections.lock().unwrap().insert("xai/grok-4.7".into(), ("cooldown_active".into(), pin_reset));
    } else {
        recorder.rejected_pins.lock().unwrap().insert("xai/grok-4.7".into(), "unknown_model".into());
    }
    let task = rt.store.get_task(id).unwrap().unwrap();
    let snapshot = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Error),
        run_id: Some(run.into()),
        error: Some(json!({"provider_code":"spend_limit_reached", "detail":{
            "limit":{"scope":"project","id":"per-project","period":"day",
                "limit_nanos":100,"spent_nanos":100,"resets_at_ms":spend_reset}
        }})),
        ..Default::default()
    };
    assert!(rt.work.handle_broca_terminal_status_inner(rt.work_context().ports, &task, session, BROCA_SUBSTRATE_OWNER, &snapshot, now).await);
    let effect = format!("spend-model-move-{id}-{run}");
    let intent = rt.store.get_intent(&effect).unwrap().unwrap();
    rt.work.drive_quota_model_move(rt.owned_work_ports(), &intent, now).await;
    let current = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(rt.work.quota_model_move_pending(id), timed, "task state: {:?}; terminal reason: {:?}", current.task_state, current.terminal_reason);
    if timed {
        assert_eq!(current.task_state.as_deref(), Some("running"));
        assert_eq!(rt.store.get_intent(&effect).unwrap().unwrap().next_reconcile_at, Some(pin_reset));
    } else {
        assert_eq!(current.task_state.as_deref(), Some("error"));
        assert_eq!(rt.store.get_intent(&effect).unwrap().unwrap().status, EffectStatus::Terminal);
        let error = current.last_error.unwrap();
        assert!(error.contains("unknown_model"), "{error}");
        assert!(error.contains("xai/grok-4.7"), "{error}");
        assert!(error.contains(&prefrontal_core::utc_time::iso8601(spend_reset)), "{error}");
        rt.work.drive_quota_model_move(rt.owned_work_ports(), &intent, now + 30_000).await;
    }
    assert_eq!(rt.store.executions(&item).unwrap(), [id]);
    assert!(rt.store.get_intent(&format!("{effect}-continue")).unwrap().is_none());

    let selections = recorder.select_calls.lock().unwrap();
    assert_eq!(selections.len(), 1);
    assert_eq!(selections[0].cost, Some(cortexkit_role_routing::cost::Cost::NothingExtra));
    let pins = recorder.pin_select_calls.lock().unwrap();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].pin.as_ref().unwrap()["model"], "xai/grok-4.7");
}

#[tokio::test]
async fn worker_spend_move_timed_retry_checks_card_and_exact_run_before_cancel() {
    use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};
    use prefrontal_base::test_support::runner::ScriptedBroca;

    for (withdrawal, paused) in [(false, true), (true, false), (true, true)] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let id = "bg_spend_timed";
        let session = "ses-spend-timed";
        let item = seed_routed_broca_launch(&rt, id, session, 0);
        seed_quota_move_evidence(&rt, id, rt.core_ctx.project_root.to_str().unwrap(), "unrelated_refusal", false);

        let previous = "run-sid-paused";
        let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
        let send = state.run_sends.get_mut(previous).unwrap();
        let mut request = send.request.as_ref().clone();
        request["on_spend_limit"] = json!("refuse");
        send.request = request.into();
        rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();

        let now = now_ms();
        let retry = now + 30_000;
        let refusal = json!({"code":"no_route","message":"the free account is in use",
            "detail":{"reason":"accounts_blocked","reset_at_ms":retry}});
        *recorder.select_result.lock().unwrap() = Some(Err(format!("no_route routing_v1_refusal={refusal}")));
        let task = rt.store.get_task(id).unwrap().unwrap();
        let snapshot = LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Error),
            run_id: Some(previous.into()),
            error: Some(json!({"provider_code":"spend_limit_reached", "detail":{
                "limit":{"scope":"project","id":"per-project","period":"day",
                    "limit_nanos":100,"spent_nanos":100}
            }})),
            ..Default::default()
        };
        assert!(rt.work.handle_broca_terminal_status_inner(rt.work_context().ports, &task, session, BROCA_SUBSTRATE_OWNER, &snapshot, now).await);
        let effect = format!("spend-model-move-{id}-{previous}");
        let intent = rt.store.get_intent(&effect).unwrap().unwrap();
        rt.work.drive_quota_model_move(rt.owned_work_ports(), &intent, now).await;
        let intent = rt.store.get_intent(&effect).unwrap().unwrap();
        assert_eq!(intent.next_reconcile_at, Some(retry), "{}", intent.payload_json);
        let continuation = format!("{effect}-continue");
        assert!(rt.store.get_intent(&continuation).unwrap().is_some());

        // The continuation was admitted on the original chat while the coordinator waited.
        let mut admitted = state.run_sends[previous].clone();
        admitted.send_id = continuation;
        state.run_sends.insert("waiting-for-limit".into(), admitted);
        state.latest_run_id = Some("waiting-for-limit".into());
        rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
        *recorder.select_result.lock().unwrap() = Some(Ok(quota_move_broca_route("mock/free")));
        let calls = recorder.select_calls.clone();
        let runner = ScriptedBroca::new(Arc::new(move |_, request| {
            assert_eq!(calls.lock().unwrap().len(), 2, "select before touching the waiting run");
            Box::pin(async move {
                assert_eq!(request["params"]["run_id"], "waiting-for-limit");
                Ok(match request["method"].as_str().unwrap() {
                    "run.status" if paused => json!({"state":"paused","reason":"spend_limit"}),
                    "run.status" => json!({"state":"active"}),
                    "run.cancel" => json!("ack"),
                    "run.result" => json!({"run_id":"waiting-for-limit","state":"completed"}),
                    method => panic!("unexpected method {method}"),
                })
            })
        }));
        *runner.description.lock().unwrap() = if withdrawal {
            json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["run_cancel","card_withdrawal"]})
        } else {
            json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["run_cancel"]})
        };
        rt.work.set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
        rt.work.drive_quota_model_move(rt.owned_work_ports(), &intent, now).await;
        assert_eq!(recorder.select_calls.lock().unwrap().len(), 1);
        rt.work.drive_quota_model_move(rt.owned_work_ports(), &intent, retry).await;
        assert_eq!(recorder.select_calls.lock().unwrap().len(), 2);
        let observed = runner.calls.lock().unwrap();
        let methods: Vec<_> = observed.iter().filter_map(|(_, _, request)| request["method"].as_str())
            .filter(|method| *method != "role.describe").collect();
        let expected: &[&str] = if !withdrawal { &[] }
            else if !paused { &["run.status"] }
            else { &["run.status", "run.cancel", "run.result"] };
        assert_eq!(methods, expected);
        assert_eq!(rt.store.executions(&item).unwrap(), [id]);
        assert_eq!(rt.store.get_task(id).unwrap().unwrap().task_state.as_deref(), Some("running"));
    }
}
