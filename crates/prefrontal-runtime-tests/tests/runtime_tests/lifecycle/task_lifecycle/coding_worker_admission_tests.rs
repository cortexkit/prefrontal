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
    let admitted = rt.dispatch("manager.launch", launch.clone()).await.unwrap();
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
        let error = rt
            .dispatch("manager.launch", launch.clone())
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
    let error = rt
        .dispatch(
            "manager.retry_queued_launch",
            json!({
                "parentSessionId":"parent", "callerDirectory":project.home, "workItemId":item.id,
            }),
        )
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
            let reply = rt.dispatch("manager.launch", launch).await.unwrap_or_else(|error| panic!("{harness} (Alfonso={alfonso}): {error:?}"));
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
    let refused = rt.dispatch("manager.launch", params.clone()).await.unwrap();
    assert_eq!(refused["code"], "catalog_roles_unavailable", "{refused}");
    assert_eq!(refused["retryable"], true);
    assert_eq!(refused["retry_after_ms"], 5000);
    assert!(before.elapsed() >= Duration::from_secs(10));
    assert!(router.calls.lock().unwrap().is_empty());
    assert!(rt.store.get_task("bg_mason_pin").unwrap().is_none());

    let follow = tokio::spawn(async move {
        consumer.follow_install_roles(&Default::default()).await;
    });
    let ready = rt.dispatch("manager.launch", params.clone()).await.unwrap();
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
    let refused = rt.dispatch("manager.launch", params).await.unwrap();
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
