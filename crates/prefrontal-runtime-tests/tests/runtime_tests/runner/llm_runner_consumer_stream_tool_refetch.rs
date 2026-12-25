use super::llm_runner_consumer_stream::{
    FakeSubcDaemon, StreamEndStep, StreamScript, SyncedScopeOwner,
};
use crate::llm_runner_consumer::{
    prepare_recorded_worker_send, LlmRunnerRunState, RecordedSend, SendDelivery, OP_SESSION_SEND,
};
use crate::manager_runtime::ManagerRuntime;
use crate::runner_head_refresh::RefetchClaim;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_test_support::ScratchDir;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

fn tool_change_script(rollback: bool) -> (Value, StreamScript) {
    let mut frame: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-tool-changed-1121/tool_changed.frame.json"
    ))
    .unwrap();
    if rollback {
        let changed = &mut frame["event"];
        let expected = changed["expected"].take();
        changed["expected"] = changed["current"].take();
        changed["current"] = expected;
        frame["cursor"]["wal_seq"] = json!(14);
        frame["cursor"]["digest"] = json!("fe5038e32a9ea293");
    }
    (
        frame["cursor"].clone(),
        StreamScript {
            frames: vec![serde_json::to_vec(&frame).unwrap()],
            frames_per_tick: 1,
            end: if rollback {
                StreamEndStep::StreamEnd
            } else {
                StreamEndStep::DropConnection
            },
        },
    )
}

async fn wait_for(message: &str, mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect(message);
}

#[test]
fn worker_tool_refetch_repeats_after_the_subscription_reopens() {
    const SESSION: &str = "worker-tool-refetch-reopen";
    const TASK: &str = "bg_scope_refusal";
    const PROVIDER: &str = "work-module";
    let scratch = ScratchDir::new("worker-tool-refetch-reopen");
    let store = crate::test_support::runner::store_with_broca_task(&scratch, SESSION);
    let (cursor, first) = tool_change_script(false);
    let (_, rollback) = tool_change_script(true);
    let daemon = FakeSubcDaemon::start(SESSION, vec![first, rollback]);
    let mut describe = FakeSubcDaemon::role_describe_fixture();
    describe["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("tool_versions"));
    daemon.set_describe_result(describe);
    daemon.set_prompt_status(json!({"state":"active", "run_id":"run-next"}), Value::Null);
    daemon.hold_subscribe_until_status(2, || {});

    let plan = json!({"composition":{"providers":[]}, "composition_digest":"worker-plan"});
    let mut state: LlmRunnerRunState = serde_json::from_value(json!({
        "plan": {"send_id":"launch", "identity":"worker-plan", "composition_digest":"worker-plan"},
        "session_send_frame": {"repeated": {"model": {"providerID":"openai","modelID":"gpt-5"}}},
    }))
    .unwrap();
    let launch = RecordedSend {
        send_id: "launch".into(),
        request: json!({"send_id":"launch", "plan":plan}).into(),
        project_root: None,
        scope: None,
    };
    state.last_send = Some(launch.clone());
    state.journal_run_send(scratch.path(), SESSION, launch);
    store
        .set_task_substrate_run_json(TASK, Some(&serde_json::to_string(&state).unwrap()), 1_002)
        .unwrap();
    let placement = store.get_task(TASK).unwrap().unwrap().worker_placement();

    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let runtime = Arc::new(ManagerRuntime::new_for_tests(
            store.clone(),
            daemon.connection_file().to_owned(),
            scratch.join("store.sqlite"),
            scratch.path().to_owned(),
        ));
        runtime.work.candidacy.lock().unwrap().insert(
            SESSION.into(),
            SessionCandidacy::new(1_000, "broca".into(), None),
        );
        let hub = runtime.subscription_hub();
        hub.ensure_task_lifecycle_subscription(SESSION, runtime.clone());
        wait_for("first tool refetch must finish", || {
            daemon.refreshes().len() == 1
                && RefetchClaim::acquire(&placement.module, &placement.harness, SESSION, PROVIDER)
                    .is_some()
        })
        .await;

        // A replay of the same pin after the first claim has ended must not send again.
        let (_, duplicate) = tool_change_script(false);
        let event = crate::llm_runner_consumer::parse_subscription_event(
            SESSION,
            &duplicate.frames[0],
            true,
        )
        .unwrap();
        crate::subscription_hub::SubscriptionConsumer::observe_control(
            runtime.as_ref(),
            SESSION,
            Some(scratch.path()),
            &event,
        );
        wait_for("duplicate tool_changed must release its claim", || {
            RefetchClaim::acquire(&placement.module, &placement.harness, SESSION, PROVIDER)
                .is_some()
        })
        .await;
        assert_eq!(
            daemon.refreshes().len(),
            1,
            "a replay after the first refresh must not send session.refresh again"
        );

        // The follow-up starts a run with the refreshed tools, but inherits the plan.
        let mut state = crate::task_lifecycle::parse_llm_runner_run_state(
            &store.get_task(TASK).unwrap().unwrap(),
        );
        let next = prepare_recorded_worker_send(
            SESSION,
            "next",
            json!({"prompt":"continue"}),
            SendDelivery::Queue,
            &mut state,
        )
        .unwrap();
        assert!(next.get("plan").is_none());
        store
            .set_task_substrate_run_json(TASK, Some(&serde_json::to_string(&state).unwrap()), 1_003)
            .unwrap();
        let runner = hub.runner_consumer(&placement).await.unwrap();
        runner
            .send_call(scratch.path(), SESSION, None, OP_SESSION_SEND, next)
            .await
            .unwrap();
        // A status read releases the fake daemon's second stream, after the follow-up send.
        runner
            .raw_call(scratch.path(), SESSION, "run.status", json!({}))
            .await
            .unwrap();

        wait_for(
            "the reopened worker stream must trigger another refetch",
            || daemon.refreshes().len() == 2,
        )
        .await;
        hub.stop_subscription_and_wait(SESSION).await;
    });
    assert!(daemon
        .subscribe_froms()
        .starts_with(&[json!("live"), cursor]));
    for (index, refresh) in daemon.refreshes().iter().enumerate() {
        assert_eq!(
            refresh,
            &json!({"generation": index + 1, "policy":"immediately", "refetch":[PROVIDER], "plan":plan})
        );
    }
}

#[test]
fn refetch_all_counts_heads_workers_and_skips_then_dedups_by_catalog() {
    use crate::scope_owner::{
        clear_current_scope_owner, set_current_scope_owner, RunScopeOwner, SyncedView,
    };
    use prefrontal_core_store::runner_head::RunnerHeadBinding;
    use prefrontal_core_store::runner_head_typed::ScopePark;

    let scratch = ScratchDir::new("fleet-tool-refetch");
    let store = crate::test_support::runner::store_with_broca_task(&scratch, "fleet-worker");
    let daemon = FakeSubcDaemon::start("fleet-tool-refetch", vec![]);
    let mut describe = FakeSubcDaemon::role_describe_fixture();
    describe["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("tool_versions"));
    daemon.set_describe_result(describe);
    let arguments =
        json!({"preset":"worker-aft", "params":{"scope":"project"}, "digest_only":true});
    daemon.set_refetch_catalog(
        arguments.clone(),
        json!({"catalog_digest":"aft-major-2","generation":"2"}),
    );

    let plan = json!({
        "tool_items":[{"provider":"aft","preset":"worker-aft","params":{"scope":"project"}}],
        "composition":{"providers":[{"provider":"aft","tools":[{"name":"work","capabilities":[]}]}]},
        "composition_digest":"fleet-plan"
    });
    store
        .set_task_substrate_run_json(
            "bg_scope_refusal",
            Some(&json!({"refreshed_plan":plan}).to_string()),
            3,
        )
        .unwrap();
    let create_head = |name: &str, plan: &Value| {
        store.register_inbox_test_head(name, "broca", name).unwrap();
        let binding = RunnerHeadBinding {
            agent_id: name.into(),
            harness: "broca".into(),
            runner_module: "broca".into(),
            native_session: name.into(),
            project_root: scratch.path().to_string_lossy().into(),
            model: json!({"provider":"openai","model":"gpt-5"}),
            plan: plan.clone(),
            plan_identity: format!("plan-{name}"),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(store
            .mark_runner_head_adopted(name, &binding.plan_identity, 2)
            .unwrap());
        store.register_head_session_scope(name, 2).unwrap();
        store.runner_head_binding(name).unwrap().unwrap()
    };
    create_head("fleet-head", &plan);
    let parked = create_head("fleet-parked", &plan);
    create_head("fleet-unrelated", &json!({"composition":{"providers":[]}}));
    let head = store.typed_runner_head_for(&parked).unwrap().unwrap();
    let mut next = head.state.clone();
    let parked_scope = store
        .session_scope_for_agent(&parked.agent_id)
        .unwrap()
        .unwrap();
    next.details.scope_park = Some(ScopePark {
        scope: Some((parked_scope.scope_ref, parked_scope.scope_epoch)),
        latest_started_run: None,
    });
    assert!(store
        .record_typed_runner_head_state(&parked, &head.state, &next, None, 3)
        .unwrap());

    let mut view = SyncedView::default();
    view.scopes.extend(
        store
            .list_live_session_scopes()
            .unwrap()
            .into_iter()
            .map(|row| (row.scope_ref, row.scope_epoch)),
    );
    let owner: Arc<dyn RunScopeOwner> = Arc::new(SyncedScopeOwner::new(view));
    set_current_scope_owner(owner.clone());
    struct ClearScopeOwner(Arc<dyn RunScopeOwner>);
    impl Drop for ClearScopeOwner {
        fn drop(&mut self) {
            clear_current_scope_owner(&self.0);
        }
    }
    let _scope_owner = ClearScopeOwner(owner);
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let runtime = Arc::new(ManagerRuntime::new_for_tests(
            store.clone(),
            daemon.connection_file().to_owned(),
            scratch.join("store.sqlite"),
            scratch.path().to_owned(),
        ));
        let params = json!({"provider":"aft"});
        let error = runtime
            .dispatch(crate::runner_head_refresh::OP_REFETCH_ALL, params.clone())
            .await
            .unwrap_err();
        assert_eq!(error.code, "not_permitted");
        assert!(daemon.refreshes().is_empty());

        let claim = RefetchClaim::acquire("broca", "broca", "fleet-worker", "aft").unwrap();
        let first = runtime
            .runner_head_refetch_all(params.clone())
            .await
            .unwrap();
        assert_eq!(first["failed"], 0, "{first}");
        assert_eq!(first["refreshed"], 1, "{first}");
        assert_eq!(
            first["skipped_by_reason"],
            json!({"parked":1,"provider_not_in_plan":1,"refetch_in_flight":1})
        );
        drop(claim);
        let second = runtime
            .runner_head_refetch_all(params.clone())
            .await
            .unwrap();
        assert_eq!(second["refreshed"], 1, "{second}");
        assert_eq!(
            second["skipped_by_reason"]["already_refreshed"], 1,
            "{second}"
        );
        let repeat = runtime
            .runner_head_refetch_all(params.clone())
            .await
            .unwrap();
        assert_eq!(repeat["refreshed"], 0, "{repeat}");
        assert_eq!(
            repeat["skipped_by_reason"]["already_refreshed"], 2,
            "{repeat}"
        );
        assert_eq!(daemon.refreshes().len(), 2);

        daemon.set_refetch_catalog(
            arguments.clone(),
            json!({"catalog_digest":"aft-major-3","generation":"3"}),
        );
        let changed = runtime
            .runner_head_refetch_all(params.clone())
            .await
            .unwrap();
        assert_eq!(changed["refreshed"], 2, "{changed}");
        assert_eq!(daemon.refreshes().len(), 4);
        assert!(daemon
            .refreshes()
            .iter()
            .all(|send| send["refetch"] == json!(["aft"])));

        daemon.set_refetch_catalog(arguments, json!({}));
        let failed = runtime.runner_head_refetch_all(params).await.unwrap();
        assert_eq!(
            failed["failed_by_code"],
            json!({"catalog_digest_missing":2}),
            "{failed}"
        );
        assert_eq!(
            daemon.refreshes().len(),
            4,
            "no blind refetch without catalog evidence"
        );

        let placement = store
            .get_task("bg_scope_refusal")
            .unwrap()
            .unwrap()
            .worker_placement();
        assert_eq!(
            runtime
                .work
                .refetch_worker_for_fleet("bg_scope_refusal", "stale-session", &placement, "aft")
                .await
                .unwrap(),
            crate::runner_head_refresh::tool_refetch::Pass::Skipped(
                crate::runner_head_refresh::tool_refetch::Skip::BindingChanged
            )
        );
        daemon.set_describe_result(FakeSubcDaemon::role_describe_fixture());
        let fresh_runtime = ManagerRuntime::new_for_tests(
            store,
            daemon.connection_file().to_owned(),
            scratch.join("store.sqlite"),
            scratch.path().to_owned(),
        );
        let unsupported = fresh_runtime
            .runner_head_refetch_all(json!({"provider":"aft"}))
            .await
            .unwrap();
        assert_eq!(
            unsupported["skipped_by_reason"]["tool_versions_unadvertised"], 2,
            "{unsupported}"
        );
    });
}
