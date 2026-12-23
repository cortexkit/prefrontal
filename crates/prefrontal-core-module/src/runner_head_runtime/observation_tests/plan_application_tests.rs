use super::*;
use prefrontal_core_store::runner_head_typed::{
    Acknowledgement, JournalEntry, Outcome, Policy, PreparedPlan, RefreshRequest,
};

fn accept_plan_with_new_tool(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> i64 {
    // A tool change waits for the run start; a model change would apply at
    // the next message and never show as a waiting plan.
    let next = json!({"model":{"provider":"p","model":"m"},"composition":{"providers":[
        {"provider":"example-tools","tools":[{"name":"example","capabilities":[]}]}
    ]}});
    let identity = crate::fetch_plan::plan::plan_identity(&next).unwrap();
    let prepared = PreparedPlan::new(&identity, &next).unwrap();
    let head = store.typed_runner_head_for(binding).unwrap().unwrap();
    let row = JournalEntry {
        policy: Some(Policy::Immediately),
        requested_at_ms: Some(3),
        request: Some(RefreshRequest::default()),
        ..Default::default()
    };
    let generation = store
        .reserve_typed_runner_head_refresh(binding, &head, &head.state, &prepared, row, None, 3)
        .unwrap()
        .unwrap();
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            binding,
            generation,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(&prepared),
                head_change: None,
            },
            3,
        )
        .unwrap());
    generation
}

fn reserve_at_run_start(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> i64 {
    let plan = json!({"model":{"provider":"p","model":"m"},"items":[]});
    let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
    let prepared = PreparedPlan::new(&identity, &plan).unwrap();
    let head = store.typed_runner_head_for(binding).unwrap().unwrap();
    store
        .reserve_typed_runner_head_refresh(
            binding,
            &head,
            &head.state,
            &prepared,
            JournalEntry {
                policy: Some(Policy::Immediately),
                request: Some(RefreshRequest::default()),
                ..Default::default()
            },
            None,
            3,
        )
        .unwrap()
        .unwrap()
}

async fn run_start_reconcile(
    runtime: &Arc<ManagerRuntime>,
    binding: &RunnerHeadBinding,
    port: &Arc<ScriptedPort>,
) {
    let port: Arc<dyn RunnerHeadObservationPort> = port.clone();
    spawn_baseline_reconcile(
        &Arc::downgrade(runtime),
        binding,
        &port,
        BaselineTrigger::RunStart,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn runner_head_refresh_quiet_run_boundaries_skip_binding_payload_and_baseline() {
    use prefrontal_core_store::runner_head::binding_payload_reads_on_this_thread;

    let plan = json!({"model":{"provider":"p","model":"m"},"padding":"x".repeat(80_000)});
    let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
    let (scratch, store, binding) =
        fixture_on_runner_with_plan("broca", "broca", plan.clone(), identity);
    assert_eq!(binding.plan, plan);
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    let observation_port: Arc<dyn RunnerHeadObservationPort> = port.clone();
    for trigger in [BaselineTrigger::RunStart, BaselineTrigger::RunEnd] {
        let before = binding_payload_reads_on_this_thread();
        spawn_baseline_reconcile(&Arc::downgrade(&rt), &binding, &observation_port, trigger)
            .await
            .unwrap();
        assert_eq!(binding_payload_reads_on_this_thread(), before);
    }
    assert!(port.operations.lock().unwrap().is_empty());
    assert_eq!(*port.describe_calls.lock().unwrap(), 0);
    assert!(port.results.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runner_head_refresh_run_start_settles_an_unknown_reservation() {
    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    let generation = reserve_at_run_start(&store, &binding);
    assert_eq!(
        store
            .typed_runner_head_journal(&binding.agent_id, generation)
            .unwrap()
            .unwrap()
            .outcome,
        Some(Outcome::Unknown)
    );
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    *port.baseline_response.lock().unwrap() = Some(json!({
        "state": "ready", "baseline": {"accepted_generation": generation, "applied_generation": generation}
    }));
    run_start_reconcile(&rt, &binding, &port).await;
    let current = store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    let head = store.typed_runner_head_for(&current).unwrap().unwrap();
    assert_eq!(head.state.observed_applied_generation(), generation);
    assert_eq!(
        store
            .typed_runner_head_journal(&binding.agent_id, generation)
            .unwrap()
            .unwrap()
            .outcome,
        Some(Outcome::Accepted)
    );
    // Seeing the same start again must not read the baseline after settlement.
    run_start_reconcile(&rt, &current, &port).await;
    assert_eq!(port.operations.lock().unwrap().as_slice(), ["baseline"]);
}

#[tokio::test]
async fn runner_head_refresh_run_finished_settles_a_mid_run_apply() {
    run_end_settles_a_mid_run_apply("run_finished", "completed").await;
}

#[tokio::test]
async fn runner_head_refresh_run_paused_settles_a_mid_run_apply() {
    run_end_settles_a_mid_run_apply("run_paused", "account_limit").await;
}

async fn run_end_settles_a_mid_run_apply(event: &str, reason: &str) {
    let plan = json!({"model":{"provider":"p","model":"m"}});
    let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
    let (scratch, store, binding) = fixture_on_runner_with_plan("broca", "broca", plan, identity);
    let run_id = "applying-run";
    let active = prefrontal_core_store::runner_head::RunnerHeadObservation {
        busy: Some(true),
        current_run: Some(run_id.into()),
        ..Default::default()
    };
    assert!(store
        .record_runner_head_observation(&binding, &active)
        .unwrap());
    let generation = accept_plan_with_new_tool(&store, &binding);
    let binding = store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap();
    let observed =
        prefrontal_core_store::runner_head_typed::BaselineObservationBinding::from(&binding);
    assert!(store
        .runner_head_needs_baseline_observation(&observed)
        .unwrap());

    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    *port.baseline_response.lock().unwrap() = Some(json!({
        "state": "ready", "baseline": {"accepted_generation": generation, "applied_generation": generation}
    }));
    let end = serde_json::from_value(json!({
        "kind": "control", "cursor": {"wal_seq": 2, "sub_index": 0},
        "event": {"type": event, "run_id": run_id, "reason": reason}
    }))
    .unwrap();

    // Holding the refresh lock must not stop the stream from handling the end control.
    let guard = crate::runner_head_refresh::head_lock(&binding.agent_id).await;
    tokio::time::timeout(Duration::from_secs(3), subscription.consume(end))
        .await
        .expect("the stream waited for baseline reconciliation")
        .unwrap();
    drop(guard);

    tokio::time::timeout(Duration::from_secs(3), async {
        while store
            .runner_head_needs_baseline_observation(&observed)
            .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the end control did not settle the mid-run apply");
    let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
    assert_eq!(head.state.observed_applied_generation(), generation);
    assert_eq!(port.operations.lock().unwrap().as_slice(), ["baseline"]);
}

#[tokio::test]
async fn runner_head_refresh_run_start_rejects_stale_and_terminal_bindings() {
    use prefrontal_core_store::runner_head::binding_payload_reads_on_this_thread;
    use prefrontal_core_store::runner_head_typed::BaselineObservationBinding;

    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    reserve_at_run_start(&store, &binding);
    assert!(store
        .runner_head_needs_baseline_observation(&BaselineObservationBinding::from(&binding))
        .unwrap());
    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let before = binding_payload_reads_on_this_thread();
    let mut stale = binding.clone();
    stale.native_session = "ses_previous".into();
    run_start_reconcile(&rt, &stale, &port).await;
    stale = binding.clone();
    stale.adopted_at_ms = Some(1);
    run_start_reconcile(&rt, &stale, &port).await;
    stale = binding.clone();
    stale.project_root.push_str("/previous");
    run_start_reconcile(&rt, &stale, &port).await;
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=4 WHERE agent_id=?1",
                [&binding.agent_id],
            )
        })
        .unwrap();
    run_start_reconcile(&rt, &binding, &port).await;
    assert_eq!(binding_payload_reads_on_this_thread(), before);
    assert!(port.operations.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runner_head_refresh_run_start_clears_pending_plan_on_the_fleet_watch() {
    let plan = json!({"model":{"provider":"p","model":"m"}});
    let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
    let (scratch, store, binding) = fixture_on_runner_with_plan("broca", "broca", plan, identity);
    let project_id = store
        .get_agent_row(&binding.agent_id)
        .unwrap()
        .unwrap()
        .project_id
        .unwrap();
    store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark": "1", "last_success_ms": 1, "lag_ms": 0,
                "projects": [{"project_id": project_id, "workspace_id": null,
                    "roots": [binding.project_root]}]
            }))
            .unwrap(),
        )
        .unwrap();
    let generation = accept_plan_with_new_tool(&store, &binding);

    let rt = runtime(store.clone(), scratch.path());
    let params = json!({"agent_id": binding.agent_id});
    assert_eq!(
        rt.runner_head_pending_changes(params.clone(), true)
            .await
            .unwrap()["pending"],
        true
    );
    let view = rt.fleet_view();
    let initial = view.ready(Duration::from_secs(3)).await.unwrap();
    let rows = initial.full_rows();
    let row = rows
        .iter()
        .find(|row| row["agentId"] == binding.agent_id)
        .unwrap();
    assert_eq!(row["plan"]["pending"], 1);
    let mut published = view.subscribe();

    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    *port.baseline_response.lock().unwrap() = Some(json!({
        "state": "ready", "baseline": {"accepted_generation": generation, "applied_generation": generation}
    }));
    let start = serde_json::from_value(json!({
        "kind": "control", "cursor": {"wal_seq": 1, "sub_index": 0},
        "unit": {"type": "run_started", "run_id": "applying-run"},
        "event": {"type": "run_started", "run_id": "applying-run"}
    }))
    .unwrap();
    let observed = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(3), async {
        // The stream opened on the old plan and can still deliver the applying
        // run before subscription reconciliation notices the new plan identity.
        assert_eq!(
            subscription.consume(start).await.unwrap_err(),
            "runner head binding changed"
        );
        loop {
            let snapshot = view.snapshot();
            if snapshot
                .changes_since(initial.version())
                .is_some_and(|rows| {
                    rows.iter().any(|row| {
                        row["agentId"] == binding.agent_id && row.get("plan") == Some(&Value::Null)
                    })
                })
            {
                break;
            }
            published.changed().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "fleet watch did not clear the applied plan after {:?}",
            observed.elapsed()
        )
    });
    eprintln!(
        "fleet watch cleared the applied plan in {:?}",
        observed.elapsed()
    );
    assert_eq!(port.operations.lock().unwrap().as_slice(), ["baseline"]);
    assert_eq!(
        rt.runner_head_pending_changes(params, true).await.unwrap()["pending"],
        false
    );
}

#[tokio::test]
async fn refresh_failure_control_notifies_once_without_applied_generation_advancing() {
    let plan = json!({"model":{"provider":"p","model":"m"}});
    let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
    let (scratch, store, binding) = fixture_on_runner_with_plan("broca", "broca", plan, identity);
    let generation = accept_plan_with_new_tool(&store, &binding);
    let agent = &binding.agent_id;
    let binding = store.runner_head_binding(agent).unwrap().unwrap();
    let before = store
        .typed_runner_head_for(&binding)
        .unwrap()
        .unwrap()
        .state;
    let applied = before.observed_applied_generation();
    assert!(before.details.pending_failure.is_none());

    let rt = runtime(store.clone(), scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for attempts in 1..=2 {
        let reason = format!("host_start_failed: attempt {attempts}");
        *port.baseline_response.lock().unwrap() = Some(json!({
            "state":"ready", "baseline":{
                "accepted_generation":generation, "applied_generation":applied,
                "pending":{"generation":generation,"policy":"immediately"},
                "pending_failure":{"generation":generation,"reason":reason,
                    "attempts":attempts,"last_attempt_ms":4 + attempts}
            }
        }));
        let failure = serde_json::from_value(json!({
            "kind":"control","cursor":{"wal_seq":attempts,"sub_index":0},
            "event":{"type":"session_refresh_failed","session":binding.native_session,
                     "generation":generation,"reason":reason}
        }))
        .unwrap();
        subscription.consume(failure).await.unwrap();
        let head = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let guard = crate::runner_head_refresh::head_lock(agent).await;
                let head = store
                    .typed_runner_head_for(&binding)
                    .unwrap()
                    .unwrap()
                    .state;
                if head
                    .details
                    .pending_failure
                    .as_ref()
                    .is_some_and(|failure| failure.reason == reason)
                {
                    break head;
                }
                drop(guard);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("refresh failure control did not record the changed baseline");
        assert_eq!(head.observed_applied_generation(), applied);
        assert_eq!(
            store
                .inbox_listing(agent, crate::clock::now_ms())
                .unwrap()
                .entries
                .len(),
            1
        );
    }
    assert_eq!(
        port.operations.lock().unwrap().as_slice(),
        ["baseline", "baseline"]
    );
}
