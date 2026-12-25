use super::*;
use crate::runner_head_runtime::RunnerHeadStartBackend;
use crate::runtime_tests::others::runner_head::fresh_start::probe::restart_probe;
use crate::test_support::runner::ScriptedBroca;
use prefrontal_core::manager::substrate::WorkerPlacement;

fn seven_day_policy() -> Value {
    let sample: Value = serde_json::from_str(include_str!("../../../../../../test-vectors/thalamus-session-retention-v1/first-send-request.json")).unwrap();
    sample["retention_policy"].clone()
}

fn retention_describe(declared: bool) -> Value {
    let mut describe = captured_describe();
    let groups = describe["capabilities"].as_array_mut().unwrap();
    groups.retain(|group| group != "session_retention");
    if declared {
        groups.push(json!("session_retention"));
    }
    describe
}

async fn send_turns(probe: bool, declared: bool) -> Vec<Value> {
    let (runtime, backend, params, _dir) = if probe {
        broca_probe_fixture()
    } else {
        broca_fixture()
    };
    let agent = params["agent_id"].as_str().unwrap();
    runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let port = StandInRunner {
        store: backend.store.clone(), agent_id: agent.into(), calls: backend.calls.clone(),
        fail_adopt_once: Default::default(), refusal_once: Default::default(),
    };
    for id in ["first", "second"] {
        runtime.runner_head_send_using(agent, json!({"send_id":id,"prompt":"turn"}), &port, &retention_describe(declared)).await.unwrap();
    }
    let calls = backend.calls.lock().unwrap();
    calls.iter().filter(|(method, _)| method == OP_SESSION_SEND).map(|(_, params)| params.clone()).collect()
}

#[tokio::test]
async fn scenario_probe_opening_send_has_seven_day_retention_only_for_the_probe() {
    let probe = send_turns(true, true).await;
    assert_eq!(probe.len(), 2);
    assert_eq!(probe[0]["retention_policy"], seven_day_policy());
    assert!(probe[1].get("retention_policy").is_none());
    let ordinary = send_turns(false, true).await;
    assert_eq!(ordinary.len(), 2);
    assert!(ordinary.iter().all(|send| send.get("retention_policy").is_none()));
}

async fn reset_release(declared: bool) -> (usize, usize, Vec<Value>) {
    let (runtime, backend, params, _dir) = broca_probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    let started = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let old_session = started["session"].as_str().unwrap();
    let ended = Arc::new(AtomicBool::new(false));
    let state = ended.clone();
    let runner = ScriptedBroca::new(Arc::new(move |_, request| {
        let ended = state.load(Ordering::SeqCst);
        Box::pin(async move {
            match request["method"].as_str().unwrap() {
                "run.status" if ended => Ok(json!({"state":"idle"})),
                "run.status" => Ok(json!({"state":"active","run_id":"old-run"})),
                "run.cancel" => {
                    assert_eq!(request["params"], json!({"run_id":"old-run"}));
                    Ok(json!({"state":"ack"}))
                }
                "session.release" => {
                    assert!(ended, "release must wait for the replaced run to end");
                    let sample: Value = serde_json::from_str(include_str!("../../../../../../test-vectors/broca-session-retention-1123/retention.release.deleted.json")).unwrap();
                    Ok(sample["result"].clone())
                }
                _ => panic!("unexpected cleanup call: {request}"),
            }
        })
    }));
    *runner.description.lock().unwrap() = retention_describe(declared);
    let placement = WorkerPlacement::new("broca", Some("broca"));
    runtime.work.set_worker_runner_for_test(runner.placed_consumer(backend.store.clone(), placement));
    let reset = restart_probe(&runtime, json!({"agent_id":agent}), &backend).await.unwrap();
    assert_ne!(reset["session"], old_session);
    // Probe cleanup must read the replaced head's current run, not use a stale observation.
    backend.store.observe_owned_runner(old_session, "stale-run", "paused", None, crate::clock::now_ms()).unwrap();
    let intents = || backend.store.list_runner_session_releases().unwrap();
    let clock = if declared {
        let rows = intents();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].session_id, old_session);
        rows[0].next_attempt_at_ms
    } else {
        assert!(intents().is_empty());
        crate::clock::now_ms()
    };
    let before_end = runtime.work.run_runner_session_release_pass_at(clock).await.released;
    if declared {
        let rows = intents();
        assert_eq!(rows[0].acknowledged_cancel_run_id.as_deref(), Some("old-run"));
        assert_eq!(rows[0].next_attempt_at_ms, clock + 60_000);
        let error = restart_probe(&runtime, json!({"agent_id":agent,"session":old_session}), &backend).await.unwrap_err();
        assert_eq!(error.code, "scenario_session_released");
    }
    ended.store(true, Ordering::SeqCst);
    assert_eq!(runtime.work.run_runner_session_release_pass_at(clock + 59_999).await.released, 0,
        "an idle replaced probe is not polled before its durable retry is due");
    let after_end = runtime.work.run_runner_session_release_pass_at(clock + 60_000).await.released;
    let calls = runner.calls.lock().unwrap();
    let calls = calls.iter().filter(|(_, _, req)| req["method"] != "role.describe").map(|(_, identity, req)| {
        assert_eq!(identity.session, old_session);
        assert_eq!(identity.harness, "broca");
        req.clone()
    }).collect();
    (before_end, after_end, calls)
}

#[tokio::test]
async fn scenario_probe_reset_releases_replaced_session_after_its_run_ends() {
    let (before_end, after_end, calls) = reset_release(true).await;
    assert_eq!(before_end, 0);
    assert_eq!(after_end, 1, "replaced session must be released after it is idle; calls: {calls:?}");
    let ops = calls.iter().map(|call| call["method"].as_str().unwrap()).collect::<Vec<_>>();
    assert_eq!(ops, ["run.status", "run.cancel", "run.status", "session.release"]);
}

#[tokio::test]
async fn scenario_probe_runner_without_retention_gets_neither_policy_nor_release() {
    let turns = send_turns(true, false).await;
    assert_eq!(turns.len(), 2);
    assert!(turns.iter().all(|send| send.get("retention_policy").is_none()));
    let (before_end, after_end, calls) = reset_release(false).await;
    assert_eq!((before_end, after_end), (0, 0));
    assert!(calls.is_empty(), "undeclared runner received cleanup calls: {calls:?}");
}

#[tokio::test]
async fn scenario_probe_reset_keeps_imported_session_available_for_adoption() {
    let (runtime, backend, params, _dir) = broca_probe_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    let started = runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
    let session = started["session"].as_str().unwrap();
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move { panic!("imported session triggered cleanup: {request}") })
    }));
    *runner.description.lock().unwrap() = retention_describe(true);
    let placement = WorkerPlacement::new("broca", Some("broca"));
    runtime.work.set_worker_runner_for_test(runner.placed_consumer(backend.store.clone(), placement));
    let mut import = history_request(&params);
    import["session"] = json!(session);
    let history = HistoryRunner { calls: Default::default(), reply: Ok(json!({"moves":{}})) };
    runtime.runner_head_history_using(import, "session.import", Some(&history)).await.unwrap();
    restart_probe(&runtime, json!({"agent_id":agent}), &backend).await.unwrap();
    assert!(backend.store.list_runner_session_releases().unwrap().is_empty());

    let adopted = restart_probe(&runtime, json!({"agent_id":agent,"session":session}), &backend).await.unwrap();
    assert_eq!(adopted["session"], session);
    let port = StandInRunner { store: backend.store.clone(), agent_id: agent.into(), calls: backend.calls.clone(), fail_adopt_once: Default::default(), refusal_once: Default::default() };
    runtime.runner_head_send_using(agent, json!({"send_id":"first-after-import","prompt":"check"}), &port, &retention_describe(true)).await.unwrap();
    let calls = backend.calls.lock().unwrap();
    assert!(calls.last().unwrap().1.get("retention_policy").is_none());
}

struct ThalamusRetention(Backend, Value);

#[async_trait]
impl RunnerHeadStartBackend for ThalamusRetention {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let mut target = self.0.target(request).await?;
        target.describe = self.1.clone();
        Ok(target)
    }
    async fn compose(&self, request: &AdoptRequest, target: &RunnerHeadPlanTarget, compaction: bool) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.0.compose(request, target, compaction).await
    }
    async fn compose_probe(&self, request: &AdoptRequest, target: &RunnerHeadPlanTarget, compaction: bool) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.0.compose_probe(request, target, compaction).await
    }
    async fn sync_binding(&self) -> Result<(), ErrorBody> { self.0.sync_binding().await }
    async fn register(&self, binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) { self.0.register(binding).await }
}

#[tokio::test]
async fn scenario_probe_thalamus_projects_retention_only_on_fresh_adopt_with_the_group() {
    for declared in [true, false] {
        let (runtime, backend, params, _dir) = super::super::probe::probe_fixture();
        let mut describe: Value = serde_json::from_str(include_str!("../../../../../../test-vectors/thalamus-session-retention-v1/role-describe-opencode2.json")).unwrap();
        if !declared {
            describe["capabilities"].as_array_mut().unwrap().retain(|group| group != "session_retention");
        }
        let backend = ThalamusRetention(backend, describe);
        let agent = params["agent_id"].as_str().unwrap();
        runtime.runner_head_start_using(params.clone(), &backend).await.unwrap();
        backend.0.calls.lock().unwrap().clear();
        restart_probe(&runtime, json!({"agent_id":agent}), &backend).await.unwrap();
        let calls = std::mem::take(&mut *backend.0.calls.lock().unwrap());
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "harness.host_start");
        assert!(calls[0].1.get("retention_policy").is_none());
        assert_eq!(calls[1].0, "session.adopt");
        assert_eq!(calls[1].1["retention_policy"], if declared { seven_day_policy() } else { Value::Null });

        restart_probe(&runtime, json!({"agent_id":agent,"session":"ses_existing_history"}), &backend).await.unwrap();
        let calls = backend.0.calls.lock().unwrap();
        assert_eq!(calls.last().unwrap().0, "session.adopt");
        assert!(calls.last().unwrap().1.get("retention_policy").is_none());
    }
}
