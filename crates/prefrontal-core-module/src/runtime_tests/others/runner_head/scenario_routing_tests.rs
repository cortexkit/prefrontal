use crate::peer_presence::BoxFuture;
use crate::routing_cooldown::{
    LazyRoutingCooldownRecorder, RouteCooldownRecorder, RouteModuleCatalog, RoutingCallError,
    RoutingDialer, RoutingLink,
};

#[derive(Default)]
struct Routing {
    calls: Mutex<Vec<Value>>,
    refused: AtomicBool,
    selects: AtomicUsize,
}

impl RoutingLink for Routing {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        use cortexkit_role_routing::{describe::{ConsumerEntry, RoleDescribe}, select::*};
        let call: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(call.clone());
        let reply = match call["method"].as_str().unwrap() {
            "role.describe" => {
                let mut description = RoleDescribe::new(vec![ConsumerEntry::new(
                    prefrontal_core::module_name!(".scenario"), false,
                )], true);
                // These tests pin the direct route.report path. A routing module
                // that advertises ROUTE_FACT_STREAM reads route facts from the
                // message bus, and prefrontal then sends no route.report, so the
                // stand-in leaves that capability out.
                for group in cortexkit_role_routing::capabilities::KNOWN
                    .iter()
                    .filter(|group| **group != cortexkit_role_routing::capabilities::ROUTE_FACT_STREAM)
                {
                    description = description.with_capability(*group);
                }
                description.ops.extend(cortexkit_role_routing::capabilities::OP_GROUPS.iter().map(|(op,_)| (*op).into()));
                cortexkit_role_routing::wire::reply_body(&description).unwrap()
            }
            "route.select" if self.refused.load(Ordering::SeqCst) => {
                return Box::pin(async { Err(RoutingCallError::Module {
                    code: "pin_unavailable".into(), message: "Pinned route refused".into(),
                    detail: Some(json!({"pin":"anthropic-platform/claude-haiku-5-5"})),
                }) });
            }
            "route.select" => {
                parse_select_request_serving(&call["params"], cortexkit_role_routing::capabilities::KNOWN).unwrap();
                let number = self.selects.fetch_add(1, Ordering::SeqCst) + 1;
                let answer = SelectAnswer::new(
                    format!("probe-decision-{number}"),
                    RouteRef::new("anthropic-platform", "claude-haiku-5-5"),
                    RunnerRef::new("broca", RouteRef::new("anthropic", "claude-haiku-5-5"))
                        .with_auth(RunnerAuth {pool: Some("anthropic-platform".into()), credential_id: None}),
                    200_000, 32_000, (crate::clock::now_ms() + 600_000) as u64, "Pinned",
                ).with_pin_outcome(PinOutcome::Pinned);
                cortexkit_role_routing::wire::reply_body(&answer).unwrap()
            }
            "route.report" => {
                cortexkit_role_routing::report::parse_report_request_serving(&call["params"], cortexkit_role_routing::capabilities::KNOWN).unwrap();
                serde_json::to_vec(&json!({"result":{"decision_id":call["params"]["decision_id"],"report_id":"reported","outcome":call["params"]["outcome"]}})).unwrap()
            }
            other => panic!("unexpected routing call {other}"),
        };
        Box::pin(async move { Ok(reply) })
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async { Err(RoutingCallError::Transport("unused".into())) })
    }
}

struct Dialer(Arc<Routing>);
impl RoutingDialer for Dialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let link = self.0.clone() as Arc<dyn RoutingLink>;
        Box::pin(async move { Ok(link) })
    }
}

impl Routing {
    fn bodies(&self, method: &str) -> Vec<Value> {
        self.calls.lock().unwrap().iter().filter(|call| call["method"] == method).map(|call|call["params"].clone()).collect()
    }
}

fn routing_fixture() -> (crate::manager_runtime::ManagerRuntime, Backend, Value, prefrontal_test_support::ScratchDir, Arc<Routing>) {
    let (mut runtime, backend, mut params, dir) = broca_fixture();
    let agent = params["agent_id"].as_str().unwrap();
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO agent_placement(project_id,workspace_id,roots_json) SELECT project_id,'workspace-probe','[]' FROM agent WHERE agent_id=?1", [agent],
    ).unwrap();
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,normalized_name,display_name,claimed_at_ms)
         SELECT agent_id,'assistant','scenario-test',name,name,0 FROM agent WHERE agent_id=?1", [agent],
    ).unwrap();
    params["probe"] = json!(true);
    params["model"] = json!({"provider":"anthropic","model":"claude-haiku-5-5"});
    let routing = Arc::new(Routing::default());
    let recorder = Arc::new(LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(routing.clone()))));
    recorder.set_report_store(backend.store.clone());
    runtime.use_route_cooldown_recorder_for_test(recorder);
    (runtime, backend, params, dir, routing)
}

/// A paid-key reset as Occipital's trial driver sends it: the model named by the
/// key pool, with a variant.
fn paid_reset(agent: &str) -> Value {
    json!({"agent_id":agent,
        "model":{"provider":"anthropic-platform","model":"claude-haiku-5-5","variant":"medium"},
        "auth":{"method":"apikey","account":"robin-example","pool":"anthropic-platform"}})
}

fn send_port(backend: &Backend, agent: &str) -> StandInRunner {
    StandInRunner {
        store: backend.store.clone(), agent_id: agent.into(), calls: backend.calls.clone(),
        fail_adopt_once: backend.fail_adopt_once.clone(), refusal_once: Default::default(),
    }
}

struct RecordedSendReply {
    reply: Value,
    sends: Mutex<Vec<Value>>,
}

#[async_trait]
impl RunnerHeadPort for RecordedSendReply {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        assert_eq!(method, OP_SESSION_SEND);
        self.sends.lock().unwrap().push(params);
        Ok(self.reply.clone())
    }
}

#[tokio::test]
async fn send_promote_v2_scenario_and_shared_head_send_acknowledge_pending_without_run_id() {
    for (host, sample) in crate::send_promote_v2_samples::samples() {
        let (runtime, backend, params, _dir, _routing) = routing_fixture();
        let agent = params["agent_id"].as_str().unwrap().to_owned();
        runtime.runner_head_start_using(params, &backend).await.unwrap();
        let port = RecordedSendReply {
            reply: sample["session.send"].clone(),
            sends: Mutex::default(),
        };
        let describe = captured_describe();
        let runtime_ref = &runtime;
        let port_ref = &port;
        let result = runtime.scenario_deliver_using(
            json!({"agent_id":agent,"kind":"person","fields":{"text":"recorded pending send"}}),
            true,
            move |target, send| async move {
                runtime_ref.runner_head_send_using(&target, send, port_ref, &describe).await
            },
        ).await.unwrap();
        let sends = port.sends.lock().unwrap();
        assert_eq!(sends.len(), 1, "{host}");
        assert_eq!(result, json!({"send_id":sends[0]["send_id"]}), "{host}");
        assert!(sends[0]["send_id"].as_str().unwrap().starts_with("scenario:"));
        assert!(sends[0]["prompt"].as_str().unwrap().contains("recorded pending send"));
    }
}

#[tokio::test]
async fn send_not_delivered_v1_scenario_01_acknowledges_and_03_refuses() {
    use crate::llm_runner_consumer::send_terminal_0853_tests::send_not_delivered_v1_tests::sample;
    for file in ["01", "03"] {
        let (runtime, backend, params, _dir, _routing) = routing_fixture();
        let agent = params["agent_id"].as_str().unwrap().to_owned();
        runtime.runner_head_start_using(params, &backend).await.unwrap();
        let reply = sample(file);
        let sends = Arc::new(Mutex::new(Vec::new()));
        let recorded = sends.clone();
        let result = runtime
            .scenario_deliver_using(
                json!({"agent_id":agent,"kind":"person","fields":{"text":"trial words"}}),
                true,
                move |target, send| async move {
                    recorded.lock().unwrap().push((target, send));
                    Ok(reply)
                },
            )
            .await;
        let sends = sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].0, agent);
        if file == "01" {
            assert_eq!(result.unwrap(), json!({"send_id":sends[0].1["send_id"]}));
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code, "scenario_not_delivered");
            assert_eq!(error.detail.unwrap()["reason"], "handover_failed");
        }
    }
}

#[tokio::test]
async fn send_terminal_0853_scenario_refuses_final_non_delivery_with_the_runner_reason() {
    for refusal in crate::llm_runner_consumer::send_terminal_0853_tests::not_delivered_samples().into_iter()
        .chain(crate::llm_runner_consumer::send_terminal_0853_tests::host_refused_samples()) {
        let (runtime, backend, params, _dir, _routing) = routing_fixture();
        let agent = params["agent_id"].as_str().unwrap().to_owned();
        runtime.runner_head_start_using(params, &backend).await.unwrap();
        let expected_reason = refusal["reason"].clone();
        let sends = Arc::new(Mutex::new(Vec::new()));
        let recorded = sends.clone();
        let error = runtime
            .scenario_deliver_using(
                json!({"agent_id":agent,"kind":"person","fields":{"text":"trial words"}}),
                true,
                move |target, send| async move {
                    recorded.lock().unwrap().push((target, send));
                    Ok(refusal)
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "scenario_not_delivered");
        assert_eq!(error.detail.unwrap()["reason"], expected_reason);
        let sends = sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].0, agent);
        assert!(sends[0].1["send_id"].as_str().unwrap().starts_with("scenario:"));
        assert!(sends[0].1["prompt"].as_str().unwrap().contains("trial words"));
    }
}

#[tokio::test]
async fn send_terminal_0853_scenario_pending_allocation_keeps_the_send_id_acknowledgment() {
    use crate::llm_runner_consumer::send_terminal_0853_tests::{pending_sample, sample};
    for reply in [pending_sample(), sample("steer joined the running turn")] {
        let (runtime, backend, params, _dir, _routing) = routing_fixture();
        let agent = params["agent_id"].as_str().unwrap().to_owned();
        runtime.runner_head_start_using(params, &backend).await.unwrap();
        let sends = Arc::new(Mutex::new(Vec::new()));
        let recorded = sends.clone();
        let ack = runtime
            .scenario_deliver_using(
                json!({"agent_id":agent,"kind":"person","fields":{"text":"trial words"}}),
                true,
                move |target, send| async move {
                    recorded.lock().unwrap().push((target, send));
                    Ok(reply)
                },
            )
            .await
            .unwrap();
        let sends = sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].0, agent);
        assert_eq!(ack, json!({"send_id":sends[0].1["send_id"]}));
    }
}

#[tokio::test]
async fn paid_probe_decision_is_persisted_reused_refreshed_and_settled_once() {
    let (runtime, mut backend, params, dir, routing) = routing_fixture();
    let agent = params["agent_id"].as_str().unwrap().to_owned();
    runtime.runner_head_start_using(params, &backend).await.unwrap();
    let reset = runtime.scenario_reset_using(paid_reset(&agent), true, &backend).await.unwrap();
    // The probe starts on routing's upstream model, keeping the reset's variant, so
    // the plan core composes and the head persona item it builds from the same
    // start model both name `anthropic` rather than the pool. Broca refuses a first
    // send (`plan_model_mismatch`) whose plan and items name different models.
    assert_eq!(reset["model"], json!({"provider":"anthropic","model":"claude-haiku-5-5","variant":"medium"}));
    let selected = routing.bodies("route.select");
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0]["consumer"], prefrontal_core::module_name!(".scenario"));
    assert_eq!(selected[0]["pin"], "anthropic-platform/claude-haiku-5-5");
    assert_eq!(selected[0]["pin_origin"], "user");
    assert!(selected[0].get("pin_fallback").is_none());
    assert!(selected[0].get("runners").is_none());
    assert_eq!(routing.bodies("route.report").len(), 0);
    let port = send_port(&backend, &agent);
    for send_id in ["first", "second", "third"] {
        // Scenario deliveries carry the probe's model as the send's own model, as
        // `scenario::send` builds them; the first one also carries the plan.
        let send = json!({"send_id":send_id,"prompt":"Trial",
            "model":{"provider":"anthropic-platform","model":"claude-haiku-5-5","variant":"medium"}});
        runtime.runner_head_send_using(&agent, send, &port, &captured_describe()).await.unwrap();
        let calls = backend.calls.lock().unwrap();
        let sent = &calls.last().unwrap().1;
        assert_eq!(sent["route_decision_id"], "probe-decision-1");
        assert_eq!(sent["account_route"], json!({"provider":"anthropic-platform","model":"claude-haiku-5-5"}));
        assert_eq!(sent["auth"], paid_reset(&agent)["auth"]);
        // Broca declares head selection, so a send never names its own model: the
        // plan's model, composed from routing's upstream model with the reset's
        // variant, decides every run. A model written back onto a later send
        // would carry no variant and silently drop the reasoning setting.
        if send_id == "first" {
            assert_eq!(sent["plan"]["model"]["provider"], "anthropic");
            assert_eq!(sent["plan"]["model"]["model"], "claude-haiku-5-5");
            assert_eq!(sent["plan"]["model"]["variant"], "medium");
        } else {
            assert!(sent.get("model").is_none(), "{send_id}: {sent}");
        }
    }
    let plan_model = backend.store.runner_head_binding(&agent).unwrap().unwrap().plan["model"].clone();
    assert_eq!(plan_model["provider"], "anthropic");
    assert_eq!(plan_model["variant"], "medium");
    assert_eq!(routing.bodies("route.select").len(), 1);
    assert!(routing.bodies("route.report").is_empty());

    let path = dir.join("store.sqlite");
    drop((runtime, backend.store, port));
    let reopened = Arc::new(prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor("runner-head-start", path.to_string_lossy())).unwrap());
    backend.store = reopened.clone();
    let port = send_port(&backend, &agent);
    let persisted = reopened.scenario_route(&agent).unwrap().unwrap();
    assert_eq!(persisted["decisionID"], "probe-decision-1");
    let mut restarted = crate::manager_runtime::ManagerRuntime::new_for_tests(reopened.clone(), dir.join("subc.json"), path, dir.path().to_owned());
    restarted.shared_projects_consumer().store(Arc::new(
        crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority("project-start".into(), Some(true)),
    ));
    let recorder = Arc::new(LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(routing.clone()))));
    recorder.set_report_store(reopened);
    restarted.use_route_cooldown_recorder_for_test(recorder);
    restarted.runner_head_send_using(&agent, json!({"send_id":"after-restart","prompt":"Trial"}), &port, &captured_describe()).await.unwrap();
    assert_eq!(routing.bodies("route.select").len(), 1);
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "UPDATE scenario_route SET routing_json=json_set(routing_json,'$.expires_at_ms',0) WHERE agent_id=?1", [&agent],
    ).unwrap();
    for send_id in ["expired", "refreshed"] {
        restarted.runner_head_send_using(&agent, json!({"send_id":send_id,"prompt":"Trial"}), &port, &captured_describe()).await.unwrap();
        assert_eq!(backend.calls.lock().unwrap().last().unwrap().1["route_decision_id"], "probe-decision-2");
    }
    assert_eq!(routing.bodies("route.select").len(), 2);
    assert_eq!(routing.bodies("route.report"), vec![json!({"decision_id":"probe-decision-1","outcome":"completed"})]);
    restarted.scenario_reset_using(paid_reset(&agent), true, &backend).await.unwrap();
    assert_eq!(routing.bodies("route.select").len(), 3);
    assert_eq!(routing.bodies("route.report").len(), 2);
    assert_eq!(routing.bodies("route.report")[1], json!({"decision_id":"probe-decision-2","outcome":"completed"}));
    backend.store.dispose_agent(&agent, crate::clock::now_ms()).unwrap();
    assert!(backend.store.scenario_route(&agent).unwrap().is_none());
    let recorder = restarted.routing_recorder();
    for _ in 0..2 {
        crate::routing_report::sweep(&backend.store, &recorder, crate::clock::now_ms()).await.unwrap();
    }
    assert_eq!(routing.bodies("route.report").len(), 3);
    assert_eq!(routing.bodies("route.report")[2], json!({"decision_id":"probe-decision-3","outcome":"completed"}));
}

#[tokio::test]
async fn refused_paid_probe_pin_refuses_reset_and_expired_send_without_fallback() {
    let (runtime, backend, params, dir, routing) = routing_fixture();
    let agent = params["agent_id"].as_str().unwrap().to_owned();
    runtime.runner_head_start_using(params, &backend).await.unwrap();
    let original = backend.store.runner_head_binding(&agent).unwrap().unwrap();
    routing.refused.store(true, Ordering::SeqCst);
    let error = runtime.scenario_reset_using(paid_reset(&agent), true, &backend).await.unwrap_err();
    assert_eq!(error.code, "pin_unavailable");
    assert_eq!(error.message, "Pinned route refused");
    assert_eq!(backend.store.runner_head_binding(&agent).unwrap().unwrap(), original);
    assert!(backend.store.runner_head_auth(&agent).unwrap().is_none());
    routing.refused.store(false, Ordering::SeqCst);
    runtime.scenario_reset_using(paid_reset(&agent), true, &backend).await.unwrap();
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "UPDATE scenario_route SET routing_json=json_set(routing_json,'$.expires_at_ms',0) WHERE agent_id=?1", [&agent],
    ).unwrap();
    routing.refused.store(true, Ordering::SeqCst);
    let port = send_port(&backend, &agent);
    let calls_before = backend.calls.lock().unwrap().len();
    let error = runtime.runner_head_send_using(&agent, json!({"send_id":"refused","prompt":"Trial"}), &port, &captured_describe()).await.unwrap_err();
    assert_eq!(error.code, "pin_unavailable");
    assert_eq!(error.message, "Pinned route refused");
    assert_eq!(backend.calls.lock().unwrap().len(), calls_before);
    assert_eq!(routing.bodies("route.report"), vec![json!({"decision_id":"probe-decision-1","outcome":"failed","runner_code":"pin_unavailable"})]);
}

#[tokio::test]
async fn expired_catalog_continuation_does_not_select_or_send() {
    use prefrontal_core_store::inbox::head_catalog::{
        HeadCatalogChange, HeadCatalogHold, HeadCatalogKind, HeadCatalogPolicyRecord, HeadCatalogScope,
        HeadCatalogState, HEAD_CATALOG_SNAPSHOT_VERSION,
    };
    use prefrontal_core_store::inbox::{
        ActivityObservation, BytesCommit, ClaimReply, ClaimTrigger, InboxClaim, InboxTarget, RenderedMember,
    };

    let (runtime, backend, params, dir, routing) = routing_fixture();
    let agent = params["agent_id"].as_str().unwrap().to_owned();
    runtime.runner_head_start_using(params, &backend).await.unwrap();
    runtime.scenario_reset_using(paid_reset(&agent), true, &backend).await.unwrap();
    rusqlite::Connection::open(dir.join("store.sqlite")).unwrap().execute(
        "UPDATE scenario_route SET routing_json=json_set(routing_json,'$.expires_at_ms',0) WHERE agent_id=?1", [&agent],
    ).unwrap();
    let binding = backend.store.runner_head_binding(&agent).unwrap().unwrap();
    let target = InboxTarget::Head(agent.clone());
    let epoch = backend.store.inbox_target_residence(&target).unwrap().unwrap().epoch;
    let scope = HeadCatalogScope { agent_id: agent.clone(), residence_epoch: epoch,
        runner_module: binding.runner_module, native_session: binding.native_session };
    let policy = |revision, state| HeadCatalogPolicyRecord {
        hold_id: "continuation-fixture".into(), revision, state,
        blocked_send_id: Some("first-send".into()), blocked_run_id: Some("stopped-run".into()),
        stopped_run_id: Some("stopped-run".into()), snapshot_version: HEAD_CATALOG_SNAPSHOT_VERSION,
        snapshot: Some(json!({"id":"continuation-fixture", "revision":revision, "state":state}).to_string()),
    };
    let now = crate::clock::now_ms();
    let waiting = HeadCatalogHold { scope: scope.clone(), kind: HeadCatalogKind::StoppedTurn,
        policy: policy(0, HeadCatalogState::Waiting), triggering_attempt_id: None,
        triggering_run_id: Some("stopped-run".into()), claimed_attempt_id: None,
        claimed_send_id: None, continuation_item_id: None, created_at_ms: now, updated_at_ms: now };
    assert_eq!(backend.store.inbox_head_catalog_record_stop(&waiting, None).unwrap(), HeadCatalogChange::Applied);
    let texts = crate::llm_runner_consumer::catalog_policy::CatalogContinuationTexts::standard();
    assert_eq!(backend.store.inbox_head_catalog_apply_check(&waiting, &policy(1, HeadCatalogState::Released),
        Some(&texts.head), now).unwrap(), HeadCatalogChange::Applied);
    let item = backend.store.inbox_head_catalog_hold(&scope, waiting.kind).unwrap().unwrap().continuation_item_id.unwrap();
    let ClaimReply::Claimed(claim) = backend.store.inbox_claim_with_head_catalog(&InboxClaim {
        target, candidate_ids: vec![item.clone()], trigger: ClaimTrigger::UserInput, expected_residence_epoch: epoch,
        observation: ActivityObservation { boot_id:"scenario-catalog-fixture".into(), sequence: 1, idle: true, capabilities: json!({}) },
        ride_only_ids: vec![], now_ms: now,
    }, None).unwrap() else { panic!("expected the released continuation") };
    let send = json!({"send_id":claim.attempt.send_id, "prompt":texts.head});
    backend.store.inbox_commit_bytes(&BytesCommit {
        attempt_id: claim.attempt.attempt_id.clone(), members: vec![RenderedMember {
            item_id: item, kept: true, render_failed: false, counted_only: false,
        }], bytes_hash: "catalog-fixture".into(), bytes: b"fixture-body".to_vec(), wire_request: send.clone(),
        named_unconfirmed: vec![], ride_only_ids: vec![], now_ms: now,
    }).unwrap();
    let port = RecordedSendReply { reply: json!({"state":"active","run_id":"unexpected"}), sends: Mutex::default() };
    let error = runtime.runner_head_catalog_send_using(&agent, send, &port, &captured_describe()).await.unwrap_err();
    assert_eq!(error.code, "scenario_routing_invalid");
    assert!(port.sends.lock().unwrap().is_empty());
    assert_eq!(routing.bodies("route.select").len(), 1, "only the original reset selected a route");
    assert!(routing.bodies("route.report").is_empty());
}

#[tokio::test]
async fn no_auth_and_oauth_never_select_but_poolless_paid_auth_refuses_reset() {
    let (runtime, backend, params, _dir, routing) = routing_fixture();
    let agent = params["agent_id"].as_str().unwrap().to_owned();
    runtime.runner_head_start_using(params, &backend).await.unwrap();
    let port = send_port(&backend, &agent);
    for auth in [Value::Null, json!({"method":"oauth","account":"subscription"})] {
        runtime.scenario_reset_using(json!({"agent_id":agent,"auth":auth}), true, &backend).await.unwrap();
        for send_id in ["first", "later"] {
            runtime.runner_head_send_using(&agent, json!({"send_id":send_id,"prompt":"Trial"}), &port, &captured_describe()).await.unwrap();
            assert!(backend.calls.lock().unwrap().last().unwrap().1.get("route_decision_id").is_none());
        }
    }
    let old = backend.store.runner_head_binding(&agent).unwrap();
    let error = runtime.scenario_reset_using(json!({"agent_id":agent,"auth":{"method":"apikey"}}), true, &backend).await.unwrap_err();
    assert_eq!(error.code, "scenario_auth_pool_required");
    assert_eq!(error.detail.unwrap()["field"], "auth.pool");
    assert_eq!(backend.store.runner_head_binding(&agent).unwrap(), old);
    assert!(routing.bodies("route.select").is_empty());
    assert!(routing.bodies("route.report").is_empty());
}

#[tokio::test]
async fn concurrency_full_scenario_reset_refuses_without_replacing_binding() {
    let (mut runtime, backend, params, _dir, _routing) = routing_fixture();
    let agent = params["agent_id"].as_str().unwrap().to_owned();
    runtime.runner_head_start_using(params, &backend).await.unwrap();
    let original = backend.store.runner_head_binding(&agent).unwrap().unwrap();
    let (recorder, link) = crate::routing_cooldown::concurrency_full_tests::recorder();
    runtime.use_route_cooldown_recorder_for_test(recorder);
    let error = runtime.scenario_reset_using(paid_reset(&agent), true, &backend).await.unwrap_err();
    let refusal = crate::routing_cooldown::concurrency_full_tests::refusal("select");
    assert_eq!(error.code, "no_route");
    assert_eq!(error.message, refusal.message);
    assert_eq!(error.detail, Some(serde_json::to_value(refusal.detail).unwrap()));
    assert_eq!(backend.store.runner_head_binding(&agent).unwrap().unwrap(), original);
    assert!(backend.store.scenario_route(&agent).unwrap().is_none());
    assert_eq!(link.calls.lock().unwrap().iter().filter(|call| call["method"] == "route.select").count(), 1);
}

#[tokio::test]
async fn runner_send_early_scenario_acknowledges_send_id_but_refuses_not_delivered() {
    use crate::runner_send_early_samples::{self as samples, Outcome};
    for sample in samples::sends() {
        let (runtime, backend, params, _dir, _routing) = routing_fixture();
        let agent = params["agent_id"].as_str().unwrap().to_owned();
        runtime.runner_head_start_using(params, &backend).await.unwrap();
        let port = RecordedSendReply { reply: sample.value(), sends: Mutex::default() };
        let describe = captured_describe();
        let runtime_ref = &runtime;
        let port_ref = &port;
        let result = runtime.scenario_deliver_using(
            json!({"agent_id":agent,"kind":"person","fields":{"text":"recorded send"}}),
            true,
            move |target, send| async move {
                runtime_ref.runner_head_send_using(&target, send, port_ref, &describe).await
            },
        ).await;
        let sends = port.sends.lock().unwrap();
        assert_eq!(sends.len(), 1, "{}/{}", sample.set, sample.file);
        if sample.outcome == Outcome::NotDelivered {
            let error = result.unwrap_err();
            assert_eq!(error.code, "scenario_not_delivered");
            assert_eq!(error.detail.unwrap()["reason"], sample.value()["reason"]);
        } else {
            assert_eq!(result.unwrap(), json!({"send_id":sends[0]["send_id"]}));
        }
        if sample.outcome == Outcome::Pending {
            let binding = backend.store.runner_head_binding(&agent).unwrap().unwrap();
            let state = backend.store.typed_runner_head_first_send(&binding).unwrap().unwrap();
            assert!(state.awaited_identity.is_none());
            assert_eq!(state.send_id.as_deref(), sends[0]["send_id"].as_str());
            assert!(backend.store.runner_head_binding(&agent).unwrap().unwrap().adopted_at_ms.is_some());
            assert_ne!(backend.store.runner_head_observation(&agent).unwrap().busy, Some(true));
        }
    }
}
