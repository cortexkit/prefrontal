use super::*;
use crate::fetch_plan::plan::{build_plan, head_persona_item, FetchPlan, PlanModel, AFT_PROVIDER};
use crate::flow_relay::HeadScope;
use crate::runner_head::RunnerHeadPort;
use crate::runner_head_refresh::{self, RefreshAction};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use std::collections::BTreeMap;
use std::sync::Mutex;
use subc_protocol::ErrorBody;

type Counts = Arc<Mutex<BTreeMap<String, BTreeMap<String, usize>>>>;

fn count(counts: &Counts, session: &str, key: &str) {
    *counts
        .lock()
        .unwrap()
        .entry(session.into())
        .or_default()
        .entry(key.into())
        .or_default() += 1;
}

async fn serve(
    listener: TcpListener,
    counts: Counts,
    closed: tokio::sync::mpsc::UnboundedSender<String>,
) {
    loop {
        let mut wire = authenticated(&listener).await;
        let counts = counts.clone();
        let closed = closed.clone();
        tokio::spawn(async move {
            let mut session = String::new();
            while let Ok(Some(frame)) = read_frame(&mut wire).await {
                if frame.header.ty == FrameType::Goodbye {
                    assert_eq!((frame.header.channel, frame.header.epoch), (6, 3));
                    count(&counts, &session, "route.close");
                    let _ = closed.send(session.clone());
                    break;
                }
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                let request: Value = serde_json::from_slice(&frame.body).unwrap();
                let reply = if frame.header.channel == 0 {
                    match request["op"].as_str().unwrap() {
                        "route.open" => {
                            assert_eq!(request["target"]["module_id"], AFT_PROVIDER);
                            session = request["identity"]["session"].as_str().unwrap().into();
                            assert_eq!(request["scope"]["scope_epoch"], 7);
                            count(&counts, &session, "aft bind (route.open)");
                            json!({"op":"route.open","route_channel":6,"route_epoch":3})
                        }
                        op => panic!("unexpected control request: {op}"),
                    }
                } else {
                    match request["name"].as_str().unwrap() {
                        "role.describe" => {
                            count(&counts, &session, "role.describe");
                            json!({"majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],"implementation_version":"test"})
                        }
                        "tool.catalog" => {
                            let args = &request["arguments"];
                            let (key, reply) = if args["digest_only"] == true {
                                (
                                    "tool.catalog digest",
                                    json!({"catalog_digest":"aft-text-unchanged"}),
                                )
                            } else if args.get("system_text").is_some() {
                                (
                                    "tool.catalog full text",
                                    json!({"catalog_digest":"aft-text-unchanged","system_text":{"text":"AFT instructions"}}),
                                )
                            } else {
                                let key = if args.get("preset").is_some() {
                                    "tool.catalog head"
                                } else {
                                    "tool.catalog default"
                                };
                                (
                                    key,
                                    super::super::super::synthetic_role_catalog(
                                        json!({"tools":[{"name":"read", "capabilities":["code.read/v1"]}]}),
                                        args,
                                    ),
                                )
                            };
                            count(&counts, &session, key);
                            reply
                        }
                        op => panic!("unexpected provider request: {op}"),
                    }
                };
                respond(&mut wire, &frame, reply).await;
            }
        });
    }
}

fn port(path: &Path, scope: &HeadScope) -> SubcPreflightPort {
    let mut port = SubcPreflightPort::new(path).with_head_scope(scope.clone());
    port.launch_nonce_override = Some("nonce-core".into());
    port
}

async fn compose(
    path: &Path,
    root: &Path,
    scope: &HeadScope,
    cache: Arc<ManifestCache>,
) -> FetchPlan {
    let preflighter =
        Preflighter::new(Arc::new(ManifestCache::new()), port(path, scope), "machine")
            .with_diagnostics(cache)
            .with_deadline(PREFLIGHT_WATCHDOG);
    let model = PlanModel {
        provider: "anthropic".into(),
        id: "claude-opus-4-6".into(),
        variant: None,
    };
    let spec = compose_session(
        "thalamus-harness",
        &preflighter,
        &[json!({"module_id":"aft","spawn":1,"incarnation":"daemon","capabilities":{"provides":["tool-provider/v1"]}})],
        root,
        SessionKind::Head,
        head_persona_item(&model),
        RunnerCapabilities::default(),
        false,
    )
    .await
    .unwrap();
    let plan = build_plan(&spec).unwrap();
    assert!(plan.tool_names.iter().any(|name| name == "read"));
    assert!(plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["provider"] == "aft"));
    plan
}

struct Runner {
    port: SubcPreflightPort,
    root: PathBuf,
    notes: bool,
}

#[async_trait::async_trait]
impl RunnerHeadPort for Runner {
    fn declares_plan_notes(&self) -> bool {
        self.notes
    }

    async fn call(&self, method: &str, _: Value) -> Result<Value, ErrorBody> {
        panic!("unchanged plan unexpectedly sent {method}")
    }

    async fn fetch_system_text(
        &self,
        item: &Value,
        plan: &Value,
        digest_only: bool,
    ) -> Result<Value, ErrorBody> {
        let provider = item["provider"].as_str().unwrap();
        if prefrontal_core::is_self(&provider) {
            return Ok(
                json!({"catalog_digest":"core-text-unchanged","system_text":{"text":"Core instructions"}}),
            );
        }
        assert_eq!(provider, AFT_PROVIDER);
        let tool = plan["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["provider"] == provider)
            .unwrap();
        let mut request = json!({"params":tool["params"], "preset":tool["preset"], "system_text":{"params":item["params"]}, "composition": plan["composition"]});
        if let Some(preset) = item.get("preset") {
            request["system_text"]["preset"] = preset.clone();
        }
        if digest_only {
            request["digest_only"] = json!(true);
        }
        self.port
            .catalog(provider, &self.root, request)
            .await
            .map_err(|error| ErrorBody::new(error.code(), error.to_string()))
    }
}

fn summarize(counts: &Counts, notes: bool, warm: bool, expected_describes: usize) {
    let by_session = std::mem::take(&mut *counts.lock().unwrap());
    assert_eq!(by_session.len(), 32);
    let mut total: BTreeMap<&str, usize> = BTreeMap::new();
    for session in by_session.values() {
        for (key, value) in session {
            *total.entry(key).or_default() += value;
        }
    }
    println!(
        "aft-bind-probe: notes={notes} warm_text={warm} heads={} totals={total:?}",
        by_session.len()
    );
    assert_eq!(
        total.get("role.describe").copied().unwrap_or(0),
        expected_describes
    );
    for session in by_session.values() {
        assert_eq!(session["aft bind (route.open)"], 1);
        assert_eq!(session["route.close"], 1);
    }
    assert_eq!(total["tool.catalog default"], 32);
    assert_eq!(total["tool.catalog head"], 32);
    if notes {
        assert_eq!(total["tool.catalog digest"], 32);
    }
    if notes && !warm {
        assert_eq!(total["tool.catalog full text"], 32);
    } else {
        assert!(!total.contains_key("tool.catalog full text"));
    }
    assert_eq!(
        total["aft bind (route.open)"], 32,
        "one open per distinct head scope"
    );
    assert_eq!(total["route.close"], 32, "every head must close its route");
}

#[tokio::test]
async fn runner_head_refresh_shares_one_aft_route_through_notes_and_closes_it() {
    for notes in [false, true] {
        let (temp, path, listener) = fixture().await;
        let counts = Counts::default();
        let (closed, mut goodbyes) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(serve(listener, counts.clone(), closed));
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "aft-bind-probe",
                temp.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let root = temp.path();
        let cache = Arc::new(ManifestCache::new());
        for (warm, gap) in [(false, false), (true, false), (true, true)] {
            if gap {
                cache.stream_lost();
            }
            for n in 0..32 {
                let scope = HeadScope {
                    agent_id: format!("head-{n}"),
                    session_id: format!("session-{n}"),
                    harness: ["opencode2", "claude-code", "pi"][n % 3].into(),
                    scope_ref: format!("{n:032x}"),
                    scope_epoch: 7,
                    attributes: Default::default(),
                };
                let consumer = with_head_refresh_routes(&path, &scope, async {
                    let composed = compose(&path, root, &scope, cache.clone()).await;
                    let binding = RunnerHeadBinding {
                        agent_id: scope.agent_id.clone(),
                        runner_module: "thalamus-harness".into(),
                        harness: scope.harness.clone(),
                        native_session: scope.session_id.clone(),
                        project_root: root.to_string_lossy().into(),
                        model: json!({}),
                        plan: composed.value.clone(),
                        plan_identity: composed.identity.clone(),
                        host_started_at_ms: Some(1),
                        adopted_at_ms: Some(1),
                    };
                    if !warm {
                        store
                            .register_inbox_test_head(
                                &binding.agent_id,
                                &binding.harness,
                                &binding.native_session,
                            )
                            .unwrap();
                        store
                            .record_typed_runner_head_plan_mode(&binding, false, 1)
                            .unwrap();
                        store
                            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 1)
                            .unwrap();
                    }
                    let runner = Runner {
                        port: port(&path, &scope),
                        root: root.into(),
                        notes,
                    };
                    let outcome = runner_head_refresh::refresh_composed(
                        &store,
                        &binding,
                        &runner,
                        &composed,
                        None,
                        false,
                        if warm { 2 } else { 1 },
                    )
                    .await
                    .unwrap();
                    assert_eq!(outcome.action, RefreshAction::Unchanged);
                    assert!(
                        goodbyes.try_recv().is_err(),
                        "closed before the pass finished"
                    );
                    // Keep the connection alive so closing it can't stand in
                    // for the route GOODBYE the pass is expected to send.
                    refresh_routes::current(&path, Some(&scope))
                        .unwrap()
                        .port
                        .consumer()
                        .await
                        .unwrap()
                })
                .await;
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(3), goodbyes.recv())
                        .await
                        .unwrap(),
                    Some(scope.session_id)
                );
                drop(consumer);
            }
            summarize(&counts, notes, warm, usize::from(!warm || gap));
        }
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
}
