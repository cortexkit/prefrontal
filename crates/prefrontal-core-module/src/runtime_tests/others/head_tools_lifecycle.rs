use crate::clock::now_ms;
use crate::flow_relay::test_support::read_frame;
use crate::head_tools::{CallFailure, HeadTools, Port, SubcPort};
use crate::manager_runtime::ManagerRuntime;
use crate::op_error::ManagerOpError;
use crate::BoxFuture;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::relay_record::RelayContext;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, write_frame};
use tokio::sync::{broadcast, mpsc};

const PROVIDER: &str = "replaceable-desktop";
const SESSION: &str = "generic-head";
const ROOT: &str = prefrontal_test_support::test_absolute_path!("/generic-project");

fn module() -> Value {
    let mut module: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-entry.json"
    ))
    .unwrap();
    module["module_id"] = json!(PROVIDER);
    module["capabilities"]["provides"] = json!(["tool-provider/v1"]);
    module
}

struct DesktopPort {
    transport: SubcPort,
}

impl Port for DesktopPort {
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.catalog(module, root, request)
    }
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.describe(module, root)
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<crate::head_tools::RouteLease, subc_protocol::ErrorBody>> {
        Box::pin(async { Ok(Box::new(()) as crate::head_tools::RouteLease) })
    }
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async { Ok(vec![module()]) })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async {
            Ok(
                json!({"tools":[{"name":"computer_use","description":"Desktop stand-in","input_schema":{"type":"object"},"capabilities":["computer.use/v1"],"result_format":"tool-result/v1"}]}),
            )
        })
    }

    fn describe<'a>(&'a self, _: &'a str, _: &'a Path) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async {
            Ok(
                serde_json::to_value(cortexkit_role_tool_provider::describe::RoleDescribe::new(
                    vec![cortexkit_role_tool_provider::describe::Major {
                        version: cortexkit_role_tool_provider::PROVIDES.into(),
                        ops: vec![
                            cortexkit_role_tool_provider::ops::ROLE_DESCRIBE.into(),
                            cortexkit_role_tool_provider::ops::TOOL_CATALOG.into(),
                            "late_results".into(),
                            "late_results.ack".into(),
                        ],
                        stability: "alpha".into(),
                    }],
                    "stand-in",
                ))
                .unwrap(),
            )
        })
    }

    fn call<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        self.transport.call(module, context, frame, sent)
    }

    fn call_cancellable<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
        projected: bool,
        control: Arc<crate::head_tools::RelayCallControl>,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        self.transport
            .call_cancellable(module, context, frame, sent, projected, control)
    }

    fn call_projected<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        self.transport.call_projected(module, context, frame, sent)
    }
}

#[derive(Debug)]
enum Seen {
    Tool(Frame),
    Cancel(Frame),
    Withdraw(Value),
}

async fn reply(stream: &mut tokio::net::TcpStream, request: &Frame, body: Value) {
    write_frame(
        stream,
        &Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Passive, false),
            request.header.channel,
            request.header.epoch,
            request.header.corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
}

struct Fixture {
    rt: Arc<ManagerRuntime>,
    seen: mpsc::UnboundedReceiver<Seen>,
    release: broadcast::Sender<()>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new(harness: ResidenceHarness) -> Self {
        let mut rt = crate::manager_runtime::tests::runtime();
        let machine = rt.store.ensure_local_machine_binding().unwrap();
        let head = rt
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Generic head".into(),
                tag: "generic-head".into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness,
                    address_json: if harness == ResidenceHarness::Pi {
                        json!({"v":1,"route":"pi_plugin","session":SESSION,"registration_id":"generic-registration","project_root":ROOT,"connection_epoch":1,"generation":1})
                    } else {
                        json!({"server":"local","session":SESSION,"version":1})
                    }.to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        rt.store
            .register_head_session_scope(&head.agent_id, 1)
            .unwrap();
        let path = prefrontal_test_support::scratch_root()
            .join(format!("generic-turn-{}.json", head.agent_id));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let key = [7_u8; 32];
        let daemon = [0_u8; 16];
        std::fs::write(&path, serde_json::to_vec(&json!({"schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],"key":key.to_vec(),"daemon_id":daemon.to_vec(),"pid":std::process::id(),"daemon_ver":"0.46.0"})).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let (tx, seen) = mpsc::unbounded_channel();
        let (release, _) = broadcast::channel(16);
        let release_server = release.clone();
        let expected_scope = rt
            .store
            .session_scope_for_agent(&head.agent_id)
            .unwrap()
            .unwrap();
        let expected_scope = json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":expected_scope.scope_ref,"scope_epoch":expected_scope.scope_epoch});
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let tx = tx.clone();
                let mut release = release_server.subscribe();
                let expected_scope = expected_scope.clone();
                connections.spawn(async move {
                    authenticate_server(&mut stream, &key, &daemon, "test", Duration::from_secs(5)).await.unwrap();
                    let mut pending: Option<Frame> = None;
                    loop {
                        let frame = tokio::select! {
                            frame = read_frame(&mut stream) => match frame { Ok(Some(frame)) => frame, _ => return },
                             _ = release.recv(), if pending.is_some() => {
                                 let request = pending.take().unwrap();
                                 let body: Value = serde_json::from_slice(&request.body).unwrap();
                                 let result = if body["name"] == "codemode" {
                                     json!({"content":[{"type":"text","text":"running: the final result will be retained in late_results."}],"structuredContent":{"status":"running","run_id":"program"},"held":{"reason":"running"}})
                                 } else {
                                     json!({"content":[{"type":"text","text":"done"}]})
                                 };
                                 reply(&mut stream, &request, result).await;
                                continue;
                            }
                        };
                        if frame.header.ty == FrameType::Cancel {
                            tx.send(Seen::Cancel(frame)).unwrap();
                            if let Some(request) = pending.take() {
                                reply(&mut stream, &request, json!({"content":[{"type":"text","text":"stopped"}]})).await;
                            }
                            continue;
                        }
                        if frame.header.ty != FrameType::Request { continue; }
                        let body: Value = serde_json::from_slice(&frame.body).unwrap();
                        if frame.header.channel == 0 {
                            let response = match body["op"].as_str() {
                                Some("catalog.list") => json!({"op":"catalog.list","generation":1,"subc_ops":["catalog.list"],"modules":[module()]}),
                                Some("route.open") => {
                                    assert_eq!(body["target"]["module_id"], PROVIDER);
                                    assert_eq!(body["scope"], expected_scope);
                                    assert!(body["consumer_capabilities"].is_null() || body["consumer_capabilities"] == json!(["held-reply/v1", "tool-result/v1"]));
                                    json!({"op":"route.open","route_channel":if body["consumer_capabilities"].is_null() {19} else {17},"route_epoch":29})
                                }
                                _ => json!({"op":body["op"]}),
                            };
                            reply(&mut stream, &frame, response).await;
                         } else {
                             if body["name"] == "tool.withdraw" {
                                 tx.send(Seen::Withdraw(body)).unwrap();
                                 reply(&mut stream, &frame, json!({"answer":"withdrawn"})).await;
                                 continue;
                             }
                             assert!(body["name"] == "computer_use" || body["name"] == "codemode");
                            tx.send(Seen::Tool(frame.clone())).unwrap();
                            pending = Some(frame);
                        }
                    }
                });
            }
        });
        let port = Arc::new(DesktopPort {
            transport: SubcPort::new(path).with_launch_nonce("test-nonce"),
        });
        let tools = HeadTools::with_port(rt.store.clone(), port);
        let mutable = Arc::get_mut(&mut rt).unwrap();
        mutable.update_core_context(|ctx| {
            ctx.head_tools = Arc::new(tools);
        });
        Self {
            rt,
            seen,
            release,
            server,
        }
    }

    async fn start(
        &mut self,
    ) -> (
        tokio::task::JoinHandle<Result<Value, ManagerOpError>>,
        Frame,
    ) {
        self.start_tool("computer_use").await
    }

    async fn start_tool(
        &mut self,
        name: &str,
    ) -> (
        tokio::task::JoinHandle<Result<Value, ManagerOpError>>,
        Frame,
    ) {
        let tools = self
            .rt
            .core_ctx
            .head_tools
            .tools(Path::new(ROOT), &Value::Null)
            .await
            .unwrap();
        assert_eq!(tools["tools"].as_array().unwrap().len(), 1, "{tools}");
        if name == "codemode" {
            // Exercise the future grant without enabling it on production heads.
            self.rt
                .core_ctx
                .head_tools
                .enable_codemode_for_test(tools["snapshot"].as_str().unwrap());
        }
        let params = json!({"name":name,"snapshot":tools["snapshot"],"callerSession":SESSION,"callerDirectory":ROOT,"arguments":{"action":"keys"},"callerOrigin":{"call_key":"generic-call"}});
        let rt = self.rt.clone();
        let task = tokio::spawn(async move {
            rt.core_ctx
                .head_tools
                .serve(None, &params, rt.store.as_ref())
                .await
                .map_err(|error| ManagerOpError {
                    code: "provider_call_failed",
                    message: format!("{}: {}", error.code, error.message),
                })
        });
        let seen = self.next().await;
        let Seen::Tool(frame) = seen else {
            panic!("expected in-flight generic call, got {seen:?}")
        };
        (task, frame)
    }

    async fn next(&mut self) -> Seen {
        tokio::time::timeout(Duration::from_secs(2), self.seen.recv())
            .await
            .expect("expected wire frame")
            .unwrap()
    }

    async fn ingest(&self, event: Value) {
        self.rt
            .ingest_canonical_event(
                serde_json::from_value(event).unwrap(),
                crate::manager_runtime::HarnessIngressSource::LlmRunner,
            )
            .await
            .unwrap();
    }

    fn start_run(
        &self,
        id: &str,
        scope: &prefrontal_core_store::session_scope::SessionScopeRow,
        running: bool,
    ) {
        self.rt
            .store
            .insert_owned_run_scope(&prefrontal_core_store::run_scope::NewOwnedRunScope {
                run_id: id.into(),
                outer_call_key: None,
                owner: prefrontal_core_store::run_scope::RunScopeOwner::Head(
                    scope.agent_id.clone().unwrap(),
                ),
                invoking_ref: scope.scope_ref.clone(),
                invoking_epoch: scope.scope_epoch,
                expires_at_ms: i64::MAX,
                catalog_json: "[]".into(),
            })
            .unwrap();
        if running {
            assert!(self.rt.store.start_run_scope(id).unwrap());
        }
    }
}

#[tokio::test]
async fn interrupted_head_turn_ends_only_its_live_codemode_runs() {
    use prefrontal_core_store::run_scope::RunScopeLifecycle;
    for (harness, event) in [
        (
            ResidenceHarness::OpenCode,
            json!({"type":"session_error","sessionID":SESSION,"name":"MessageAbortedError","message":"interrupted"}),
        ),
        (
            ResidenceHarness::Pi,
            json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"aborted"}),
        ),
        (
            ResidenceHarness::OpenCode,
            json!({"type":"session_status","sessionID":SESSION,"status":{"state":"terminal","kind":"interrupted"}}),
        ),
    ] {
        let fixture = Fixture::new(harness).await;
        let scope = fixture
            .rt
            .store
            .list_live_session_scopes()
            .unwrap()
            .remove(0);
        fixture.start_run("interrupted-run", &scope, true);
        let mut other = scope.clone();
        other.scope_ref = "other-head".into();
        fixture.start_run("other-run", &other, true);
        fixture.start_run("opening-run", &scope, false);
        fixture.ingest(event.clone()).await;
        fixture.ingest(event).await;
        for id in ["interrupted-run", "opening-run"] {
            let run = fixture.rt.store.owned_run_scope(id).unwrap().unwrap();
            assert_eq!(run.lifecycle, RunScopeLifecycle::Terminal);
            assert!(
                !run.end_settled,
                "scope owner must still send the end to Basal"
            );
        }
        assert_eq!(
            fixture
                .rt
                .store
                .owned_run_scope("other-run")
                .unwrap()
                .unwrap()
                .lifecycle,
            RunScopeLifecycle::Running
        );
    }
}

#[tokio::test]
async fn normal_head_turn_end_and_idle_keep_codemode_runs_alive() {
    for (harness, event) in [
        (
            ResidenceHarness::OpenCode,
            json!({"type":"session_status","sessionID":SESSION,"status":{"state":"idle"}}),
        ),
        (
            ResidenceHarness::Pi,
            json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"stop"}),
        ),
    ] {
        let fixture = Fixture::new(harness).await;
        let scope = fixture
            .rt
            .store
            .list_live_session_scopes()
            .unwrap()
            .remove(0);
        fixture.start_run("normal-run", &scope, true);
        fixture.ingest(event).await;
        assert_eq!(
            fixture
                .rt
                .store
                .owned_run_scope("normal-run")
                .unwrap()
                .unwrap()
                .lifecycle,
            prefrontal_core_store::run_scope::RunScopeLifecycle::Running
        );
    }
}

#[tokio::test]
async fn interrupted_in_flight_codemode_sends_header_only_cancel() {
    let mut fixture = Fixture::new(ResidenceHarness::Pi).await;
    let (call, request) = fixture.start_tool("codemode").await;
    fixture
        .ingest(json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"aborted"}))
        .await;
    let Seen::Cancel(cancel) = fixture.next().await else {
        panic!("expected codemode Cancel")
    };
    assert!(cancel.body.is_empty());
    assert_eq!(
        (
            cancel.header.channel,
            cancel.header.epoch,
            cancel.header.corr
        ),
        (
            request.header.channel,
            request.header.epoch,
            request.header.corr
        )
    );
    let error = tokio::time::timeout(Duration::from_secs(2), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(error.message.starts_with("turn_stopped:"));
}

#[tokio::test]
async fn interrupted_running_codemode_withdraws_original_key_once() {
    let mut fixture = Fixture::new(ResidenceHarness::Pi).await;
    let (call, request) = fixture.start_tool("codemode").await;
    fixture.release.send(()).unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(2), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let result: Value = serde_json::from_str(answer["replyJson"].as_str().unwrap()).unwrap();
    assert_eq!(result["held"]["reason"], "running");
    let request: Value = serde_json::from_slice(&request.body).unwrap();
    fixture
        .ingest(json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"aborted"}))
        .await;
    let Seen::Withdraw(withdraw) = fixture.next().await else {
        panic!("expected keyed withdrawal, not Cancel")
    };
    assert_eq!(
        withdraw,
        json!({"name":"tool.withdraw","arguments":{"call_key":request["call_key"],"carrier":prefrontal_core::module_name!("reserved:", "")}})
    );
    fixture
        .ingest(json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"aborted"}))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), fixture.seen.recv())
            .await
            .is_err(),
        "a repeated stop cannot cancel or withdraw again"
    );
}

#[tokio::test]
async fn normal_turn_and_idle_neither_cancel_nor_withdraw_codemode() {
    for event in [
        json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"stop"}),
        json!({"type":"session_status","sessionID":SESSION,"status":{"state":"idle"}}),
    ] {
        let mut fixture = Fixture::new(ResidenceHarness::Pi).await;
        let (call, _) = fixture.start_tool("codemode").await;
        fixture.ingest(event.clone()).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), fixture.seen.recv())
                .await
                .is_err()
        );
        assert!(!call.is_finished());
        fixture.release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), call)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        fixture.ingest(event).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), fixture.seen.recv())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn generic_head_turn_stop_cancels_the_original_wire_request() {
    for (harness, event) in [
        (
            ResidenceHarness::OpenCode,
            json!({"type":"session_error","sessionID":SESSION,"name":"MessageAbortedError","message":"interrupted"}),
        ),
        (
            ResidenceHarness::Pi,
            json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"aborted"}),
        ),
        (
            ResidenceHarness::OpenCode,
            json!({"type":"session_status","sessionID":SESSION,"status":{"state":"terminal","kind":"interrupted"}}),
        ),
    ] {
        let mut fixture = Fixture::new(harness).await;
        let (call, request) = fixture.start().await;
        fixture.ingest(event.clone()).await;
        let Seen::Cancel(cancel) = fixture.next().await else {
            panic!("stop must send Cancel first")
        };
        assert!(cancel.body.is_empty(), "Cancel is header-only");
        assert_eq!(
            (
                cancel.header.channel,
                cancel.header.epoch,
                cancel.header.corr
            ),
            (
                request.header.channel,
                request.header.epoch,
                request.header.corr
            )
        );
        let error = tokio::time::timeout(Duration::from_secs(2), call)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(error.message.starts_with("turn_stopped:"), "{error:?}");
        fixture.ingest(event).await;
        while let Ok(Some(seen)) =
            tokio::time::timeout(Duration::from_millis(50), fixture.seen.recv()).await
        {
            assert!(
                !matches!(seen, Seen::Cancel(_)),
                "a repeated stop must not resend Cancel"
            );
        }
    }
}

#[tokio::test]
async fn generic_head_idle_and_normal_turn_end_do_not_cancel_in_flight_calls() {
    for (harness, event) in [
        (
            ResidenceHarness::OpenCode,
            json!({"type":"session_status","sessionID":SESSION,"status":{"state":"idle"}}),
        ),
        (
            ResidenceHarness::Pi,
            json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"stop"}),
        ),
    ] {
        let mut fixture = Fixture::new(harness).await;
        let (call, _) = fixture.start().await;
        fixture.ingest(event).await;
        while let Ok(Some(seen)) =
            tokio::time::timeout(Duration::from_millis(50), fixture.seen.recv()).await
        {
            assert!(
                !matches!(seen, Seen::Cancel(_)),
                "normal completion must not cancel a tool"
            );
        }
        assert!(!call.is_finished());
        fixture.release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), call)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

/// The head's `(activity, activityAtMs)` in a live `fleet.status` reply.
async fn head_activity(rt: &Arc<ManagerRuntime>) -> (Value, Value) {
    let view = rt.fleet_view();
    view.refresh_now().await;
    let reply = view.read(json!({})).await.unwrap();
    let row = reply["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["residence"]["session"] == SESSION)
        .unwrap_or_else(|| panic!("no head row in {reply}"))
        .clone();
    (
        row["activity"].clone(),
        row.get("activityAtMs").cloned().unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn head_turn_events_drive_fleet_status_activity_for_pi_and_opencode() {
    for (harness, start, end) in [
        (
            ResidenceHarness::OpenCode,
            json!({"type":"session_status","sessionID":SESSION,"status":{"state":"active"}}),
            json!({"type":"session_status","sessionID":SESSION,"status":{"state":"idle"}}),
        ),
        (
            ResidenceHarness::OpenCode,
            json!({"type":"session_activity","sessionID":SESSION}),
            json!({"type":"session_error","sessionID":SESSION,"name":"MessageAbortedError","message":"interrupted"}),
        ),
        (
            ResidenceHarness::Pi,
            json!({"type":"session_activity","sessionID":SESSION}),
            json!({"type":"turn_ended","sessionID":SESSION,"stop_reason":"stop"}),
        ),
    ] {
        let fixture = Fixture::new(harness).await;
        // A fresh runtime, as after a core restart, has seen no turn event.
        assert_eq!(
            head_activity(&fixture.rt).await,
            (json!("unknown"), Value::Null)
        );
        let before = now_ms();
        fixture.ingest(start.clone()).await;
        let after = now_ms();
        let (activity, busy_at) = head_activity(&fixture.rt).await;
        assert_eq!(activity, "busy", "{start}");
        let busy_at = busy_at.as_i64().unwrap();
        assert!(
            (before..=after).contains(&busy_at),
            "{busy_at} outside {before}..={after}"
        );
        // More work in the same turn is not a transition.
        fixture.ingest(start).await;
        assert_eq!(
            head_activity(&fixture.rt).await,
            (json!("busy"), json!(busy_at))
        );
        let before = now_ms().max(busy_at + 1);
        while now_ms() < before {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        fixture.ingest(end.clone()).await;
        let after = now_ms();
        let (activity, idle_at) = head_activity(&fixture.rt).await;
        assert_eq!(activity, "idle", "{end}");
        let idle_at = idle_at.as_i64().unwrap();
        assert!(
            (before..=after).contains(&idle_at),
            "{idle_at} outside {before}..={after}"
        );
    }
}
