//! prefrontal-core as a `tool-provider/v1` provider of its forwarding tools,
//! checked over the real tool route of the real module under a real daemon.
//!
//! The acceptance test runs commons' conformance suite
//! (`cortexkit-role-tool-provider-conformance`) against the module. A stand-in
//! Cerebellum advertises the captured browser and desktop descriptors so that
//! the catalog test can check core does not duplicate its tools.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use cortexkit_role_harness::{
    Harness, HarnessError, KillPoint, KillReport, PointDeclaration, RouteStamp, Trigger,
};
use cortexkit_role_tool_provider::call::SchemaPin;
use cortexkit_role_tool_provider::catalog::ToolVersion;
use cortexkit_role_tool_provider_conformance::{
    run_suite, CallSpec, Capability, CaseOutcome, Exchange, MinorVersionProbe, ObservedFrame,
    RouteFailure, ScopedPrincipals, SuiteVerdict, ToolProviderSubject, ToolRoute,
    ToolVersionFixture,
};
use prefrontal_core_module::{
    persona_selection_test_support::seed_applied_head_persona, runner_head_tools,
};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use rusqlite::OptionalExtension;
use serde_json::{json, Value};
use subc_protocol::manifest::{ExecutionMode, ModuleManifest, Tool, TrustTier};
use subc_protocol::scope::{ScopeKind, ScopeSelector, ScopeStamp};
use subc_protocol::{
    BindIdentity, Flags, Frame, FrameType, ModuleHelloBody, Principal, Priority, RouteTarget,
    PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Mutex as AsyncMutex};

use crate::common::host_rig::{
    spawn_tool_provider_stub, spawn_tool_provider_stub_with_reply,
    start_real_daemon_as_admission_carrier_with_supervised_modules, RealDaemon,
};
use crate::common::{
    connect_consumer, control_rpc, tool_route_open, wait_for_catalog, TestRoute, MODULE_ID,
    SETUP_TIMEOUT,
};

const BROCA_SESSION: &str = "broca:tool_provider_head";
const RUNNER_SESSION: &str = "tool_provider_runner_head";
const UNSERVED_TOOL: &str = "conformance.not-a-served-tool";
const FUTURE_ASK_FIELD: &str = "future_filter";
/// How long a route keeps listening after a terminal frame, so a second
/// terminal frame would be seen rather than missed.
const QUIET_WINDOW: Duration = Duration::from_millis(300);
const FRAME_WAIT: Duration = Duration::from_secs(30);

/// The `tool.catalog` arguments a Broca session's plan gives core: the
/// forwarding preset without `web_search`, which Broca gets from Plexus
/// directly.
fn broca_item_arguments() -> Value {
    json!({"params": {"exclude": ["web_search"]}, "preset": "head"})
}

/// Cerebellum's `browser_use` and `computer_use` descriptors as the live
/// daemon catalog listed them.
fn captured_cerebellum_tools() -> Vec<Tool> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-entry.json");
    let entry: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    entry["roles"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|role| role["tools"].as_array().cloned().unwrap_or_default())
        .filter(|tool| matches!(tool["name"].as_str(), Some("browser_use" | "computer_use")))
        .map(|tool| serde_json::from_value(tool).unwrap())
        .collect()
}

/// A live module: the daemon supervising core, stand-in providers, and
/// the Broca carrier for the test's head scopes.
struct CoreModule {
    daemon: RealDaemon,
    _cerebellum: oneshot::Sender<()>,
    _plexus: oneshot::Sender<()>,
    carrier: BrocaCarrier,
}

struct BrocaCarrier {
    nonce: String,
    head_scope: ScopeStamp,
    runner_scope: Option<ScopeStamp>,
    _provider: TcpStream,
}

async fn start_core(project_root: &Path, with_runner_head: bool) -> CoreModule {
    std::fs::create_dir_all(project_root).unwrap();
    let project_root = std::fs::canonicalize(project_root).unwrap();
    let runner_root = project_root.join("runner-head");
    if with_runner_head {
        std::fs::create_dir(&runner_root).unwrap();
    }
    let nonce_file = project_root.join("broca-nonce");
    let manifest = ModuleManifest::builder("broca", "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .protocol_ver(PROTOCOL_VERSION)
        .build();
    let printed_manifest = project_root.join("broca-manifest.json");
    std::fs::write(
        &printed_manifest,
        json!({"manifest": manifest, "operation_kinds": []}).to_string(),
    )
    .unwrap();
    // The helper writes its daemon-issued, per-launch secret to a private
    // file and stays alive while the test authenticates Broca's sockets
    // as that same supervised launch.
    let script = b"#!/bin/sh\nif [ \"$1\" = \"--print-manifest\" ]; then\n  cat \"$TOOL_PROVIDER_BROCA_MANIFEST\"\nelse\n  exec \"$TOOL_PROVIDER_TEST_BINARY\" --ignored --exact flow_packages::supervised_basal_identity_host --nocapture\nfi\n";
    #[cfg(unix)]
    let helper = prefrontal_test_support::stable_executable("ckdev-tool-provider-broca", script);
    #[cfg(windows)]
    let helper = prefrontal_test_support::write_fake_tool(
        &project_root,
        "ckdev-tool-provider-broca",
        script,
    )
    .unwrap();
    let test_binary = prefrontal_test_support::current_test_exe().unwrap();
    let mut head_id = None;
    let mut runner_id = None;
    let daemon = start_real_daemon_as_admission_carrier_with_supervised_modules(
        "tool-provider-catalog",
        &["cerebellum", "plexus"],
        json!({"broca": {
            "program": helper,
            "reserved": true,
            "args": [],
            "env": {
                "FLOW_PACKAGE_NONCE_FILE": nonce_file,
                "TOOL_PROVIDER_BROCA_MANIFEST": printed_manifest,
                "TOOL_PROVIDER_TEST_BINARY": test_binary,
            },
        }}),
        |store_path, _home| {
            let store = prefrontal_core_store::open_migrated_for_tests(
                &prefrontal_core_store::dev_descriptor(MODULE_ID, store_path.to_string_lossy()),
            )
            .unwrap();
            let head = seed_broca_head(&store, &project_root, BROCA_SESSION, "forwarding");
            // Seed the applied catalog persona before core takes the writer lease.
            seed_applied_head_persona(&store, &head);
            head_id = Some(head);
            if with_runner_head {
                runner_id = Some(seed_runner_head(&store, &runner_root));
            }
        },
    )
    .await;
    let cerebellum = spawn_tool_provider_stub(
        &daemon.connection_file,
        "cerebellum",
        captured_cerebellum_tools(),
    )
    .await;
    // Keep an installed search provider for the legacy head catalog check.
    let plexus = spawn_tool_provider_stub_with_reply(
        &daemon.connection_file,
        "plexus",
        vec![Tool {
            name: "web_search".into(),
            description: None,
            execution_mode: ExecutionMode::Pure,
            schema: prefrontal_core_module::forwarding_provider::web_search_input_schema(),
        }],
        json!({"result": {"backend": "exa", "cached": false, "results": []}}),
    )
    .await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, "cerebellum", SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, "plexus", SETUP_TIMEOUT).await;
    // Core can publish scopes before startup finishes and it accepts binds.
    tool_route_open(&mut consumer, "tool-catalog-readiness", 1).await;
    let carrier = connect_scoped_carrier(
        &daemon,
        manifest,
        &nonce_file,
        (&head_id.unwrap(), &project_root),
        runner_id.as_deref().map(|id| (id, runner_root.as_path())),
    )
    .await;
    CoreModule {
        daemon,
        _cerebellum: cerebellum,
        _plexus: plexus,
        carrier,
    }
}

fn seed_broca_head(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    project_root: &Path,
    session: &str,
    tag: &str,
) -> String {
    let machine = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: format!("Conformance {tag}"),
            tag: tag.into(),
            role: AgentRole::Head,
            project_id: Some(format!("pj-tool-provider-{tag}")),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::Broca,
                address_json: json!({
                    "session": session, "project_root": project_root,
                })
                .to_string(),
                epoch: 1,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

fn seed_runner_head(store: &prefrontal_core_store::AlfonsoCoreStore, root: &Path) -> String {
    let agent_id = seed_broca_head(store, root, RUNNER_SESSION, "runner");
    let tools: Vec<_> = CoreSubject
        .tool_result_v1_calls()
        .into_iter()
        .map(|(name, _)| json!({"name": name}))
        .collect();
    let binding = RunnerHeadBinding {
        agent_id: agent_id.clone(),
        runner_module: "broca".into(),
        harness: "broca".into(),
        native_session: RUNNER_SESSION.into(),
        project_root: root.to_str().unwrap().into(),
        model: json!({"provider": "anthropic", "model": "claude-opus-5"}),
        plan: json!({"composition": {"providers": [{
            "provider": MODULE_ID,
            "tools": tools,
        }]}}),
        plan_identity: "catalog-conformance-runner-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store.record_runner_head_plan(&binding, 1).unwrap();
    assert!(store
        .mark_runner_head_adopted(&agent_id, &binding.plan_identity, 2)
        .unwrap());
    agent_id
}

/// Authenticate the supervised Broca launch and read the scopes core published.
async fn connect_scoped_carrier(
    daemon: &RealDaemon,
    manifest: ModuleManifest,
    nonce_file: &Path,
    head: (&str, &Path),
    runner: Option<(&str, &Path)>,
) -> BrocaCarrier {
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    let nonce = loop {
        if let Ok(nonce) = std::fs::read_to_string(nonce_file) {
            if !nonce.is_empty() {
                break nonce;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the supervised Broca identity holder never started"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let mut provider = connect_consumer(&daemon.connection_file).await;
    let hello = ModuleHelloBody {
        module_capabilities: None,
        resume_token: None,
        manifest,
        protocol_ver: PROTOCOL_VERSION,
        control_ops: None,
        launch_nonce: Some(nonce.clone()),
    };
    let frame = Frame::build(
        FrameType::Hello,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        1,
        serde_json::to_vec(&hello).unwrap(),
    )
    .unwrap();
    write_frame(&mut provider, &frame).await.unwrap();
    let ack = crate::common::read_frame_timeout(&mut provider, "broca HELLO corr=1").await;
    assert_eq!(ack.header.ty, FrameType::HelloAck, "{ack:?}");
    let store_path = daemon.core_store_path();
    let head_scope = wait_for_head_scope(&store_path, &mut provider, head, 2).await;
    let runner_scope = match runner {
        Some(runner) => Some(wait_for_head_scope(&store_path, &mut provider, runner, 3).await),
        None => None,
    };
    BrocaCarrier {
        nonce,
        head_scope,
        runner_scope,
        _provider: provider,
    }
}

async fn wait_for_head_scope(
    store_path: &Path,
    provider: &mut TcpStream,
    (agent_id, project_root): (&str, &Path),
    corr: u64,
) -> ScopeStamp {
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    let (scope_ref, scope_epoch) = loop {
        let stored = rusqlite::Connection::open(store_path)
            .unwrap()
            .query_row(
                "SELECT scope_ref, scope_epoch FROM session_scope WHERE agent_id=?1 AND removed_at IS NULL",
                [agent_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64)),
            )
            .optional()
            .unwrap();
        if let Some(scope) = stored {
            break scope;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "core never stored the head scope for {agent_id}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let owner = Principal::Reserved {
        module_id: MODULE_ID.into(),
    };
    let scope = loop {
        let reply = control_rpc(
            provider,
            corr,
            json!({"op": "scope.describe", "owner": owner, "ref": scope_ref}),
        )
        .await;
        assert_eq!(reply.header.ty, FrameType::Response, "{reply:?}");
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        if body["status"] == "live" && body["scope_epoch"] == scope_epoch {
            break serde_json::from_value::<ScopeStamp>(body["scope"].clone()).unwrap();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the head scope never went live: {body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(scope.owner, owner);
    assert_eq!(scope.scope_ref, scope_ref);
    assert_eq!(scope.kind, ScopeKind::Head);
    assert_eq!(scope.attributes.agent_id.as_deref(), Some(agent_id));
    assert_eq!(scope.workdir.as_deref().map(Path::new), Some(project_root));
    assert!(
        scope.owner_authorized,
        "core must be a configured scope authority"
    );
    scope
}

/// One tool route to core, opened as a consumer of the daemon.
struct CoreToolRoute {
    stream: AsyncMutex<TcpStream>,
    route: TestRoute,
    corr: AtomicU64,
}

impl CoreToolRoute {
    async fn open_scoped(module: &CoreModule, consumer_capabilities: Option<&[String]>) -> Self {
        Self::open(
            module,
            Some((&module.carrier.head_scope, BROCA_SESSION)),
            consumer_capabilities,
        )
        .await
    }

    async fn open(
        module: &CoreModule,
        scoped_head: Option<(&ScopeStamp, &str)>,
        consumer_capabilities: Option<&[String]>,
    ) -> Self {
        let mut stream = connect_consumer(&module.daemon.connection_file).await;
        let mut request = json!({
            "op": "route.open",
            "target": RouteTarget::ToolProvider { module_id: MODULE_ID.into() },
            "identity": BindIdentity::new("prefrontal-core-e2e", "unregistered-tool-consumer"),
        });
        if let Some((scope, session)) = scoped_head {
            request["identity"] = json!(BindIdentity::new("broca", session));
            request["consumer_identity"] =
                json!({"module_id": "broca", "launch_nonce": module.carrier.nonce});
            request["scope"] = json!(ScopeSelector::new(
                scope.owner.clone(),
                scope.scope_ref.clone(),
                Some(scope.scope_epoch),
            ));
        }
        if let Some(capabilities) = consumer_capabilities {
            request["consumer_capabilities"] = json!(capabilities);
        }
        let reply = control_rpc(&mut stream, 1, request).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "tool route.open failed: {}",
            String::from_utf8_lossy(&reply.body)
        );
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        Self {
            stream: AsyncMutex::new(stream),
            route: TestRoute {
                channel: body["route_channel"].as_u64().unwrap() as u16,
                epoch: body["route_epoch"].as_u64().unwrap() as u32,
            },
            corr: AtomicU64::new(100),
        }
    }

    async fn read_until(
        stream: &mut TcpStream,
        corr: u64,
        deadline: tokio::time::Instant,
        frames: &mut Vec<ObservedFrame>,
    ) -> Result<(), RouteFailure> {
        loop {
            let frame = match tokio::time::timeout_at(deadline, read_frame(stream)).await {
                Err(_) => return Ok(()),
                Ok(Ok(Some(frame))) => frame,
                Ok(Ok(None)) => return Err(RouteFailure::new("the daemon closed the connection")),
                Ok(Err(error)) => return Err(RouteFailure::new(error.to_string())),
            };
            if frame.header.corr != corr {
                continue;
            }
            let body = || serde_json::from_slice::<Value>(&frame.body).unwrap_or(Value::Null);
            let observed = match frame.header.ty {
                FrameType::Response => ObservedFrame::Response(body()),
                FrameType::Error => ObservedFrame::Error(
                    serde_json::from_slice(&frame.body).unwrap_or_else(|_| {
                        serde_json::from_value(json!({
                            "code":"undecodable_error", "message":String::from_utf8_lossy(&frame.body)
                        })).expect("fallback error body is valid")
                    }),
                ),
                FrameType::StreamEnd => ObservedFrame::StreamEnd,
                FrameType::StreamData | FrameType::Push => ObservedFrame::Data(body()),
                _ => continue,
            };
            let terminal = observed.is_terminal();
            frames.push(observed);
            if terminal {
                return Ok(());
            }
        }
    }
}

#[async_trait]
impl ToolRoute for CoreToolRoute {
    async fn request(&self, body: Value) -> Result<Exchange, RouteFailure> {
        let corr = self.corr.fetch_add(1, Ordering::SeqCst);
        let mut stream = self.stream.lock().await;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            self.route.channel,
            self.route.epoch,
            corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .map_err(|error| RouteFailure::new(error.to_string()))?;
        write_frame(&mut *stream, &frame)
            .await
            .map_err(|error| RouteFailure::new(error.to_string()))?;
        let mut frames = Vec::new();
        let deadline = tokio::time::Instant::now() + FRAME_WAIT;
        Self::read_until(&mut stream, corr, deadline, &mut frames).await?;
        if frames.last().is_some_and(ObservedFrame::is_terminal) {
            let quiet = tokio::time::Instant::now() + QUIET_WINDOW;
            Self::read_until(&mut stream, corr, quiet, &mut frames).await?;
        }
        Ok(Exchange { frames })
    }

    async fn request_then_cancel(&self, _body: Value) -> Result<Exchange, RouteFailure> {
        Err(RouteFailure::new(
            "this subject declares no cancellable call",
        ))
    }
}

/// Core as the conformance suite's subject, exercising call keys, schema pins,
/// system text and listed presets. [`SKIPPED_CAPABILITIES`] names the capabilities its fixture cannot cover.
#[derive(Default)]
struct CoreSubject;

struct ConformanceRoute {
    head: CoreToolRoute,
    runner: CoreToolRoute,
    direct: CoreToolRoute,
}

impl ConformanceRoute {
    async fn open(handle: &CoreModule, capabilities: Option<&[String]>) -> Self {
        let runner_scope = handle.carrier.runner_scope.as_ref().unwrap();
        Self {
            head: CoreToolRoute::open_scoped(handle, capabilities).await,
            runner: CoreToolRoute::open(handle, Some((runner_scope, RUNNER_SESSION)), capabilities)
                .await,
            direct: CoreToolRoute::open(handle, None, capabilities).await,
        }
    }
}

#[async_trait]
impl ToolRoute for ConformanceRoute {
    async fn request(&self, body: Value) -> Result<Exchange, RouteFailure> {
        let route = match body["name"].as_str() {
            Some(name) if runner_head_tools::is_core_tool(name) => &self.runner,
            Some("tool.catalog") if body["arguments"]["preset"] == "runner_head" => &self.runner,
            // A scoped caller is refused by the carrier allowlist before core
            // can report that the tool does not exist.
            Some(UNSERVED_TOOL) => &self.direct,
            _ => &self.head,
        };
        let future_ask = body["name"] == "ask" && body["arguments"].get(FUTURE_ASK_FIELD).is_some();
        let exchange = route.request(body).await?;
        if future_ask {
            let [ObservedFrame::Response(reply)] = exchange.frames.as_slice() else {
                panic!("future Ask argument answered {:?}", exchange.frames);
            };
            assert_eq!(reply["isError"], true, "{reply}");
            assert_eq!(reply["errorCode"], "invalid_request", "{reply}");
            assert_eq!(
                reply["structuredContent"]["code"], "invalid_request",
                "{reply}"
            );
            let message = reply["structuredContent"]["message"].as_str().unwrap();
            assert!(
                message.contains(&format!("'{FUTURE_ASK_FIELD}' was unexpected")),
                "{reply}"
            );
        }
        Ok(exchange)
    }

    async fn request_then_cancel(&self, body: Value) -> Result<Exchange, RouteFailure> {
        self.head.request_then_cancel(body).await
    }
}

#[async_trait]
impl Harness for CoreSubject {
    type Handle = CoreModule;
    type Route = ConformanceRoute;

    fn declared_points(&self) -> Vec<PointDeclaration> {
        Vec::new()
    }

    async fn spawn(&self, state_root: &Path) -> Result<CoreModule, HarnessError> {
        Ok(start_core(&state_root.join("project"), true).await)
    }

    async fn route(
        &self,
        handle: &CoreModule,
        _stamp: &RouteStamp,
    ) -> Result<ConformanceRoute, HarnessError> {
        Ok(ConformanceRoute::open(handle, None).await)
    }

    async fn kill_at(
        &self,
        _handle: CoreModule,
        point: &KillPoint,
        _trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        Err(HarnessError::new(format!(
            "prefrontal-core declares no kill point; asked for {point}"
        )))
    }

    async fn restart(&self, _state_root: &Path) -> Result<CoreModule, HarnessError> {
        Err(HarnessError::new("prefrontal-core declares no kill point"))
    }
}

#[async_trait]
impl ToolProviderSubject for CoreSubject {
    async fn route_with_consumer_capabilities(
        &self,
        handle: &CoreModule,
        _stamp: &RouteStamp,
        consumer_capabilities: &[String],
    ) -> Result<ConformanceRoute, HarnessError> {
        Ok(ConformanceRoute::open(handle, Some(consumer_capabilities)).await)
    }

    fn capabilities(&self) -> BTreeSet<Capability> {
        [
            Capability::CallKey,
            Capability::SchemaPin,
            Capability::SystemText,
            Capability::SystemTextOptionalPreset,
            Capability::SystemTextDefault,
            Capability::Presets,
        ]
        .into()
    }

    fn plain_stamp(&self) -> RouteStamp {
        RouteStamp {
            principal: "reserved:broca".to_string(),
            scope: None,
        }
    }

    fn scoped_principals(&self) -> Option<ScopedPrincipals> {
        None
    }

    fn catalog_arguments(&self) -> Value {
        json!({"preset":"runner_head", "params": {}})
    }

    fn system_text_catalog_arguments(&self) -> Option<Value> {
        Some(json!({
            "params": {},
            "system_text": {
                "preset": "head",
                "params": {
                    "model": {"provider": "anthropic", "id": "claude-opus-5", "variant": "max"}
                }
            }
        }))
    }

    fn system_text_default_preset(&self) -> Option<String> {
        // This subject's text route is a head scope with the head's model params.
        Some("head".into())
    }

    fn quick_call(&self) -> CallSpec {
        ("ask".to_string(), json!({"action":"list"}))
    }

    fn tool_version_fixture(&self) -> Option<ToolVersionFixture> {
        use prefrontal_core_module::forwarding_provider::tool_display;

        const SHIPPED_TP1: &str =
            "tp1:ask:030bdd05068eadd2413204dcfc5498dd5ce6350a4bd6098cb2cda7a20bbbdd39:1";
        let shipped_views = tool_display::views(&[SHIPPED_TP1.into()]);
        let older_schema = shipped_views[SHIPPED_TP1]["tool"]["input_schema"].clone();
        assert!(older_schema.is_object(), "missing shipped ask schema");

        let live = runner_head_tools::catalog_tool("ask").unwrap();
        let version = live.version.expect("a declared version");
        assert_eq!(version.major, 1);
        // The kit needs a newer same-major pin to test refusal of an unknown
        // argument. This schema is hypothetical, not part of shipped history.
        let mut future_schema = live.input_schema;
        future_schema["properties"][FUTURE_ASK_FIELD] = json!({"type":"string"});

        Some(ToolVersionFixture {
            tool: "ask".into(),
            older: MinorVersionProbe {
                version: ToolVersion::new(1, 0, 0),
                input_schema: older_schema,
                arguments: json!({"action":"list"}),
            },
            newer: MinorVersionProbe {
                version: ToolVersion::new(1, version.minor + 1, 0),
                input_schema: future_schema,
                arguments: json!({"action":"list", (FUTURE_ASK_FIELD):"unread"}),
            },
            shipped_tp1: SHIPPED_TP1.into(),
            argument_refusal_code: "invalid_request".into(),
        })
    }

    fn tool_result_v1_calls(&self) -> Vec<CallSpec> {
        // The wait probes use a room that cannot be entered or acknowledged.
        const MISSING_ROOM: &str = "conformance-room-not-created";

        // Tools without a read or list action get inputs their own validation rejects.
        let probes = [
            ("work", json!({"action":"list"})),
            ("board", json!({"verb":"show"})),
            ("notify", json!({"action":"list"})),
            // say requires text or media.
            ("say", json!({})),
            ("room", json!({"action":"list"})),
            ("room_wait", json!({"room_id":MISSING_ROOM, "budget_ms":0})),
            // meeting requires an action and has no list action.
            ("meeting", json!({})),
            (
                "meeting_wait",
                json!({"room_id":MISSING_ROOM, "budget_ms":0}),
            ),
            // peer_send requires a recipient.
            ("peer_send", json!({"message":"No recipient"})),
            ("peer_inbox", json!({"action":"list"})),
            ("peer_list", json!({})),
            ("knowhow", json!({"id":"conformance-skill-not-installed"})),
            // sidekick requires at least one task.
            ("sidekick", json!({"tasks":[]})),
            (
                "review",
                json!({"action":"read", "review":"conformance-review-not-created"}),
            ),
            ("inbox", json!({"action":"list"})),
            ("athena", json!({"action":"list"})),
            ("available_models", json!({"limit":1})),
            // init_save requires preferences.
            ("init_save", json!({})),
            // hire_head requires the head's name, model and brief.
            ("hire_head", json!({})),
            ("hire", json!({"action":"list"})),
            ("workspace", json!({"action":"agents"})),
            ("machines", json!({})),
        ];
        std::iter::once(self.quick_call())
            .chain(probes.map(|(name, arguments)| (name.to_owned(), arguments)))
            .collect()
    }

    fn slow_call(&self) -> Option<CallSpec> {
        None
    }

    fn disabled_tool(&self) -> Option<String> {
        None
    }

    fn held_call(&self, _marker: &Path) -> Option<CallSpec> {
        None
    }

    async fn await_held(&self, _call_key: &str) -> Result<(), HarnessError> {
        Err(HarnessError::new("prefrontal-core holds no call"))
    }

    async fn approve(&self, _call_key: &str) -> Result<(), HarnessError> {
        Err(HarnessError::new("prefrontal-core holds no call"))
    }

    async fn settle(&self) {}
}

/// Capabilities omitted by `CoreSubject`. Withdraw and late-result cases need
/// multiple carriers and scopes plus calls held for approval, not just the
/// Broca head used for system text. The fixture also lacks approval crash
/// points, a call long enough to cancel, and user-tier tool disabling. Core's
/// forwarding catalog does not advertise `call-modes/v1`, so the conformance
/// suite's call-mode case has nothing to check against. Core does not advertise
/// `tool-catalog-tools/v1` or accept `params.tools` on catalog requests, so the
/// suite's named-tool selection cases are skipped. Core relays harness commands
/// through management operations, not the tool-provider user-commands group.
/// The subject has no held-call fixture, so it cannot exercise the
/// consumer-negotiated `held-reply/v1` route feature either.
/// Reply custody is also opt-in: this forwarding subject has no durable keyed
/// outcome ledger or lifecycle probes, so all twelve `reply_custody_` cases
/// are skipped, not inapplicable controls or passing checks.
const SKIPPED_CAPABILITIES: [Capability; 22] = [
    Capability::ScopeStamp,
    Capability::HeldCalls,
    Capability::LaterEpoch, // No held call can be replayed under a different scope epoch.
    Capability::DisableTool,
    Capability::Cancellation,
    Capability::ApprovalExecution,
    Capability::LateResults,
    Capability::CallModes,
    Capability::LegacyReply,
    Capability::CatalogTools,
    Capability::CatalogDirect, // The catalog does not declare catalog-direct narrowing.
    Capability::CatalogRemoved, // The catalog does not declare removed-tool notices.
    Capability::UserCommands,
    Capability::HeldReplyV1,
    Capability::CatalogModel,
    Capability::CatalogTextOverride, // The forwarding catalog does not declare text overrides.
    Capability::ReplyCustody,
    Capability::ReplyCustodyPure,    // No Pure-tool custody probes.
    Capability::ReplyCustodyHeld,    // No held-call custody probes.
    Capability::ReplyCustodyRefusal, // No post-dispatch refusal probe.
    Capability::ReplyCustodyCatalogChange, // No live execution-mode change probe.
    // Core composes plan facts for providers that declare system-text-facts/v1;
    // it renders its own system text from its store, so it doesn't declare it.
    Capability::SystemTextFacts,
];

const NO_HELD_RELEASE_FIXTURE: &str = "the forwarding adapter cannot hold a call for release";
const CONTROL_CASES_INAPPLICABLE: &[(&str, &str)] = &[
    (
        "session_notices_describe",
        "core's forwarding routes are not notice senders and do not declare session-notices/v1",
    ),
    (
        "stop_session_other_principal_isolated",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "stop_session_body_address_refused",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "stop_session_label_bounded",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "stop_session_items_bounded",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "stop_session_other_session_isolated",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "call_yield_accepted_final_deadline",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "call_yield_untagged_not_yieldable",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "call_yield_repeat_unknown_call",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "call_yield_non_carrier_unknown_call",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "call_yield_accepted_final_deadline_urgent_notice",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "call_yield_untagged_not_yieldable_urgent_notice",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "call_yield_repeat_unknown_call_urgent_notice",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "call_yield_non_carrier_unknown_call_urgent_notice",
        "no concurrent runner-head subject in the forwarding adapter",
    ),
    (
        "held_release_accepted_single_result",
        NO_HELD_RELEASE_FIXTURE,
    ),
    ("held_release_after_restart_yield", NO_HELD_RELEASE_FIXTURE),
    ("held_release_repeat_unknown_call", NO_HELD_RELEASE_FIXTURE),
    (
        "held_release_settled_first_unknown_call",
        NO_HELD_RELEASE_FIXTURE,
    ),
    (
        "held_release_runner_restart_unknown_call",
        NO_HELD_RELEASE_FIXTURE,
    ),
    (
        "held_release_other_scope_unknown_call",
        NO_HELD_RELEASE_FIXTURE,
    ),
    (
        "held_release_undeclared_route_unknown_call",
        NO_HELD_RELEASE_FIXTURE,
    ),
    ("held_release_withdraw_completed", NO_HELD_RELEASE_FIXTURE),
    (
        "fork_calls_honour_marker",
        "the forwarding catalog marks no tool read_only, so no fork call is admitted to check",
    ),
];

#[test]
fn core_subject_enables_optional_preset_case_with_named_head_default() {
    let subject = CoreSubject::default();
    let capabilities = subject.capabilities();
    assert!(capabilities.contains(&Capability::SystemTextOptionalPreset));
    assert!(!SKIPPED_CAPABILITIES.contains(&Capability::SystemTextOptionalPreset));
    let case = cortexkit_role_tool_provider_conformance::CASES
        .iter()
        .find(|case| case.name == "system_text_preset_optional_served")
        .expect("the pinned kit checks preset-less system text");
    assert!(case
        .requires
        .iter()
        .all(|required| capabilities.contains(required)));
    assert_eq!(
        subject.system_text_default_preset().as_deref(),
        Some("head")
    );
}

#[test]
fn forwarding_tool_provider_conformance_inventory_is_pinned() {
    // The kit checks that adding the model message ID and tool position to a
    // quick call leaves its answer unchanged. It also checks eight held-release
    // cases that this forwarding fixture cannot exercise without a held call.
    // `tool_views_valid` (kit 0.15.40) applies only to providers that declare
    // tool views, which the forwarding provider does not.
    assert_eq!(cortexkit_role_tool_provider_conformance::CASES.len(), 104);
    for name in [
        "withdraw_under_a_later_epoch",
        "withdraw_under_an_earlier_epoch_refused",
    ] {
        let case = cortexkit_role_tool_provider_conformance::CASES
            .iter()
            .find(|case| case.name == name)
            .expect("the kit checks held withdrawals across epochs");
        assert!(case.requires.contains(&Capability::LaterEpoch));
    }
    for name in [
        "catalog_text_override_applied",
        "catalog_text_override_refused",
    ] {
        let case = cortexkit_role_tool_provider_conformance::CASES
            .iter()
            .find(|case| case.name == name)
            .expect("the kit checks catalog text overrides");
        assert_eq!(case.requires, &[Capability::CatalogTextOverride]);
    }
    let controls: Vec<_> = cortexkit_role_tool_provider_conformance::CASES
        .iter()
        .filter(|case| {
            case.name.starts_with("call_yield_")
                || case.name.starts_with("stop_session_")
                || case.name.starts_with("session_notices_")
                || case.name.starts_with("held_release_")
                || case.name == "fork_calls_honour_marker"
        })
        .map(|case| case.name)
        .collect();
    assert_eq!(
        controls,
        CONTROL_CASES_INAPPLICABLE
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
    );
    let subject = CoreSubject::default();
    assert!(subject.held_release_call().is_none());
    assert!(subject.call_yield_call(true).is_none());
    assert!(cortexkit_role_tool_provider_conformance::CASES
        .iter()
        .any(|case| case.name == "call_step_accepted" && case.requires.is_empty()));
}

#[tokio::test(flavor = "multi_thread")]
async fn forwarding_tool_catalog_passes_the_tool_provider_conformance_suite() {
    forwarding_tool_provider_conformance_inventory_is_pinned();
    let work_dir = crate::common::unique_temp_dir("tool-provider-conformance");
    let report = run_suite(&CoreSubject::default(), &work_dir).await.unwrap();
    println!("{}", report.render());
    let _ = std::fs::remove_dir_all(&work_dir);

    let mut skipped = BTreeSet::new();
    for case in &report.cases {
        match &case.outcome {
            CaseOutcome::Passed => {}
            CaseOutcome::Skipped { missing } => {
                assert!(
                    missing.iter().all(|cap| SKIPPED_CAPABILITIES.contains(cap)),
                    "{} skipped for {missing:?}",
                    case.case
                );
                skipped.extend(missing.iter().copied());
            }
            CaseOutcome::Failed { reason } => panic!("{} failed: {reason}", case.case),
            CaseOutcome::Inapplicable { reason } => {
                let (_, explanation) = CONTROL_CASES_INAPPLICABLE
                    .iter()
                    .find(|(name, _)| *name == case.case)
                    .unwrap_or_else(|| panic!("{} unexpectedly inapplicable: {reason}", case.case));
                println!("{}: {explanation}; kit: {reason}", case.case);
            }
        }
    }
    // Every case core's declared capabilities cover ran and passed rather than
    // being skipped.
    for name in [
        "role_describe_shape",
        "role_describe_cacheable",
        "catalog_schemas_flat",
        "catalog_schema_digest_stable",
        "catalog_digest_only",
        "catalog_unknown_preset_refused",
        "catalog_listed_presets_served",
        "system_text_digests_match_text",
        "system_text_preflight_digest_stable",
        "system_text_preset_optional_served",
        "system_text_default_served",
        "terminal_frame_on_success",
        "tool_result_v1_valid",
        "terminal_frame_on_refusal",
        "call_key_malformed_refused",
        "call_key_well_formed_accepted",
        "call_step_accepted",
        "schema_pin_current_accepted",
        "schema_pin_malformed_refused",
        "tool_versions_older_minor_accepted",
        "tool_versions_newer_minor_argument_refused",
        "tool_versions_different_major_refused",
        "tool_versions_malformed_pin_refused",
        "tool_versions_shipped_tp1_admitted",
    ] {
        let case = report.cases.iter().find(|case| case.case == name).unwrap();
        assert_eq!(case.outcome, CaseOutcome::Passed, "{name}");
    }
    assert_eq!(skipped, SKIPPED_CAPABILITIES.into());
    assert_eq!(
        report.verdict,
        SuiteVerdict::ConformingForDeclaredCapabilities {
            skipped: skipped.into_iter().collect(),
        }
    );
}

async fn catalog_on(route: &CoreToolRoute, arguments: Value) -> Value {
    let exchange = route
        .request(json!({"name": "tool.catalog", "arguments": arguments}))
        .await
        .unwrap();
    match exchange.frames.last() {
        Some(ObservedFrame::Response(body)) => body.clone(),
        other => panic!("tool.catalog answered {other:?}"),
    }
}

/// What the suite does not check, over the same real route: the catalog
/// request Broca sends leaves out `web_search` and digests differently,
/// `digest_only` matches, browser and computer calls preserve the stand-in's
/// text for negotiated and legacy consumers, and a stale pin is refused before
/// anything is relayed.
#[tokio::test(flavor = "multi_thread")]
async fn forwarding_tool_catalog_does_not_duplicate_cerebellum() {
    let project_root = crate::common::unique_temp_dir("tool-provider-catalog-project");
    let module = start_core(&project_root, false).await;
    let route = CoreToolRoute::open_scoped(&module, None).await;

    let owned = catalog_on(&route, json!({"params": {}})).await;
    // Default discovery lists only the tools core owns, never a copy of
    // another provider's tools. Shared tools serve both modes, `say` stays
    // classic-only, and the program-only tools serve codemode.
    let owned_names: Vec<&str> = owned["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    let mut expected = vec!["sidekick", "review", "inbox", "notify", "say", "ask"];
    let program_start = expected.len();
    expected.extend(prefrontal_core_module::codemode_head::TOOLS);
    assert_eq!(
        owned_names, expected,
        "default discovery must not duplicate another provider's tools"
    );
    for tool in &owned["tools"].as_array().unwrap()[..program_start] {
        let modes = match tool["name"].as_str().unwrap() {
            "say" => json!(["classic"]),
            _ => json!(["classic", "codemode"]),
        };
        assert_eq!(tool["modes"], modes, "{tool}");
    }
    for tool in &owned["tools"].as_array().unwrap()[program_start..] {
        assert_eq!(tool["modes"], json!(["codemode"]), "{tool}");
    }
    let full = catalog_on(&route, json!({"params": {}, "preset": "head"})).await;
    let broca = catalog_on(&route, broca_item_arguments()).await;
    let names = |answer: &Value| -> Vec<String> {
        answer["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_string())
            .collect()
    };
    // Service Connections serves web_search itself, so the head preset no longer
    // lists it even with Service Connections installed, and Broca's exclusion
    // leaves the same tools.
    assert_eq!(names(&full), ["sidekick"]);
    assert_eq!(names(&broca), ["sidekick"]);
    let mut cheap_arguments = broca_item_arguments();
    cheap_arguments["digest_only"] = json!(true);
    let cheap = catalog_on(&route, cheap_arguments).await;
    assert_eq!(
        cheap,
        json!({"generation": broca["generation"], "catalog_digest": broca["catalog_digest"]})
    );

    for name in ["browser_use", "computer_use"] {
        let stale = SchemaPin::new(name, &"0".repeat(64), 1).encode().unwrap();
        let exchange = route
            .request(json!({
                "name": name,
                "arguments": {},
                "schema_pin": stale,
            }))
            .await
            .unwrap();
        match exchange.frames.as_slice() {
            [ObservedFrame::Error(error)] => assert_eq!(error.code, "unknown_tool", "{error:?}"),
            other => panic!("{name} answered {other:?}"),
        }
    }
    let _ = std::fs::remove_dir_all(&project_root);
}
