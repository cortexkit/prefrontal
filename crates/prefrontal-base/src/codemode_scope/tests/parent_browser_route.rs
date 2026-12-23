//! The codemode route keeper reuses a head's existing route to a provider in
//! its core-served catalog. A provider absent from that catalog does not get
//! an extra route from core. A scripted daemon records each route and request.

use super::*;
use crate::flow_relay::test_support::read_frame;
use crate::head_tools::{CallFailure, HeadTools, Port, RouteLease, RunParentRoutes, SubcPort};
use crate::BoxFuture;
use prefrontal_core_store::relay_record::RelayContext;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, write_frame};

const BROWSER: &str = "cerebellum";
const OTHER: &str = "alternate-provider";
const ROOT: &str = PROJECT_ROOT;

/// One `route.open` the daemon answered.
#[derive(Clone, Debug)]
struct Opened {
    connection: usize,
    harness: String,
    session: String,
    module: String,
    channel: u16,
    scope: Value,
    capabilities: Value,
}

#[derive(Default)]
struct Seen {
    connections: AtomicUsize,
    opened: Mutex<Vec<Opened>>,
    /// Every tool request: its connection, route channel and tool name.
    requests: Mutex<Vec<(usize, u16, String)>>,
    /// Every other frame a consumer sent: a route close, a goodbye.
    other: Mutex<Vec<(usize, u16, String)>>,
}

impl Seen {
    fn opened(&self, module: &str) -> Vec<Opened> {
        self.opened
            .lock()
            .unwrap()
            .iter()
            .filter(|open| open.session == "ses_head" && open.module == module)
            .cloned()
            .collect()
    }
}

fn respond(frame: &Frame, body: &Value) -> Frame {
    Frame::build(
        FrameType::Response,
        Flags::new(false, Priority::Passive, false),
        frame.header.channel,
        frame.header.epoch,
        frame.header.corr,
        serde_json::to_vec(body).unwrap(),
    )
    .unwrap()
}

async fn serve_connection(
    mut stream: tokio::net::TcpStream,
    connection: usize,
    seen: Arc<Seen>,
    channels: Arc<AtomicUsize>,
) {
    if authenticate_server(
        &mut stream,
        &[7; 32],
        &[0; 16],
        "test",
        Duration::from_secs(5),
    )
    .await
    .is_err()
    {
        return;
    }
    while let Ok(Some(frame)) = read_frame(&mut stream).await {
        if frame.header.ty != FrameType::Request {
            seen.other.lock().unwrap().push((
                connection,
                frame.header.channel,
                format!("{:?}", frame.header.ty),
            ));
            continue;
        }
        let body: Value = serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
        let response = if frame.header.channel == 0 {
            match body["op"].as_str() {
                Some("catalog.list") => {
                    let mut module: Value = serde_json::from_str(include_str!(
                        "../../../../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-entry.json"
                    ))
                    .unwrap();
                    module["capabilities"]["provides"] =
                        json!(["cerebellum-scope-admission/v1", "late-results/v1"]);
                    json!({"op":"catalog.list","generation":1,"subc_ops":["catalog.list"],"modules":[module]})
                }
                Some("route.open") => {
                    let channel = 6 + u16::try_from(channels.fetch_add(1, Ordering::SeqCst))
                        .expect("few routes");
                    seen.opened.lock().unwrap().push(Opened {
                        connection,
                        harness: body["identity"]["harness"].as_str().unwrap().to_owned(),
                        session: body["identity"]["session"].as_str().unwrap().to_owned(),
                        module: body["target"]["module_id"].as_str().unwrap().to_owned(),
                        channel,
                        scope: body["scope"].clone(),
                        capabilities: body["consumer_capabilities"].clone(),
                    });
                    json!({"op":"route.open","route_channel":channel,"route_epoch":3})
                }
                op => {
                    let op = op.unwrap_or("?").to_owned();
                    seen.other.lock().unwrap().push((connection, 0, op.clone()));
                    json!({ "op": op })
                }
            }
        } else {
            seen.requests.lock().unwrap().push((
                connection,
                frame.header.channel,
                body["name"].as_str().unwrap_or("?").to_owned(),
            ));
            json!({"content":[{"type":"text","text":"ok"}]})
        };
        if write_frame(&mut stream, &respond(&frame, &response))
            .await
            .is_err()
        {
            return;
        }
    }
}

/// The head relay's port: real routes through [`SubcPort`], and a scripted
/// head tool catalog that serves the generic desktop capabilities only when
/// `browser_tagged` is set.
struct DaemonPort {
    transport: SubcPort,
    browser_tagged: bool,
}

impl Port for DaemonPort {
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a std::path::Path,
        request: Value,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.catalog(module, root, request)
    }
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a std::path::Path,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.describe(module, root)
    }
    fn ensure_head_route<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        self.transport.ensure_head_route(module, context)
    }
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async {
            Ok([BROWSER, OTHER]
                .map(|id| json!({"module_id":id,"capabilities":{"provides":[cortexkit_role_tool_provider::PROVIDES]}}))
                .to_vec())
        })
    }
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a std::path::Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        let tools = if module == BROWSER {
            let tag = if self.browser_tagged {
                "browser.use/v1"
            } else {
                "cerebellum:browser.use/v1"
            };
            let mut tools = vec![
                json!({"name":"browser_use","description":"Browser","input_schema":{"type":"object"},"capabilities":[tag]}),
            ];
            if self.browser_tagged {
                tools.push(json!({"name":"computer_use","description":"Computer","input_schema":{"type":"object"},"capabilities":["computer.use/v1"]}));
            }
            tools
        } else {
            vec![
                json!({"name":"flow","description":"Flow","input_schema":{"type":"object"},"capabilities":["basal:flow.manage/v1"]}),
            ]
        };
        Box::pin(async move { Ok(json!({ "tools": tools })) })
    }
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a std::path::Path,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async { Err("no role.describe".into()) })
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
    fn call_projected<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        self.transport.call_projected(module, context, frame, sent)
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
}

/// The run-scope catalog port: Cerebellum's codemode tools and one other
/// run provider, with the parent routes held by a real [`HeadTools`]. It
/// keeps a copy of the last hold so a test can run one keeper re-check.
struct RunPort {
    tools: Arc<HeadTools>,
    held: Mutex<Option<RunParentRoutes>>,
}

#[async_trait]
impl FlowCatalogPort for RunPort {
    async fn run_catalog(
        &self,
        _root: Option<&std::path::Path>,
        scope: &crate::flow_relay::HeadScope,
    ) -> Result<Vec<Value>, String> {
        assert_ne!(scope.session_id, "preflight");
        self.flow_catalog().await
    }
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        Ok(vec![
            json!({"module_id":BROWSER,"capabilities":{"provides":["call-modes/v1"]},"roles":[{"role":"tool_provider","tools":[
                {"name":"browser_use","modes":["classic","codemode"]},{"name":"computer_use","modes":["codemode"]}]}]}),
            json!({"module_id":OTHER,"capabilities":{"provides":[CAPABILITY]},"roles":[{"role":"tool_provider","tools":[{"name":"flow"}]}]}),
        ])
    }
    async fn hold_run_parent_routes(&self, hold: RunParentRoutes) {
        *self.held.lock().unwrap() = Some(RunParentRoutes {
            run_id: hold.run_id.clone(),
            context: hold.context.clone(),
            providers: hold.providers.clone(),
            expires_in: hold.expires_in,
        });
        self.tools.hold_run_parent_routes(hold).await
    }
    fn release_run_parent_routes(&self, run_id: &str) {
        self.tools.release_run_parent_routes(run_id)
    }
}

struct Daemon {
    f: Fixture,
    seen: Arc<Seen>,
    run: RunPort,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Daemon {
    async fn start(browser_tagged: bool) -> Self {
        let f = Fixture::new();
        let path = f.path.with_file_name("subc.json");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        std::fs::write(&path, serde_json::to_vec(&json!({
            "schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":vec![7_u8; 32],"daemon_id":vec![0_u8; 16],"pid":std::process::id(),"daemon_ver":"0.46.0"
        })).unwrap()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let seen = Arc::new(Seen::default());
        let server = {
            let seen = seen.clone();
            tokio::spawn(async move {
                let channels = Arc::new(AtomicUsize::new(0));
                while let Ok((stream, _)) = listener.accept().await {
                    let connection = seen.connections.fetch_add(1, Ordering::SeqCst) + 1;
                    tokio::spawn(serve_connection(
                        stream,
                        connection,
                        seen.clone(),
                        channels.clone(),
                    ));
                }
            })
        };
        let port = Arc::new(DaemonPort {
            transport: SubcPort::new(path).with_launch_nonce("test-nonce"),
            browser_tagged,
        });
        let tools = Arc::new(HeadTools::with_port(f.store.clone(), port));
        Self {
            f,
            seen,
            run: RunPort {
                tools,
                held: Mutex::new(None),
            },
            server,
        }
    }

    async fn open_run(&self) {
        let reply = self.f.open_on(&self.run, self.f.request()).await.unwrap();
        assert!(reply["scope"]["ref"].is_string(), "{reply}");
    }

    /// One pass of the run's keeper, as it re-ensures every 15 s; returns
    /// the providers it holds a route to.
    async fn recheck(&self) -> Vec<String> {
        let hold = self
            .run
            .held
            .lock()
            .unwrap()
            .take()
            .expect("the run was held");
        let held = self
            .run
            .tools
            .recheck_run_parent_routes_for_test(&hold)
            .await;
        *self.run.held.lock().unwrap() = Some(hold);
        held
    }

    async fn head_call(&self) {
        let catalog = self
            .run
            .tools
            .tools(std::path::Path::new(ROOT), &Value::Null)
            .await
            .unwrap();
        let answer = self.run.tools.serve(None,
            &json!({"name":"browser_use","snapshot":catalog["snapshot"],"callerSession":"ses_head","callerDirectory":ROOT,"arguments":{"action":"status"}}),
            self.f.store.as_ref(),
        ).await.unwrap();
        assert_eq!(answer["outcome"], "reply", "{answer}");
    }

    fn parent_scope(&self) -> Value {
        json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":self.f.scope.scope_ref,"scope_epoch":self.f.scope.scope_epoch})
    }

    /// Exactly one Cerebellum route was opened for the head, under the run's
    /// parent scope, and every head call and keeper pass used it.
    fn one_browser_route(&self) -> Opened {
        let opened = self.seen.opened(BROWSER);
        assert_eq!(
            opened.len(),
            1,
            "one Cerebellum route for the head: {opened:?}"
        );
        assert_eq!(opened[0].scope, self.parent_scope());
        opened[0].clone()
    }
}

async fn wait_for_close_frames() {
    // Closing a route is a frame the client writes in the background; give
    // a wrongly closed route the time to show up before asserting none did.
    tokio::time::sleep(Duration::from_millis(200)).await;
}

#[tokio::test]
async fn broca_head_forwarded_computer_use_declares_tool_result_v1() {
    let mut d = Daemon::start(true).await;
    d.f.sql(&format!(
        "UPDATE agent SET residence_harness='broca', residence_address_json='{}' WHERE agent_id='agent_head'",
        json!({"session":"ses_head","project_root":ROOT}),
    ));
    let store = &d.f.store;
    store
        .register_head_session_scope("agent_head", NOW)
        .unwrap();
    d.f.scope = store
        .session_scope_for_agent("agent_head")
        .unwrap()
        .unwrap();
    let scope = subc_protocol::scope::ScopeStamp::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        d.f.scope.scope_ref.clone(),
        d.f.scope.scope_epoch,
        subc_protocol::scope::ScopeKind::Head,
    );
    let catalog = d
        .run
        .tools
        .tools(std::path::Path::new(ROOT), &Value::Null)
        .await
        .unwrap();
    let answer = d
        .run
        .tools
        .serve(
            Some(&scope),
            &json!({"name":"computer_use","snapshot":catalog["snapshot"],"callerSession":"ses_head","callerDirectory":ROOT,"arguments":{"action":"list_apps"}}),
            store.as_ref(),
        )
        .await
        .unwrap();
    assert_eq!(answer["outcome"], "reply", "{answer}");
    let route = d.one_browser_route();
    assert_eq!(route.harness, "runner");
    assert_eq!(
        route.capabilities,
        json!(["held-reply/v1", "tool-result/v1"])
    );
    assert_eq!(
        *d.seen.requests.lock().unwrap(),
        [(route.connection, route.channel, "computer_use".to_owned())]
    );
}

#[tokio::test]
async fn a_catalog_served_head_shares_one_route_when_the_run_comes_first() {
    let d = Daemon::start(true).await;
    d.open_run().await;
    d.head_call().await;
    let route = d.one_browser_route();
    // The provider.tool_call route: the head relay's projected route.
    assert_eq!(
        route.capabilities,
        json!(["held-reply/v1", "tool-result/v1"])
    );
    assert_eq!(
        *d.seen.requests.lock().unwrap(),
        [(route.connection, route.channel, "browser_use".to_owned())]
    );
}

#[tokio::test]
async fn a_catalog_served_head_shares_one_route_when_the_head_calls_first() {
    let d = Daemon::start(true).await;
    d.head_call().await;
    d.open_run().await;
    let route = d.one_browser_route();
    assert_eq!(
        route.capabilities,
        json!(["held-reply/v1", "tool-result/v1"])
    );
    assert_eq!(d.recheck().await, [OTHER, BROWSER]);
    d.head_call().await;
    assert_eq!(d.seen.opened(BROWSER).len(), 1, "the re-check reused it");
}

#[tokio::test]
async fn a_direct_provider_gets_no_core_parent_route() {
    let d = Daemon::start(false).await;
    d.open_run().await;
    assert_eq!(d.recheck().await, [OTHER]);
    assert!(d.seen.opened(BROWSER).is_empty());
    let other = d.seen.opened(OTHER);
    assert_eq!(other.len(), 1, "{other:?}");
    assert_eq!(other[0].scope, d.parent_scope());
    assert_eq!(
        other[0].capabilities,
        json!(["held-reply/v1", "tool-result/v1"])
    );
}

#[tokio::test]
async fn ending_the_run_leaves_the_heads_browser_route_open() {
    {
        let d = Daemon::start(true).await;
        d.open_run().await;
        d.head_call().await;
        let route = d.one_browser_route();
        d.f.close_on(&d.run).await.unwrap();
        wait_for_close_frames().await;
        let other = d.seen.other.lock().unwrap().clone();
        assert!(
            other
                .iter()
                .all(|(connection, channel, _)| *connection != route.connection
                    || (*channel != 0 && *channel != route.channel)),
            "nothing closed the head's route: {other:?}"
        );
        d.head_call().await;
        assert_eq!(d.one_browser_route().channel, route.channel);
    }
}
