//! The head relay's one shared subc connection, seen through a real client
//! against a scripted daemon: a provider's refusal on one head's call leaves
//! the connection and every other head's routes open, and only an untyped
//! failure (here a lost connection) makes later calls connect again. Each
//! route the relay opens or stops using logs one line, never one per call.

use crate::catalog_follower::CatalogConsumer;
use crate::flow_reconcile::FlowCatalogSource;
use crate::head_tools::CallFailure;
use crate::head_tools::Port;
use crate::head_tools::RouteLease;
use crate::head_tools::SubcPort;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::relay_record::RelayContext;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use subc_protocol::ErrorBody;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};

/// A provider that refuses every route open with a non-retryable code.
const REFUSING: &str = "refusing";
/// A provider whose route open makes the daemon drop the whole connection.
const DROPPING: &str = "dropping";
/// A provider whose route open makes the daemon first close every route it
/// opened earlier on the same connection, as subc does when it ends a route.
const CLOSING: &str = "closing";
/// A provider whose tool requests make the daemon drop the whole connection
/// while the call waits for its answer.
const HANGING_UP: &str = "hanging_up";
const SERVING: &str = "cerebellum";

/// One `route.open` the daemon answered with a route.
#[derive(Clone, Debug, PartialEq)]
struct Opened {
    connection: usize,
    session: String,
    module: String,
    channel: u16,
    role_versions: Value,
    scope: Value,
}

#[derive(Default)]
struct Seen {
    connections: AtomicUsize,
    catalog_reads: AtomicUsize,
    catalog_watches: AtomicUsize,
    catalog_response: Mutex<Option<Value>>,
    catalog_pushers: Mutex<Vec<tokio::sync::mpsc::UnboundedSender<u64>>>,
    opened: Mutex<Vec<Opened>>,
    /// The connection and route channel of every tool request.
    requests: Mutex<Vec<(usize, u16)>>,
}

impl Seen {
    fn opened(&self, session: &str, module: &str) -> Vec<Opened> {
        self.opened
            .lock()
            .unwrap()
            .iter()
            .filter(|open| open.session == session && open.module == module)
            .cloned()
            .collect()
    }
}

struct Daemon {
    port: SubcPort,
    seen: Arc<Seen>,
    server: tokio::task::JoinHandle<()>,
    _scratch: tempfile::TempDir,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn respond(frame: &Frame, ty: FrameType, body: &impl serde::Serialize) -> Frame {
    Frame::build(
        ty,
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
    let key = [7_u8; 32];
    let daemon = [0_u8; 16];
    if authenticate_server(&mut stream, &key, &daemon, "test", Duration::from_secs(5))
        .await
        .is_err()
    {
        // A dropped consumer may abandon its background reconnect mid-handshake.
        return;
    }
    let (mut reader, writer) = stream.into_split();
    let writer = Arc::new(tokio::sync::Mutex::new(writer));
    // The route channels this connection opened that are still open, and the
    // provider each one reaches.
    let mut routes = Vec::new();
    let mut providers = BTreeMap::new();
    while let Ok(Some(frame)) = read_frame(&mut reader).await {
        if let Some(refusal) = crate::flow_relay::test_support::advisory_probe_refusal(&frame) {
            if write_frame(&mut *writer.lock().await, &refusal)
                .await
                .is_err()
            {
                return;
            }
            continue;
        }
        if frame.header.ty != FrameType::Request {
            continue;
        }
        let response = if frame.header.channel == 0 {
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            if matches!(body["op"].as_str(), Some("catalog.list" | "catalog.watch")) {
                let catalog = if body["op"] == "catalog.list" {
                    seen.catalog_reads.fetch_add(1, Ordering::SeqCst);
                    seen.catalog_response.lock().unwrap().clone().unwrap_or_else(|| json!({"op":"catalog.list","generation":1,"modules":[],"subc_ops":["catalog.list","catalog.watch"]}))
                } else {
                    seen.catalog_watches.fetch_add(1, Ordering::SeqCst);
                    json!({"op":"catalog.watch","generation":1})
                };
                let ty = if body["op"] == "catalog.watch" {
                    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
                    seen.catalog_pushers.lock().unwrap().push(send);
                    let writer = Arc::clone(&writer);
                    let request = frame.clone();
                    tokio::spawn(async move {
                        while let Some(generation) = receive.recv().await {
                            let response = respond(
                                &request,
                                FrameType::StreamData,
                                &json!({"op":"catalog.watch","generation":generation}),
                            );
                            if write_frame(&mut *writer.lock().await, &response)
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    });
                    FrameType::StreamData
                } else {
                    FrameType::Response
                };
                if write_frame(&mut *writer.lock().await, &respond(&frame, ty, &catalog))
                    .await
                    .is_err()
                {
                    return;
                }
                continue;
            }
            assert_eq!(body["op"], "route.open");
            let module = body["target"]["module_id"].as_str().unwrap().to_owned();
            match module.as_str() {
                REFUSING => respond(
                    &frame,
                    FrameType::Error,
                    &ErrorBody::new("head_bind_refused", "the provider refused this head"),
                ),
                DROPPING => return,
                _ => {
                    if module == CLOSING {
                        for channel in std::mem::take(&mut routes) {
                            let goodbye = Frame::build(
                                FrameType::Goodbye,
                                Flags::new(false, Priority::Passive, false),
                                channel,
                                3,
                                0,
                                Vec::new(),
                            )
                            .unwrap();
                            if write_frame(&mut *writer.lock().await, &goodbye)
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                    let channel = 6 + u16::try_from(channels.fetch_add(1, Ordering::SeqCst))
                        .expect("few routes");
                    routes.push(channel);
                    providers.insert(channel, module.clone());
                    seen.opened.lock().unwrap().push(Opened {
                        connection,
                        session: body["identity"]["session"].as_str().unwrap().to_owned(),
                        module,
                        channel,
                        role_versions: body["role_versions"].clone(),
                        scope: body["scope"].clone(),
                    });
                    respond(
                        &frame,
                        FrameType::Response,
                        &json!({"op":"route.open","route_channel":channel,"route_epoch":3}),
                    )
                }
            }
        } else {
            if providers.get(&frame.header.channel).map(String::as_str) == Some(HANGING_UP) {
                return;
            }
            seen.requests
                .lock()
                .unwrap()
                .push((connection, frame.header.channel));
            let answer = if providers.get(&frame.header.channel).map(String::as_str)
                == Some("plexus")
                && serde_json::from_slice::<Value>(&frame.body).unwrap()["name"] == "tool.catalog"
            {
                json!({"tools":[{"name":"notion_find_page","modes":["codemode"]}]})
            } else {
                json!({"content":[{"type":"text","text":"ok"}]})
            };
            respond(&frame, FrameType::Response, &answer)
        };
        if write_frame(&mut *writer.lock().await, &response)
            .await
            .is_err()
        {
            return;
        }
    }
}

impl Daemon {
    async fn start() -> Self {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let path = scratch.path().join("subc.json");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (key, daemon_id) = ([7_u8; 32].to_vec(), [0_u8; 16].to_vec());
        std::fs::write(&path, serde_json::to_vec(&json!({
            "schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":key,"daemon_id":daemon_id,"pid":std::process::id(),"daemon_ver":"0.46.0"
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
        Self {
            port: SubcPort::new(path).with_launch_nonce("test-nonce"),
            seen,
            server,
            _scratch: scratch,
        }
    }

    /// A head's direct provider call, as `provider.tool_call` makes it.
    async fn call(&self, context: &RelayContext, module: &str) -> Result<Value, String> {
        let sent = AtomicBool::new(false);
        let frame =
            serde_json::to_vec(&json!({"name":"browser_use","arguments":{"action":"status"}}))
                .unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            self.port.call_projected(module, context, frame, &sent),
        )
        .await
        .expect("a head call must terminate")
        .map_err(|failure| match failure {
            CallFailure::NotSent(message) => format!("not sent: {message}"),
            CallFailure::Unknown(message) => format!("unknown: {message}"),
        })
    }

    /// The consumer the next head call will use, if one is connected.
    async fn current(&self) -> Option<Arc<CatalogConsumer>> {
        self.port.consumer_slot().lock().await.clone()
    }

    /// The route lines the relay logged so far.
    fn logged(&self) -> Vec<String> {
        self.port.route_log.lines.lock().unwrap().clone()
    }
}

fn opened_line(session: &str, module: &str, channel: u16) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] INFO: head relay route opened session={session} provider={module} channel={channel}"
    )
}

fn closed_line(session: &str, module: &str, channel: u16, reason: &str) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] INFO: head relay route closed session={session} provider={module} channel={channel} reason={reason}"
    )
}

/// A head's relay context under its own live head scope.
fn head(session: &str, scope_ref: &str) -> RelayContext {
    RelayContext {
        session: session.into(),
        harness: "opencode".into(),
        project_root: prefrontal_test_support::test_absolute_path!("/project").into(),
        project_id: None,
        facts: Value::Null,
        scope: Some(json!({
            "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
            "ref":scope_ref,"scope_epoch":1,"kind":"head",
        })),
        origin: None,
    }
}

fn plex() -> RelayContext {
    head("ses_plex", "0123456789abcdef0123456789abcdef")
}

fn other() -> RelayContext {
    head("ses_other", "fedcba9876543210fedcba9876543210")
}

fn lease_consumer(lease: RouteLease) -> Arc<CatalogConsumer> {
    *lease
        .downcast::<Arc<CatalogConsumer>>()
        .expect("a head route lease holds the shared consumer")
}

#[tokio::test]
async fn plexus_plugin_program_catalog_route_selects_the_fonsos_agent_stamped_scope() {
    let daemon = Daemon::start().await;
    let store = crate::test_support::head_tools::fixture_store();
    let row = store.list_live_session_scopes().unwrap().pop().unwrap();
    let agent = row.agent_id.as_deref().unwrap();
    let record = crate::scope_owner::scope_record(&row, PREFRONTAL_MODULE_ID);
    let (harness, session) = row
        .bound_session
        .as_deref()
        .unwrap()
        .split_once(':')
        .unwrap();
    assert_eq!(record.attributes.agent_id.as_deref(), Some(agent));
    let scope = crate::flow_relay::HeadScope {
        agent_id: agent.into(),
        session_id: session.into(),
        harness: harness.into(),
        scope_ref: row.scope_ref.clone(),
        scope_epoch: row.scope_epoch,
        attributes: record.attributes,
    };
    let root = std::path::Path::new(prefrontal_test_support::test_absolute_path!("/project"));
    let response = daemon
        .port
        .scoped_run_catalog(
            "plexus",
            root,
            json!({"preset":"head","params":{"tools":["plugin:cortexkit.notion/v1"]}}),
            &scope,
        )
        .await
        .unwrap();
    assert_eq!(response["tools"][0]["modes"], json!(["codemode"]));
    let opened = daemon.seen.opened(session, "plexus");
    assert_eq!(opened.len(), 1);
    assert_eq!(
        opened[0].scope,
        json!({
            "owner":{"kind":"reserved","module_id":PREFRONTAL_MODULE_ID},
            "ref":row.scope_ref,"scope_epoch":row.scope_epoch,
        })
    );
    assert_eq!(
        *daemon.seen.requests.lock().unwrap(),
        [(opened[0].connection, opened[0].channel)]
    );
}

#[tokio::test]
async fn catalog_requests_initialize_and_share_the_head_route_consumer_and_snapshot() {
    let daemon = Daemon::start().await;
    assert!(daemon.current().await.is_none());
    assert!(daemon.port.modules().await.unwrap().is_empty());
    let consumer = daemon.current().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !consumer.catalog_watch_open() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let reads = daemon.seen.catalog_reads.load(Ordering::SeqCst);
    assert_eq!(
        reads, 1,
        "the startup snapshot already covers the first generation"
    );
    for _ in 0..50 {
        assert!(daemon.port.modules().await.unwrap().is_empty());
    }
    assert_eq!(daemon.seen.catalog_reads.load(Ordering::SeqCst), reads);
    let lease = daemon
        .port
        .ensure_head_route(
            "aft",
            &head("catalog-head", "33333333333333333333333333333333"),
        )
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&consumer, &lease_consumer(lease)));
    assert_eq!(daemon.seen.connections.load(Ordering::SeqCst), 1);
    assert_eq!(daemon.seen.catalog_watches.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn failed_catalog_connect_does_not_pin_the_shared_slot() {
    let daemon = Daemon::start().await;
    let path = daemon._scratch.path().join("subc.json");
    let connection = std::fs::read(&path).unwrap();
    std::fs::write(&path, b"not a connection file").unwrap();
    assert!(daemon.port.modules().await.is_err());
    assert!(daemon.current().await.is_none());
    std::fs::write(&path, connection).unwrap();
    assert!(daemon.port.modules().await.unwrap().is_empty());
    assert!(daemon.current().await.is_some());
    assert_eq!(daemon.seen.connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn malformed_catalog_refresh_keeps_the_last_good_snapshot_and_watch() {
    let daemon = Daemon::start().await;
    let cards = crate::flow_reconcile::DaemonFlowCatalogSource {
        connection_file: daemon._scratch.path().join("subc.json"),
        catalog_consumer: daemon.port.consumer_slot(),
    };
    *daemon.seen.catalog_response.lock().unwrap() = Some(json!({
        "op":"catalog.list", "generation":1, "subc_ops":["catalog.list","catalog.watch"],
        "modules":[{"module_id":"good-provider", "roles":[], "control_ops":[]}]
    }));
    let good = daemon.port.modules().await.unwrap();
    assert_eq!(good[0]["module_id"], "good-provider");
    let consumer = daemon.current().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !consumer.catalog_watch_open() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for generation in [2, 3] {
        let mut malformed = json!({"op":"catalog.list", "generation":generation,
            "subc_ops":["catalog.list","catalog.watch"]});
        if generation == 3 {
            malformed["modules"] = json!({});
        }
        *daemon.seen.catalog_response.lock().unwrap() = Some(malformed);
        let before = daemon.seen.catalog_reads.load(Ordering::SeqCst);
        daemon
            .seen
            .catalog_pushers
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .send(generation)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while daemon.seen.catalog_reads.load(Ordering::SeqCst) == before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // A read-through waits behind the pushed refresh and must reject the same malformed reply.
        let error = consumer
            .catalog_for(&format!("missing-{generation}"), "")
            .await
            .unwrap_err();
        assert_eq!(
            error.not_sent_cause(),
            Some(subc_client_rs::NotSentCause::InvalidResponse)
        );
        assert!(consumer.catalog_watch_open());
        let reads = daemon.seen.catalog_reads.load(Ordering::SeqCst);
        assert_eq!(daemon.port.modules().await.unwrap(), good);
        assert_eq!(cards.read().await.unwrap(), good);
        assert_eq!(daemon.seen.catalog_reads.load(Ordering::SeqCst), reads);
        assert_eq!(daemon.seen.catalog_watches.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn flow_and_package_cards_share_the_watched_catalog_and_keep_declarations() {
    let daemon = Daemon::start().await;
    let cards = crate::flow_reconcile::DaemonFlowCatalogSource {
        connection_file: daemon._scratch.path().join("subc.json"),
        catalog_consumer: daemon.port.consumer_slot(),
    };
    for malformed in [
        json!({"op":"catalog.list", "generation":1, "subc_ops":[]}),
        json!({"op":"catalog.list", "generation":1, "subc_ops":[], "modules":{}}),
    ] {
        *daemon.seen.catalog_response.lock().unwrap() = Some(malformed);
        assert!(
            cards.read().await.is_err(),
            "an unreadable catalog is not an empty inventory"
        );
    }
    let events = json!([{"name":"changed", "version":1, "headers":[], "summary":"fixture event"}]);
    let operations = json!([{"name":"query", "kind":"query", "description":"fixture query"}]);
    *daemon.seen.catalog_response.lock().unwrap() = Some(json!({
        "op":"catalog.list", "generation":1, "subc_ops":["catalog.list","catalog.watch"],
        "modules":[{"module_id":"card-provider", "control_ops":[], "events":events,
            "capabilities":{"provides":["app-server/v1"]},
            "role_declarations":{"routing/v1":{"runner":{"harnesses":["opencode2"]}}},
            "roles":[{"role":"management_surface", "operations":operations,
                "config_schema":{}, "observability":[], "identity_scope":[]}]}]
    }));
    let catalog = cards.read().await.unwrap();
    assert_eq!(catalog[0]["events"], events);
    assert_eq!(catalog[0]["roles"][0]["operations"], operations);
    assert_eq!(
        catalog[0]["role_declarations"]["routing/v1"]["runner"]["harnesses"],
        json!(["opencode2"])
    );
    assert_eq!(
        crate::fetch_plan::app_server::select(&catalog),
        Some("card-provider")
    );
    let consumer = daemon.current().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !consumer.catalog_watch_open() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let reads = daemon.seen.catalog_reads.load(Ordering::SeqCst);
    for _ in 0..50 {
        assert_eq!(cards.read().await.unwrap(), catalog);
    }
    assert_eq!(daemon.seen.catalog_reads.load(Ordering::SeqCst), reads);
    assert_eq!(daemon.seen.connections.load(Ordering::SeqCst), 1);
    assert_eq!(daemon.seen.catalog_watches.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn tool_provider_routes_declare_v1_for_projected_and_unprojected_ops() {
    let daemon = Daemon::start().await;
    let context = plex();
    daemon.call(&context, SERVING).await.unwrap();
    daemon
        .port
        .call(
            SERVING,
            &context,
            serde_json::to_vec(&json!({"name":"tool.withdraw","arguments":{}})).unwrap(),
            &AtomicBool::new(false),
        )
        .await
        .unwrap_or_else(|_| panic!("the withdrawal must complete"));
    let opens = daemon.seen.opened("ses_plex", SERVING);
    assert_eq!(opens.len(), 2, "result capabilities separate the routes");
    for open in opens {
        assert_eq!(open.role_versions, json!({"tool-provider":"v1"}));
    }
}

#[tokio::test]
async fn a_provider_refusal_on_one_head_call_keeps_other_heads_routes_open() {
    let daemon = Daemon::start().await;
    let plex = plex();
    daemon.call(&plex, SERVING).await.unwrap();
    let connected = daemon.current().await.expect("the call connected");
    let route = daemon.seen.opened("ses_plex", SERVING);
    assert_eq!(route.len(), 1);

    let refused = daemon.call(&other(), REFUSING).await.unwrap_err();
    assert!(refused.contains("head_bind_refused"), "{refused}");

    daemon.call(&plex, SERVING).await.unwrap();
    assert_eq!(
        daemon.seen.opened("ses_plex", SERVING),
        route,
        "another head's refused call must not reopen this head's route"
    );
    let channel = (route[0].connection, route[0].channel);
    assert_eq!(*daemon.seen.requests.lock().unwrap(), [channel, channel]);
    assert!(Arc::ptr_eq(
        &daemon.current().await.expect("still connected"),
        &connected
    ));
    assert_eq!(daemon.seen.connections.load(Ordering::SeqCst), 1);
    assert_eq!(
        daemon.logged(),
        [opened_line("ses_plex", SERVING, route[0].channel)],
        "one line for the open, none per call, none for the refusal"
    );
}

#[tokio::test]
async fn a_codemode_runs_held_parent_route_survives_another_heads_refused_call() {
    let daemon = Daemon::start().await;
    let plex = plex();
    // The run keeper's ensure: it opens the head's route and holds a lease.
    let held = lease_consumer(daemon.port.ensure_head_route(SERVING, &plex).await.unwrap());
    let route = daemon.seen.opened("ses_plex", SERVING);
    assert_eq!(route.len(), 1);

    let refused = daemon.call(&other(), REFUSING).await.unwrap_err();
    assert!(refused.contains("head_bind_refused"), "{refused}");

    // The keeper's next refresh and the head's own direct call both find the
    // route the run holds, on the connection the run holds.
    let refreshed = lease_consumer(daemon.port.ensure_head_route(SERVING, &plex).await.unwrap());
    assert!(Arc::ptr_eq(&refreshed, &held));
    daemon.call(&plex, SERVING).await.unwrap();
    assert_eq!(daemon.seen.opened("ses_plex", SERVING), route);
    assert_eq!(
        *daemon.seen.requests.lock().unwrap(),
        [(route[0].connection, route[0].channel)]
    );
    assert_eq!(daemon.seen.connections.load(Ordering::SeqCst), 1);
    assert_eq!(
        daemon.logged(),
        [opened_line("ses_plex", SERVING, route[0].channel)]
    );
}

#[tokio::test]
async fn a_transport_failure_on_a_head_call_drops_the_connection_and_reopens() {
    let daemon = Daemon::start().await;
    let plex = plex();
    daemon.call(&plex, SERVING).await.unwrap();
    let connected = daemon.current().await.expect("the call connected");
    let first = daemon.seen.opened("ses_plex", SERVING);
    assert_eq!(first.len(), 1);

    let lost = daemon.call(&other(), DROPPING).await.unwrap_err();
    assert!(
        !lost.contains("head_bind_refused"),
        "the daemon dropped the connection; no provider answered: {lost}"
    );
    assert!(
        daemon
            .current()
            .await
            .is_none_or(|current| !Arc::ptr_eq(&current, &connected)),
        "a transport failure must drop the shared connection"
    );

    daemon.call(&plex, SERVING).await.unwrap();
    let reopened = daemon.seen.opened("ses_plex", SERVING);
    assert_eq!(reopened.len(), 2, "the head's route opens again");
    assert_ne!(
        reopened[1].connection, first[0].connection,
        "on a new connection"
    );
    assert!(!Arc::ptr_eq(
        &daemon.current().await.expect("connected again"),
        &connected
    ));
    assert_eq!(
        daemon.logged(),
        [
            opened_line("ses_plex", SERVING, first[0].channel),
            closed_line("ses_plex", SERVING, first[0].channel, "consumer_dropped")
                + " trigger_session=ses_other trigger_provider=dropping",
            opened_line("ses_plex", SERVING, reopened[1].channel),
        ]
    );
}

#[tokio::test]
async fn a_route_subc_closes_logs_an_explicit_close_and_reopens_on_the_same_connection() {
    let daemon = Daemon::start().await;
    let plex = plex();
    daemon.call(&plex, SERVING).await.unwrap();
    let connected = daemon.current().await.expect("the call connected");
    let first = daemon.seen.opened("ses_plex", SERVING);
    // The daemon ends the first route before it answers this open.
    daemon.call(&plex, CLOSING).await.unwrap();
    let closing = daemon.seen.opened("ses_plex", CLOSING);

    daemon.call(&plex, SERVING).await.unwrap();
    let reopened = daemon.seen.opened("ses_plex", SERVING);
    assert_eq!(reopened.len(), 2, "the closed route opens again");
    assert_eq!(reopened[1].connection, first[0].connection);
    assert!(Arc::ptr_eq(
        &daemon.current().await.expect("still connected"),
        &connected
    ));
    assert_eq!(
        daemon.logged(),
        [
            opened_line("ses_plex", SERVING, first[0].channel),
            opened_line("ses_plex", CLOSING, closing[0].channel),
            closed_line("ses_plex", SERVING, first[0].channel, "explicit_close"),
            opened_line("ses_plex", SERVING, reopened[1].channel),
        ]
    );
}

#[tokio::test]
async fn a_connection_lost_under_a_call_logs_that_route_and_every_dropped_route() {
    let daemon = Daemon::start().await;
    let plex = plex();
    daemon.call(&plex, SERVING).await.unwrap();
    let serving = daemon.seen.opened("ses_plex", SERVING);

    let lost = daemon.call(&other(), HANGING_UP).await.unwrap_err();
    assert!(lost.starts_with("unknown: "), "{lost}");
    let hanging_up = daemon.seen.opened("ses_other", HANGING_UP);

    assert_eq!(
        daemon.logged(),
        [
            opened_line("ses_plex", SERVING, serving[0].channel),
            opened_line("ses_other", HANGING_UP, hanging_up[0].channel),
            closed_line(
                "ses_other",
                HANGING_UP,
                hanging_up[0].channel,
                "transport_failure"
            ),
            closed_line("ses_plex", SERVING, serving[0].channel, "consumer_dropped")
                + " trigger_session=ses_other trigger_provider=hanging_up",
        ]
    );
}
