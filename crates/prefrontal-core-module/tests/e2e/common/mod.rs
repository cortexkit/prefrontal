#![allow(dead_code)]
//! Shared consumer-side wire driver for the prefrontal-core-module e2e tests.
//!
//! Mirrors prefrontal-routing-module's `common/mod.rs` (the proven harness):
//! authenticate as a client, `catalog.list`, `route.open` the ManagementSurface,
//! then drive `work.*` ops on the route channel. Adapted only in the module id and
//! the data-plane ops.
//!
//! `host_rig` builds on this with a full daemon + configurable host-provider stub + connected
//! consumer (the `Rig`), so audit-path tests do not re-duplicate the per-file scaffold.

pub mod head_runner;
pub mod host_rig;
pub mod test_bus;

use std::{
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use serde_json::{json, Value};
// Wire types come from the protocol and transport crates directly: subc-core is
// the daemon binary package and stopped re-exporting them when the library split
// into subc-daemon (subconscious 74370aee).
use subc_protocol::Frame;
use subc_protocol::{BindIdentity, Flags, FrameType, Priority, RouteTarget};
use subc_transport::{authenticate_client, connection_file};
use subc_transport::{read_frame, write_frame};
use tokio::{
    net::TcpStream,
    time::{timeout, Instant},
};

pub const MODULE_ID: &str = prefrontal_core::MODULE_ID;
// 60s, not 10: rig setup (daemon boot, connection-file write, and catalog
// registration) competes with the whole workspace gate for CPU. The former
// per-file harnesses also saturated syspolicyd with 31 fresh binaries; the
// single harness removes that fan-out, but not the surrounding gate load.
// The deadline bounds HANG detection, not performance - a healthy rig clears
// setup in under a second, so widening it loosens nothing the tests prove.
pub const SETUP_TIMEOUT: Duration = Duration::from_secs(60);
pub const READ_TIMEOUT: Duration = Duration::from_secs(10);

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Return the module executable only after it is ready for the daemon to spawn.
pub fn core_module_binary() -> PathBuf {
    let path =
        prefrontal_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-prefrontal")));
    path
}

/// Use the same Striatum build cache the E2E gate prewarms.
pub fn routing_module_binary() -> PathBuf {
    const OVERRIDE: &str = "CK_PREFRONTAL_ROUTING_BIN";
    if let Some(path) = std::env::var_os(OVERRIDE) {
        let path = PathBuf::from(path);
        assert!(
            path.is_file(),
            "{OVERRIDE} does not name a routing binary: {}",
            path.display()
        );
        return prefrontal_test_support::stage_disclaimed_binary(&path);
    }
    let repo = prefrontal_test_support::sibling_checkout("striatum")
        .unwrap_or_else(|error| panic!("Striatum checkout required: {error}"));
    prefrontal_test_support::build_sibling_binary(&repo, "striatum", "ck-striatum")
}

/// Prepare the daemon-delivered core database before catalog registration can
/// expose the module to clients. Seeded restart/migration fixtures stay intact.
pub fn prepare_core_store(data_home: &Path) {
    let path = data_home.join("cortexkit").join(MODULE_ID).join("store.db");
    prefrontal_core_store::copy_migrated_template_for_tests(
        &prefrontal_core_store::dev_descriptor(MODULE_ID, path.to_string_lossy()),
    )
    .expect("prepare core store before daemon startup");
}

pub fn write_prefrontal_settings(rig: &Path, settings: &Value) {
    let config =
        prefrontal_test_support::fenced_subc_env_dir(rig, "XDG_CONFIG_HOME").join("cortexkit");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(
        config.join("prefrontal.jsonc"),
        serde_json::to_vec_pretty(settings).unwrap(),
    )
    .expect("write daemon-managed Prefrontal user settings");
}

pub fn isolated_worktree_settings(root: &Path) -> Value {
    json!({"worktrees": {"root": root, "hydrate": {"enabled": false}}})
}

/// The core store of a rig whose daemon uses `<rig>/data` as its data home,
/// as every `prepare_core_store(rig.join("data"))` rig does.
pub fn rig_core_store(rig: &Path) -> PathBuf {
    rig.join("data")
        .join("cortexkit")
        .join(MODULE_ID)
        .join("store.db")
}

#[derive(Clone, Copy, Debug)]
pub struct TestRoute {
    pub channel: u16,
    pub epoch: u32,
}

/// A process-unique temp path under the shared test scratch root. The nanos component prevents
/// a stale directory collision when the OS reuses a pid across test runs.
pub fn unique_temp_dir(label: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    prefrontal_test_support::scratch_root().join(format!("{label}-{}-{nanos}-{n}", process::id()))
}

/// Connect to a daemon from its connection file and complete the client HMAC handshake.
pub async fn connect_consumer(connection_file_path: &Path) -> TcpStream {
    let conn = connection_file::read(connection_file_path).unwrap();
    let endpoint = conn.endpoints.first().unwrap();
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut stream, &conn, Duration::from_secs(2))
        .await
        .unwrap();
    stream
}

/// Send a channel-0 control request and read until its channel-0 reply for `corr`.
pub async fn control_rpc(stream: &mut TcpStream, corr: u64, body: Value) -> Frame {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
    read_until_channel0_waiting(
        stream,
        corr,
        READ_TIMEOUT,
        &format!("control_rpc corr={corr} request={body}"),
    )
    .await
}

/// `control_rpc` with a caller-chosen wait for the reply, for requests the
/// daemon may hold longer than `READ_TIMEOUT` (a bind that waits for module boot).
pub async fn control_rpc_waiting(
    stream: &mut TcpStream,
    corr: u64,
    body: Value,
    wait: Duration,
) -> Frame {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
    read_until_channel0_waiting(
        stream,
        corr,
        wait,
        &format!("control_rpc_waiting corr={corr} request={body}"),
    )
    .await
}

async fn read_until_channel0_waiting(
    stream: &mut TcpStream,
    corr: u64,
    wait: Duration,
    request: &str,
) -> Frame {
    loop {
        let frame = read_frame_with_timeout(stream, wait, request).await;
        if frame.header.channel == 0
            && matches!(frame.header.ty, FrameType::Response | FrameType::Error)
            && frame.header.corr == corr
        {
            return frame;
        }
    }
}

pub async fn read_frame_timeout(stream: &mut TcpStream, request: &str) -> Frame {
    read_frame_with_timeout(stream, READ_TIMEOUT, request).await
}

async fn read_frame_with_timeout(stream: &mut TcpStream, wait: Duration, request: &str) -> Frame {
    timeout(wait, async {
        read_frame(stream)
            .await
            .unwrap_or_else(|error| panic!("reading frame for {request}: {error}"))
            .unwrap_or_else(|| panic!("connection closed waiting for {request}"))
    })
    .await
    .unwrap_or_else(|error| {
        panic!("timed out waiting for a frame after {wait:?}: {request}: {error}")
    })
}

/// `catalog.list` → the `modules` array.
pub async fn catalog_list(stream: &mut TcpStream, corr: u64) -> Vec<Value> {
    let frame = control_rpc(stream, corr, serde_json::json!({ "op": "catalog.list" })).await;
    assert_eq!(frame.header.ty, FrameType::Response);
    let value: Value = serde_json::from_slice(&frame.body).unwrap();
    value["modules"].as_array().cloned().unwrap_or_default()
}

/// Poll until the module serves: a configured entry can appear before it is live, and a
/// registered module says itself when it is ready. A module that stays unroutable because
/// no one provides a capability it requires counts as serving.
pub async fn wait_for_catalog(stream: &mut TcpStream, module_id: &str, wait: Duration) -> Value {
    let deadline = Instant::now() + wait;
    let mut corr = 1000;
    loop {
        let modules = catalog_list(stream, corr).await;
        if let Some(m) = modules.into_iter().find(|m| {
            m["module_id"] == module_id
                && m["state"] == "running"
                && m["not_ready"]["reason"] != "declared_not_ready"
        }) {
            return m;
        }
        assert!(
            Instant::now() < deadline,
            "module {module_id} did not become ready within {wait:?}"
        );
        corr += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub fn json_route_open_with_identity(harness: &str, session: &str) -> Value {
    let target = RouteTarget::ManagementSurface {
        module_id: MODULE_ID.to_string(),
    };
    let identity = BindIdentity::new(harness.to_string(), session.to_string());
    // Keep plain binds for bootstrap queries and tests of unscoped refusal.
    serde_json::json!({ "op": "route.open", "target": target, "identity": identity })
}

/// Open core management with the scope published for a registered fixture session.
pub async fn head_route_open(
    stream: &mut TcpStream,
    store_path: &Path,
    corr: u64,
    harness: &str,
    session: &str,
) -> TestRoute {
    open_head_scope(
        stream,
        store_path,
        corr,
        harness,
        session,
        RouteTarget::ManagementSurface {
            module_id: MODULE_ID.to_owned(),
        },
    )
    .await
    .0
}

/// Open core's tool provider for a fixture head the way production does: from
/// the head's runner (the module that hosts the head's session), on the head's
/// currently published scope.
pub async fn head_tool_route_open(
    stream: &mut TcpStream,
    store_path: &Path,
    corr: u64,
    harness: &str,
    session: &str,
) -> TestRoute {
    head_tool_route_open_with_reply(stream, store_path, corr, harness, session)
        .await
        .0
}

/// [`head_tool_route_open`], also returning the daemon's route.open reply, which
/// carries the scope stamp the route was bound with.
pub async fn head_tool_route_open_with_reply(
    stream: &mut TcpStream,
    store_path: &Path,
    corr: u64,
    harness: &str,
    session: &str,
) -> (TestRoute, Value) {
    open_head_scope(
        stream,
        store_path,
        corr,
        harness,
        session,
        RouteTarget::ToolProvider {
            module_id: MODULE_ID.to_owned(),
        },
    )
    .await
}

async fn open_head_scope(
    stream: &mut TcpStream,
    store_path: &Path,
    corr: u64,
    harness: &str,
    session: &str,
    target: RouteTarget,
) -> (TestRoute, Value) {
    use prefrontal_core_store::session_scope::ScopeHarness;

    let scope_harness = match harness {
        "opencode" => ScopeHarness::OpenCode,
        "pi" => ScopeHarness::Pi,
        _ => panic!("unsupported fixture harness: {harness}"),
    };
    let store = prefrontal_core_store::AlfonsoCoreStore::open_read_only(
        &prefrontal_core_store::dev_descriptor(MODULE_ID, store_path.to_string_lossy()),
    )
    .unwrap();
    let deadline = Instant::now() + SETUP_TIMEOUT;
    loop {
        if let Some(scope) = store
            .session_scope_for_host_session(scope_harness, session)
            .unwrap()
        {
            let mut request = json!({
                "op": "route.open", "target": target,
                "identity": BindIdentity::new(harness, session),
            });
            let agent = scope
                .agent_id
                .as_deref()
                .expect("fixture head scope has an agent");
            let module = store
                .runner_head_carrier_modules(agent)
                .unwrap()
                .pop()
                .expect("fixture head has a runner binding");
            request["consumer_identity"] =
                head_runner::consumer_identity(store_path, &module).await;
            request["scope"] = serde_json::json!({
                "owner": {"kind": "reserved", "module_id": MODULE_ID},
                "ref": scope.scope_ref,
                "scope_epoch": scope.scope_epoch,
            });
            let frame = control_rpc(stream, corr, request).await;
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            if frame.header.ty == FrameType::Response {
                let route = TestRoute {
                    channel: body["route_channel"].as_u64().unwrap() as u16,
                    epoch: body["route_epoch"].as_u64().unwrap() as u32,
                };
                return (route, body);
            }
            assert!(
                matches!(
                    body["code"].as_str(),
                    Some("scope_not_synced" | "scope_not_live" | "scope_changed")
                ),
                "scoped route.open failed for {harness}:{session}: {body}"
            );
        }
        assert!(
            Instant::now() < deadline,
            "session scope never became live for {harness}:{session}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub fn requires_head_route(method: &str) -> bool {
    prefrontal_core_module::carrier_ops::is_session_state_operation(method)
        || prefrontal_core_module::carrier_ops::is_session_authority_operation(method)
}

/// Open a management route as the registered head `session`, registering the
/// fixture head first. Core refuses `manager.launch` from any session that is
/// not a registered head, so tests that launch on a raw route launch on this one.
pub async fn launch_route_open(
    stream: &mut TcpStream,
    store_path: &Path,
    corr: u64,
    session: &str,
) -> TestRoute {
    ensure_head(store_path, "opencode", session);
    head_route_open(stream, store_path, corr, "opencode", session).await
}

pub fn head_caller_session(params: &Value) -> &str {
    let session = [
        "callerSession",
        "callerSessionID",
        "askerSessionID",
        "session",
        "sessionId",
        "sessionID",
        "session_id",
        // A worker launch names its caller as the worker's parent.
        "parentSessionId",
        "parentSessionID",
    ]
    .into_iter()
    .find_map(|field| params[field].as_str())
    .unwrap_or("session-1");
    session.strip_prefix("opencode:").unwrap_or(session)
}

/// Seed the fixture's registry agent, name claim and live host residence.
/// This is registry setup, not a scoped action: core's owner loop publishes
/// the session's scope to the daemon before any wire request can use it.
pub fn register_head(store_path: &Path, params: Value) -> Value {
    use prefrontal_core_store::agent_registry::normalize_agent_name;
    let digest = blake3::hash(unique_temp_dir("head-agent").to_string_lossy().as_bytes());
    let agent_id = format!("agent_{}", &digest.to_hex()[..16]);
    let name = normalize_agent_name(params["name"].as_str().unwrap()).unwrap();
    let role = params["role"].as_str().unwrap();
    assert!(matches!(
        role,
        "assistant" | "workspace_head" | "head" | "hiree"
    ));
    let workspace = params["workspace_id"].as_str();
    // A project head and its hirees belong to the project; assistants and
    // workspace heads have none.
    let in_project = matches!(role, "head" | "hiree");
    let project = params["project_id"].as_str();
    assert_eq!(
        in_project,
        project.is_some(),
        "only a project head or hiree names a project"
    );
    let mut conn = rusqlite::Connection::open(store_path).unwrap();
    conn.busy_timeout(READ_TIMEOUT).unwrap();
    let tx = conn.transaction().unwrap();
    tx.execute(
        "INSERT INTO agent(agent_id,name,tag,role,project_id,workspace_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,1,'live',1,1)",
        rusqlite::params![agent_id, name.stored_name, params["tag"].as_str().unwrap(), role, project, workspace,
            params["residence"]["machine_id"].as_str().unwrap(), params["residence"]["harness"].as_str().unwrap(),
            params["residence"]["address_json"].to_string()],
    ).unwrap();
    // Name claims cover the assistant and workspace namespaces only.
    if !in_project {
        let namespace = if role == "assistant" {
            "global"
        } else {
            workspace.unwrap()
        };
        tx.execute(
            "INSERT INTO agent_name_claim(agent_id,namespace_kind,namespace_key,name_normalization_version,normalized_name,display_name,claimed_at_ms)
             VALUES (?1,?2,?3,?4,?5,?6,1)",
            rusqlite::params![agent_id, if role == "assistant" { "assistant" } else { "workspace" }, namespace,
                name.normalization_version, name.normalized_name, name.stored_name],
        ).unwrap();
    }
    head_runner::seed(&tx, store_path, &agent_id, &params);
    tx.commit().unwrap();
    let store = prefrontal_core_store::AlfonsoCoreStore::open_read_only(
        &prefrontal_core_store::dev_descriptor(MODULE_ID, store_path.to_string_lossy()),
    )
    .unwrap();
    let agent = store.get_agent_row(&agent_id).unwrap().unwrap();
    serde_json::json!({"agent": prefrontal_core_module::agent_registry_ops::encode_agent_digest(&agent).unwrap()})
}

pub fn ensure_head(store_path: &Path, harness: &str, session: &str) {
    ensure_head_in(store_path, harness, session, None);
}

/// [`ensure_head`] for the head of `project`, as production registers the
/// Alfonso working in a project, rather than a global assistant. A project has
/// at most one head.
pub fn ensure_project_head(store_path: &Path, harness: &str, session: &str, project: &str) {
    ensure_head_in(store_path, harness, session, Some(("head", project)));
}

/// [`ensure_head`] for a hiree of `project`: another Alfonso working in the
/// project beside its head.
pub fn ensure_project_hiree(store_path: &Path, harness: &str, session: &str, project: &str) {
    ensure_head_in(store_path, harness, session, Some(("hiree", project)));
}

fn ensure_head_in(store_path: &Path, harness: &str, session: &str, project: Option<(&str, &str)>) {
    assert_eq!(
        harness, "opencode",
        "head fixtures use live OpenCode residences"
    );
    let store = prefrontal_core_store::AlfonsoCoreStore::open_read_only(
        &prefrontal_core_store::dev_descriptor(MODULE_ID, store_path.to_string_lossy()),
    )
    .unwrap();
    // Core-launched workers already have a session scope. Do not register a
    // second agent at the worker's address and change its attribution.
    if store
        .session_scope_for_host_session(
            prefrontal_core_store::session_scope::ScopeHarness::OpenCode,
            session,
        )
        .unwrap()
        .is_some()
    {
        return;
    }
    if store
        .agent_for_host_session(
            prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode,
            session,
        )
        .unwrap()
        .is_some()
    {
        return;
    }
    let machine: String = rusqlite::Connection::open(store_path)
        .unwrap()
        .query_row(
            "SELECT machine_id FROM machine_binding WHERE binding_kind='local'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut params = serde_json::json!({
        "role": "assistant", "name": format!("Fixture {}", &blake3::hash(session.as_bytes()).to_hex()[..16]), "tag": "e2e head",
        "residence": {"machine_id": machine, "harness": harness,
            "address_json": {"version": 1, "server": "e2e-server", "session": session}}
    });
    if let Some((role, project)) = project {
        params["role"] = serde_json::json!(role);
        params["project_id"] = serde_json::json!(project);
    }
    register_head(store_path, params);
}

pub fn registered_head(store_path: &Path, harness: &str, session: &str) -> bool {
    if harness != "opencode" {
        return false;
    }
    let store = prefrontal_core_store::AlfonsoCoreStore::open_read_only(
        &prefrontal_core_store::dev_descriptor(MODULE_ID, store_path.to_string_lossy()),
    )
    .unwrap();
    store
        .agent_for_host_session(
            prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode,
            session,
        )
        .unwrap()
        .is_some()
}

/// Open worker tools with Broca's supervised launch identity and core-published
/// worker scope, rather than a caller-authored Direct session bind.
pub async fn broca_tool_route_open(
    stream: &mut TcpStream,
    store_path: &Path,
    nonce: &str,
    session: &str,
    corr: u64,
) -> TestRoute {
    use rusqlite::OptionalExtension;
    let task = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(session);
    let deadline = Instant::now() + SETUP_TIMEOUT;
    loop {
        let scope = rusqlite::Connection::open(store_path).unwrap().query_row(
            "SELECT scope_ref, scope_epoch FROM session_scope WHERE kind='worker' AND (task_id=?1 OR bound_session=?1) AND removed_at IS NULL",
            [task], |row| Ok((row.get::<_, String>(0)?, u64::try_from(row.get::<_, i64>(1)?).unwrap())),
        ).optional().unwrap();
        if let Some((reference, epoch)) = scope {
            let reply = control_rpc(stream, corr, serde_json::json!({
                "op": "route.open", "target": RouteTarget::ToolProvider {module_id: MODULE_ID.into()},
                "identity": subc_protocol::BindIdentity::new("runner", if session.starts_with("alfonso:") { session.to_owned() } else { format!("alfonso:{session}") }),
                "consumer_identity": {"module_id": "broca", "launch_nonce": nonce},
                "scope": {"owner": {"kind": "reserved", "module_id": MODULE_ID}, "ref": reference, "scope_epoch": epoch},
            })).await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            if reply.header.ty == FrameType::Response {
                return TestRoute {
                    channel: body["route_channel"].as_u64().unwrap() as u16,
                    epoch: body["route_epoch"].as_u64().unwrap() as u32,
                };
            }
            assert!(
                matches!(
                    body["code"].as_str(),
                    Some("scope_not_live" | "scope_not_synced" | "scope_changed")
                ),
                "scoped Broca tool bind failed: {body}"
            );
        }
        assert!(
            Instant::now() < deadline,
            "worker scope did not become live for {task}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn json_tool_route_open(session: &str) -> Value {
    let target = RouteTarget::ToolProvider {
        module_id: MODULE_ID.to_string(),
    };
    let identity = BindIdentity::new("prefrontal-core-e2e".to_string(), session.to_string());
    serde_json::json!({ "op": "route.open", "target": target, "identity": identity })
}

struct SetupBindTiming {
    started: Instant,
    bound_elapsed: Option<Duration>,
    attempts: u32,
    project_root: PathBuf,
}

impl SetupBindTiming {
    fn new(project_root: &Path) -> Self {
        Self {
            started: Instant::now(),
            bound_elapsed: None,
            attempts: 0,
            project_root: project_root.to_owned(),
        }
    }
}

impl Drop for SetupBindTiming {
    fn drop(&mut self) {
        let test = std::env::args()
            .skip(1)
            .find(|arg| !arg.starts_with('-') && arg.contains("::"))
            .unwrap_or_else(|| {
                std::thread::current()
                    .name()
                    .unwrap_or("unknown")
                    .to_owned()
            });
        let row = serde_json::json!({
            "test": test,
            "project_root": self.project_root,
            "elapsed_ms": self.bound_elapsed.unwrap_or_else(|| self.started.elapsed()).as_secs_f64() * 1000.0,
            "attempts": self.attempts,
            "bound": self.bound_elapsed.is_some(),
        });
        eprintln!("setup-bind-latency {row}");
        if let Some(path) = std::env::var_os("PREFRONTAL_SETUP_BIND_LOG") {
            use std::io::Write;
            let result = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .and_then(|mut file| writeln!(file, "{row}"));
            if let Err(error) = result {
                eprintln!("could not record setup bind latency: {error}");
                if !std::thread::panicking() {
                    panic!("setup bind latency log must be writable: {error}");
                }
            }
        }
    }
}

/// The session the fixture's initial management route is opened as. An op a
/// test sends on that route is attested as this session.
pub const ROUTE_SESSION: &str = "session-1";
pub const OPERATOR_APP_HARNESS: &str = "prefrontal-e2e-operator-app";

fn retryable_setup_bind(ty: FrameType, body: &Value) -> bool {
    ty == FrameType::Error
        && (matches!(
            body["code"].as_str(),
            Some("module_warming" | "module_timeout")
        ) || (body["code"] == "bind_busy" && body["detail"]["reason"] == "startup"))
}

/// Bind the fixture's initial management route within the existing setup budget.
/// Module warming/configuration is setup, not a business-operation deadline.
pub async fn route_open(stream: &mut TcpStream, project_root: &Path, corr: u64) -> TestRoute {
    setup_route_open_with_identity(
        stream,
        project_root,
        corr,
        "prefrontal-core-e2e",
        ROUTE_SESSION,
    )
    .await
}

/// Preserve an explicit caller identity while waiting for initial module readiness.
pub async fn setup_route_open_with_identity(
    stream: &mut TcpStream,
    project_root: &Path,
    corr: u64,
    harness: &str,
    session: &str,
) -> TestRoute {
    let mut timing = SetupBindTiming::new(project_root);
    let deadline = Instant::now() + SETUP_TIMEOUT;
    let frame = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "setup route.open exceeded SETUP_TIMEOUT"
        );
        timing.attempts += 1;
        let frame = timeout(
            remaining,
            control_rpc_waiting(
                stream,
                corr,
                json_route_open_with_identity(harness, session),
                remaining,
            ),
        )
        .await
        .expect("setup route.open exceeded SETUP_TIMEOUT");
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        if retryable_setup_bind(frame.header.ty, &body) {
            tokio::time::sleep(
                Duration::from_millis(50).min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
            continue;
        }
        break frame;
    };
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "setup route.open should succeed: {}",
        String::from_utf8_lossy(&frame.body)
    );
    timing.bound_elapsed = Some(timing.started.elapsed());
    let value: Value = serde_json::from_slice(&frame.body).unwrap();
    let route = TestRoute {
        channel: value["route_channel"].as_u64().unwrap() as u16,
        epoch: value["route_epoch"].as_u64().unwrap() as u32,
    };
    // A bind can wait for module configuration before a route is allocated.
    // Once allocated, readiness must satisfy the ordinary operation deadline.
    let status = work_op(stream, route, corr, "manager.status", serde_json::json!({})).await;
    assert!(
        status.is_object(),
        "manager.status confirms setup readiness: {status}"
    );
    route
}

/// Open a management route with an explicit identity so fixtures can test transport-based authorization.
pub async fn route_open_with_identity(
    stream: &mut TcpStream,
    corr: u64,
    harness: &str,
    session: &str,
) -> TestRoute {
    let frame = control_rpc(
        stream,
        corr,
        json_route_open_with_identity(harness, session),
    )
    .await;
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "route.open should succeed: {}",
        String::from_utf8_lossy(&frame.body)
    );
    let value: Value = serde_json::from_slice(&frame.body).unwrap();
    TestRoute {
        channel: value["route_channel"].as_u64().unwrap() as u16,
        epoch: value["route_epoch"].as_u64().unwrap() as u32,
    }
}

/// `route.open` the tool-provider surface for one worker session; returns its wire identity.
/// Like the setup bind, a module that is still warming (or being restarted by its
/// supervisor while the host is loaded) is setup, so it is retried within the setup budget.
/// The daemon refuses with `module_warming` until prefrontal's startup has finished. A
/// request that slips past it is refused by prefrontal itself with `bind_busy`.
pub async fn tool_route_open(stream: &mut TcpStream, session: &str, corr: u64) -> TestRoute {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    let frame = loop {
        let frame = control_rpc(stream, corr, json_tool_route_open(session)).await;
        let body: Value = serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
        if frame.header.ty == FrameType::Error
            && matches!(
                body["code"].as_str(),
                Some("module_warming" | "module_timeout" | "bind_busy")
            )
            && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        break frame;
    };
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "tool route.open should succeed: {}",
        String::from_utf8_lossy(&frame.body)
    );
    let value: Value = serde_json::from_slice(&frame.body).unwrap();
    TestRoute {
        channel: value["route_channel"].as_u64().unwrap() as u16,
        epoch: value["route_epoch"].as_u64().unwrap() as u32,
    }
}

/// Send a `work.*` op on the route channel and return the decoded `result` (panics
/// on an Error frame). `corr` must be unique per in-flight request.
/// Launch returns EARLY (state "starting", prompt tail spawned). Poll `manager.get_task`
/// until the task reaches `running` (or any terminal state, which fails the assertion),
/// so tests that need a running task keep their old post-launch invariant.
pub async fn wait_for_running(
    stream: &mut TcpStream,
    route: TestRoute,
    corr_base: u64,
    task_id: &str,
    wait: Duration,
) -> Value {
    // Callers pass 10s bounds sized for a healthy launch. Under full-suite load the
    // create_session effect can go outcome_unknown (the fake host's reply outlives the
    // executor deadline), and the launch then waits on the reconciliation pass to
    // confirm not-executed before redriving. The floor covers that heal window; a
    // genuinely dead launch still fails, and the status dump below stays the diagnostic
    // for anything new.
    let deadline = (Instant::now() + wait).max(Instant::now() + Duration::from_secs(60));
    // Core lets only the operator or the launching head read a task's control
    // record, so read it as the operator app.
    let operator =
        route_open_with_identity(stream, corr_base, OPERATOR_APP_HARNESS, ROUTE_SESSION).await;
    let mut corr = corr_base + 1;
    loop {
        let task = work_op(
            stream,
            operator,
            corr,
            "manager.get_task",
            serde_json::json!({ "backgroundTaskId": task_id }),
        )
        .await;
        let state = task["taskState"].as_str().unwrap_or_default().to_string();
        if state == "running" {
            return task;
        }
        // A load-dependent flake recurs on these asserts (~1-in-3 FULL-suite runs, never in
        // isolation). Dump the module's health gauges alongside the task row on failure so the
        // next occurrence is diagnosable from the panic message alone (which recovery pass /
        // intent depth / slot state was live), instead of prompting a blind deadline bump.
        let failing_terminal = matches!(
            state.as_str(),
            "error" | "cancelled" | "completed" | "interrupt"
        );
        let failing_deadline = Instant::now() >= deadline;
        if failing_terminal || failing_deadline {
            corr += 1;
            let status =
                work_op(stream, route, corr, "manager.status", serde_json::json!({})).await;
            if failing_terminal {
                panic!("task {task_id} went terminal ({state}) while waiting for running: {task}\nmodule status: {status}");
            }
            panic!("task {task_id} did not reach running within {wait:?} (last state {state}): {task}\nmodule status: {status}");
        }
        corr += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn work_op(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    method: &str,
    params: Value,
) -> Value {
    work_op_with_read_timeout(stream, route, corr, method, params, READ_TIMEOUT).await
}

pub async fn work_op_with_read_timeout(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    method: &str,
    params: Value,
    read_timeout: Duration,
) -> Value {
    let body = raw_route_request_with_read_timeout(
        stream,
        route,
        corr,
        serde_json::json!({ "method": method, "params": params }),
        read_timeout,
    )
    .await;
    body["result"].clone()
}

/// Send a standard subc ToolProvider call and return the raw CallToolResult body.
pub async fn tool_call(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    name: &str,
    tool_call_id: &str,
    arguments: Value,
) -> Value {
    raw_route_request(
        stream,
        route,
        corr,
        serde_json::json!({
            "name": name,
            "tool_call_id": tool_call_id,
            "arguments": arguments,
        }),
    )
    .await
}

/// A head's waiting tools declare their own reply window in the runner preset.
/// Keep the shorter frame deadline for tools with no such declaration.
pub async fn head_tool_call(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    name: &str,
    tool_call_id: &str,
    arguments: Value,
) -> Value {
    if matches!(name, "work" | "room_wait" | "meeting_wait" | "sidekick") {
        return raw_route_request_with_read_timeout(
            stream,
            route,
            corr,
            json!({"name":name, "tool_call_id":tool_call_id, "arguments":arguments}),
            Duration::from_millis(prefrontal_core_module::runner_head_tools::REPLY_MAX_MS),
        )
        .await;
    }
    tool_call(stream, route, corr, name, tool_call_id, arguments).await
}

/// Send a raw data-plane request; returns the decoded body of the terminal
/// Response (panics on Error).
pub async fn raw_route_request(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    body: Value,
) -> Value {
    raw_route_request_with_read_timeout(stream, route, corr, body, READ_TIMEOUT).await
}

async fn raw_route_request_with_read_timeout(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    body: Value,
    read_timeout: Duration,
) -> Value {
    let frame = raw_route_frame_with_read_timeout(stream, route, corr, body, read_timeout).await;
    match frame.header.ty {
        FrameType::Response => serde_json::from_slice(&frame.body).unwrap(),
        FrameType::Error => panic!(
            "route request returned error: {}",
            String::from_utf8_lossy(&frame.body)
        ),
        ty => panic!("unexpected route frame {ty:?}"),
    }
}

/// Like `raw_route_request` but returns `Err(error-body)` on an Error frame instead of panicking:
/// for ops that are ALLOWED to error (e.g. the diagnostic `manager.gate_eval` propagating a host
/// read failure, where the soft-gate side-effect still happened before the error surfaced).
pub async fn try_raw_route_request(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    body: Value,
) -> Result<Value, Value> {
    let frame = raw_route_frame(stream, route, corr, body).await;
    match frame.header.ty {
        FrameType::Response => Ok(serde_json::from_slice(&frame.body).unwrap()),
        FrameType::Error => Err(serde_json::from_slice(&frame.body).unwrap_or_else(
            |_| serde_json::json!({ "raw": String::from_utf8_lossy(&frame.body) }),
        )),
        ty => panic!("unexpected route frame {ty:?}"),
    }
}

/// Like [`raw_route_request`] but returns the raw terminal frame (Response OR Error).
pub async fn raw_route_frame(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    body: Value,
) -> Frame {
    raw_route_frame_with_read_timeout(stream, route, corr, body, READ_TIMEOUT).await
}

pub async fn raw_route_frame_with_read_timeout(
    stream: &mut TcpStream,
    route: TestRoute,
    corr: u64,
    body: Value,
    read_timeout: Duration,
) -> Frame {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        route.channel,
        route.epoch,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
    loop {
        let frame = read_frame_with_timeout(
            stream,
            read_timeout,
            &format!(
                "raw_route_frame channel={} epoch={} corr={corr} request={body}",
                route.channel, route.epoch
            ),
        )
        .await;
        if frame.header.corr == corr
            && matches!(frame.header.ty, FrameType::Response | FrameType::Error)
        {
            return frame;
        }
    }
}

#[cfg(test)]
mod setup_bind_tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn registering_a_head_keeps_one_residence_while_core_holds_the_writer_lease() {
        let root = prefrontal_core_store::ScratchDir::new("e2e-head-registration");
        prepare_core_store(root.path());
        let path = root
            .path()
            .join(prefrontal_core::DATA_DIRECTORY)
            .join("store.db");
        let store = prefrontal_core_store::AlfonsoCoreStore::open(
            &prefrontal_core_store::dev_descriptor(MODULE_ID, path.to_string_lossy()),
        )
        .unwrap();
        store.ensure_local_machine_binding().unwrap();
        ensure_head(&path, "opencode", "head-session");
        ensure_head(&path, "opencode", "head-session");
        let conn = rusqlite::Connection::open(&path).unwrap();
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM agent WHERE residence_harness='opencode' AND json_extract(residence_address_json,'$.session')='head-session' AND terminal_reason IS NULL", [], |row| row.get(0)).unwrap();
        assert_eq!(count, 1);
        assert!(registered_head(&path, "opencode", "head-session"));
    }

    #[test]
    fn long_session_ids_have_bounded_distinct_fixture_head_names() {
        let root = prefrontal_core_store::ScratchDir::new("e2e-long-head-registration");
        prepare_core_store(root.path());
        let path = root
            .path()
            .join(prefrontal_core::DATA_DIRECTORY)
            .join("store.db");
        let store = prefrontal_core_store::AlfonsoCoreStore::open(
            &prefrontal_core_store::dev_descriptor(MODULE_ID, path.to_string_lossy()),
        )
        .unwrap();
        store.ensure_local_machine_binding().unwrap();
        for session in ["a".repeat(128), "b".repeat(128)] {
            ensure_head(&path, "opencode", &session);
        }
        let conn = rusqlite::Connection::open(&path).unwrap();
        let (count, names, longest): (i64, i64, i64) = conn
            .query_row(
                "SELECT count(*), count(DISTINCT name), max(length(name)) FROM agent",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!((count, names), (2, 2));
        assert!(
            longest <= 24,
            "fixture names must fit the registry limit: {longest}"
        );
    }

    fn panic_text(error: tokio::task::JoinError) -> String {
        let panic = error.into_panic();
        panic.downcast_ref::<String>().unwrap().clone()
    }

    #[tokio::test]
    async fn control_frame_timeout_names_the_wire_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (observed, received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(request.header.corr, 42);
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["op"], "route.open");
            observed.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        let mut stream = TcpStream::connect(address).await.unwrap();
        let failure = tokio::spawn(async move {
            control_rpc_waiting(
                &mut stream,
                42,
                serde_json::json!({"op": "route.open", "target": prefrontal_core::MODULE_ID}),
                Duration::from_millis(20),
            )
            .await;
        })
        .await
        .unwrap_err();
        received.await.unwrap();
        let text = panic_text(failure);
        assert!(
            text.contains("timed out waiting for a frame after 20ms"),
            "{text}"
        );
        assert!(text.contains("control_rpc_waiting corr=42"), "{text}");
        assert!(text.contains("\"op\":\"route.open\""), "{text}");
        assert!(text.contains(prefrontal_core::MODULE_ID), "{text}");
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn route_frame_timeout_names_the_wire_request_and_route() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (observed, received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(request.header.channel, 16);
            assert_eq!(request.header.corr, 73);
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["method"], "work.show");
            observed.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        let mut stream = TcpStream::connect(address).await.unwrap();
        let body = serde_json::json!({
            "method": "work.show",
            "params": {"itemId": "wire-test"},
        });
        let failure = tokio::spawn(async move {
            raw_route_frame_with_read_timeout(
                &mut stream,
                TestRoute {
                    channel: 16,
                    epoch: 3,
                },
                73,
                body,
                Duration::from_millis(20),
            )
            .await;
        })
        .await
        .unwrap_err();
        received.await.unwrap();
        let text = panic_text(failure);
        assert!(
            text.contains("raw_route_frame channel=16 epoch=3 corr=73"),
            "{text}"
        );
        assert!(text.contains("\"method\":\"work.show\""), "{text}");
        assert!(text.contains("wire-test"), "{text}");
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn core_database_is_migrated_before_daemon_spawn() {
        let root = prefrontal_core_store::ScratchDir::new("e2e-store-preparation");
        prepare_core_store(root.path());
        let db = root
            .path()
            .join(prefrontal_core::DATA_DIRECTORY)
            .join("store.db");
        assert!(db.exists());
        assert!(!db.with_extension("db-wal").exists());
        let conn = rusqlite::Connection::open(&db).unwrap();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM machine_binding", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
        conn.execute_batch("CREATE TABLE fixture_marker(value TEXT)")
            .unwrap();
        drop(conn);
        let before = std::fs::read(&db).unwrap();
        prepare_core_store(root.path());
        assert_eq!(std::fs::read(&db).unwrap(), before);
    }

    async fn reply(stream: &mut TcpStream, request: Frame, ty: FrameType, body: Value) {
        let response = Frame::build(
            ty,
            Flags::new(false, Priority::Interactive, false),
            request.header.channel,
            request.header.epoch,
            request.header.corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        write_frame(stream, &response).await.unwrap();
    }

    #[tokio::test]
    async fn setup_bind_retries_only_transient_boot_errors_then_checks_status() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            for error in [
                serde_json::json!({"code": "module_warming"}),
                serde_json::json!({"code": "module_timeout"}),
                serde_json::json!({"code": "bind_busy", "detail": {"reason": "startup"}}),
            ] {
                let request = read_frame(&mut stream).await.unwrap().unwrap();
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(body["op"], "route.open");
                assert_eq!(body["identity"]["harness"], "opencode");
                assert_eq!(body["identity"]["session"], "hire-session");
                reply(&mut stream, request, FrameType::Error, error).await;
            }
            let request = read_frame(&mut stream).await.unwrap().unwrap();
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["identity"]["harness"], "opencode");
            assert_eq!(body["identity"]["session"], "hire-session");
            reply(
                &mut stream,
                request,
                FrameType::Response,
                serde_json::json!({"route_channel": 16, "route_epoch": 1}),
            )
            .await;
            let status = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(status.header.channel, 16);
            let body: Value = serde_json::from_slice(&status.body).unwrap();
            assert_eq!(body["method"], "manager.status");
            reply(
                &mut stream,
                status,
                FrameType::Response,
                serde_json::json!({"result": {"trackedSessions": 0}}),
            )
            .await;
        });
        let mut stream = TcpStream::connect(address).await.unwrap();
        let route = setup_route_open_with_identity(
            &mut stream,
            Path::new("/fixture"),
            1,
            "opencode",
            "hire-session",
        )
        .await;
        assert_eq!(route.channel, 16);
        assert_eq!(route.epoch, 1);
        server.await.unwrap();
    }

    #[tokio::test]
    #[should_panic(expected = "route.open should succeed")]
    async fn identity_bound_operation_route_does_not_retry_warming() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_frame(&mut stream).await.unwrap().unwrap();
            reply(
                &mut stream,
                request,
                FrameType::Error,
                serde_json::json!({"code": "module_warming"}),
            )
            .await;
        });
        let mut stream = TcpStream::connect(address).await.unwrap();
        route_open_with_identity(&mut stream, 1, "harness", "session").await;
    }

    #[tokio::test]
    #[should_panic(expected = "setup route.open should succeed")]
    async fn setup_bind_does_not_retry_permanent_errors() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_frame(&mut stream).await.unwrap().unwrap();
            reply(
                &mut stream,
                request,
                FrameType::Error,
                serde_json::json!({"code": "bind_busy", "detail": {"reason": "other"}}),
            )
            .await;
        });
        let mut stream = TcpStream::connect(address).await.unwrap();
        route_open(&mut stream, Path::new("/fixture"), 1).await;
    }
}
