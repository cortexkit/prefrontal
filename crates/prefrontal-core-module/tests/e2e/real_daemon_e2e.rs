#![forbid(unsafe_code)]

//! Real-daemon supervision proof for prefrontal-core: the standalone `subc-core`
//! binary reads a `subc.jsonc`, spawns + supervises `prefrontal-core-module` as a
//! child process it owns, and routes the `work.*` ops end-to-end against a real
//! SQLite store opened at the daemon-delivered path.
//!
//! This is the "is it actually a subc module" gate AND the store-contract proof:
//! a real subc-core process, launched as a user would, spawns the module from
//! config, injects SUBC_MODULE_ID, delivers the storage descriptor in
//! HELLO_ACK.storage, and supervises the child. We only drive the consumer.
//!
//! `#[ignore]` by default (shells out to build subc-core in ../subconscious and
//! binds loopback ports):
//!   cargo test -p prefrontal-core-module --test e2e real_daemon_e2e:: -- --ignored --nocapture --test-threads=1

use crate::common;

use std::{path::PathBuf, process::Stdio, time::Duration};

use prefrontal_test_support::TestDaemon as Child;
use serde_json::{json, Value};

use common::{
    connect_consumer, control_rpc_waiting, json_route_open_with_identity, raw_route_frame,
    route_open, setup_route_open_with_identity, unique_temp_dir, wait_for_catalog, work_op,
    MODULE_ID, OPERATOR_APP_HARNESS, SETUP_TIMEOUT,
};

// User-ask answers on this management route authenticate as its fixed bind session.
const MANAGEMENT_ROUTE_SESSION: &str = "session-1";

/// A real `subc-core` daemon process plus its isolated rig dir; killed on drop.
struct RealDaemon {
    #[allow(dead_code)]
    child: Child,
    rig: PathBuf,
    connection_file: PathBuf,
    data_home: PathBuf,
    _head_runner_stop: tokio::sync::oneshot::Sender<()>,
}

impl RealDaemon {
    /// The daemon's storage convention: <data_home>/cortexkit/<module_id>/store.db
    /// (one db per module; see subc-core daemon_config.rs). This is the path the
    /// daemon DELIVERS in HELLO_ACK.storage: distinct from the module's own
    /// dev-fallback filename, which is only used when no descriptor is delivered.
    fn expected_store_db(&self, module_id: &str) -> PathBuf {
        self.data_home
            .join("cortexkit")
            .join(module_id)
            .join("store.db")
    }
}

impl Drop for RealDaemon {
    fn drop(&mut self) {
        self.child.stop();
        let _ = std::fs::remove_dir_all(&self.rig);
    }
}

async fn start_real_daemon() -> RealDaemon {
    start_real_daemon_for_operator_test(None, false).await
}

async fn start_real_daemon_for_operator_test(
    operator_script: Option<&str>,
    operator_app: bool,
) -> RealDaemon {
    let daemon = start_real_daemon_with_operator_script(
        json!({
            "PREFRONTAL_CORE_DIAGNOSTICS": "1",
            "PREFRONTAL_CORE_PROJECTS_REGISTRY": "disabled",
        }),
        false,
        operator_script,
        operator_app,
        None,
    )
    .await;
    crate::common::host_rig::register_project_identity_stub(&daemon.connection_file).await;
    daemon
}

/// `module_data_home_in_rig` points the module's XDG_DATA_HOME into the rig, so
/// its own stderr log (daemon_log, under <data home>/cortexkit/prefrontal-core)
/// lands in the rig instead of the operator's real log.
async fn start_real_daemon_with_module_env(
    module_env: Value,
    module_data_home_in_rig: bool,
) -> RealDaemon {
    start_real_daemon_with_operator_script(module_env, module_data_home_in_rig, None, false, None)
        .await
}

async fn start_real_daemon_with_operator_script(
    mut module_env: Value,
    module_data_home_in_rig: bool,
    operator_script: Option<&str>,
    operator_app: bool,
    worktrees: Option<Value>,
) -> RealDaemon {
    let subc_core = if operator_script.is_some() || operator_app {
        prefrontal_test_support::SubcDaemonBinary::build_with_test_support()
    } else {
        prefrontal_test_support::SubcDaemonBinary::build()
    };
    let module_bin = crate::common::core_module_binary();
    // Warm-exec the freshly built module binary too (same assessment stall).
    prefrontal_test_support::warm_exec_fenced(&module_bin);
    assert!(module_bin.exists());

    let rig = unique_temp_dir("prefrontal-core-real-daemon");
    let config_dir = rig.join("config/cortexkit");
    let runtime_dir = rig.join("runtime");
    let data_home = rig.join("data");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&runtime_dir).unwrap();
    std::fs::create_dir_all(&data_home).unwrap();
    common::prepare_core_store(&data_home);
    if let Some(worktrees) = worktrees {
        // The confirmation test checks that the unrelated stored row stays put.
        // This daemon has no config.gate and therefore won't write it from a settings file.
        let db = common::rig_core_store(&rig);
        let store = prefrontal_core_store::open_migrated_for_tests(
            &prefrontal_core_store::dev_descriptor(MODULE_ID, db.to_string_lossy()),
        )
        .unwrap();
        prefrontal_core::manager::ManagerTaskStore::save_module_config(
            &store,
            "worktrees",
            &json!({"worktrees":worktrees}).to_string(),
            1,
        )
        .unwrap();
    }

    if module_data_home_in_rig {
        module_env["XDG_DATA_HOME"] = json!(data_home);
    }
    let mut subc_jsonc = json!({
        "version": 1,
        "port": 0,
        "privileged_operator_prompt": "log",
        "storage": { "backend": "sqlite", "data_home": data_home },
        "modules": {
            MODULE_ID: { "program": module_bin, "args": [], "env": module_env }
        }
    });
    common::head_runner::configure(&rig, &mut subc_jsonc);
    std::fs::write(
        config_dir.join("subc.jsonc"),
        serde_json::to_vec_pretty(&subc_jsonc).unwrap(),
    )
    .unwrap();

    let mut command = subc_core.command(&rig);
    if operator_app {
        command.env(
            "SUBC_TEST_OPERATOR_APP_HARNESS",
            common::OPERATOR_APP_HARNESS,
        );
    }
    if let Some(script) = operator_script {
        let path = rig.join("operator.script");
        std::fs::write(&path, script).unwrap();
        command
            .env("SUBC_TEST_OPERATOR_SCRIPT", path)
            .env("SUBC_TEST_OPERATOR_EVENTS", rig.join("operator.events"));
    }
    let child = command
        .env("SUBC_PORT", "0")
        // Both daemon streams go to a rig-local file: under the libtest harness
        // an inherited fd is indistinguishable from silence, which turned an
        // AddrInUse exit into a bare "no connection file within 10s" two steps
        // from its cause. The timeout panic now carries the daemon's own words.
        .stdout(Stdio::from(
            std::fs::File::create(rig.join("daemon.out")).unwrap(),
        ))
        .stderr(Stdio::from(
            std::fs::File::create(rig.join("daemon.err")).unwrap(),
        ))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn real subc-core daemon");

    let connection_file = runtime_dir.join("subc-connection.json");
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    while !connection_file.exists() {
        if tokio::time::Instant::now() >= deadline {
            let err = std::fs::read_to_string(rig.join("daemon.err")).unwrap_or_default();
            let out = std::fs::read_to_string(rig.join("daemon.out")).unwrap_or_default();
            panic!(
                "daemon did not publish a connection file within {SETUP_TIMEOUT:?}\n--- daemon stderr ---\n{err}\n--- daemon stdout ---\n{out}"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (_, head_runner_stop) = common::head_runner::connect(&rig, &connection_file).await;
    RealDaemon {
        child,
        rig,
        connection_file,
        data_home,
        _head_runner_stop: head_runner_stop,
    }
}

/// The daemon's log mode applies only to its own operations. Core's module
/// confirmation must still reach the provider, regardless of that config key.
#[tokio::test]
#[ignore = "builds the scripted subc daemon in ../subconscious and binds loopback ports"]
async fn operator_confirm_log_mode_still_prompts_and_core_obeys_each_answer() {
    let daemon = start_real_daemon_with_operator_script(
        json!({
            "PREFRONTAL_CORE_PROJECTS_REGISTRY":"disabled"
        }),
        true,
        Some("approve\ndecline"),
        false,
        Some(json!({"enabled": false})),
    )
    .await;
    common::host_rig::register_project_identity_stub(&daemon.connection_file).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    let route = route_open(&mut consumer, &daemon.rig, 1).await;
    // Store vacuum still requires confirmation. Worktree settings arrive separately at boot.
    let confirmed = raw_route_frame(
        &mut consumer,
        route,
        2,
        json!({
            "method":"store.vacuum", "params":{}
        }),
    )
    .await;
    assert_eq!(
        confirmed.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        String::from_utf8_lossy(&confirmed.body)
    );
    let confirmed: Value = serde_json::from_slice(&confirmed.body).unwrap();
    assert_eq!(confirmed["result"]["ok"], true, "{confirmed}");
    let declined = raw_route_frame(
        &mut consumer,
        route,
        3,
        json!({
            "method":"store.vacuum", "params":{}
        }),
    )
    .await;
    assert_eq!(declined.header.ty, subc_protocol::FrameType::Error);
    let declined: subc_protocol::ErrorBody = serde_json::from_slice(&declined.body).unwrap();
    assert_eq!(declined.code, "operator_declined");
    let connection = rusqlite::Connection::open_with_flags(
        daemon.expected_store_db(MODULE_ID),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let stored: String = connection
        .query_row(
            "SELECT value_json FROM module_config WHERE key = 'worktrees'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&stored).unwrap()["worktrees"],
        json!({"enabled":false})
    );
    let events = std::fs::read_to_string(daemon.rig.join("operator.events")).unwrap();
    let prompts: Vec<Value> = events
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|event: &Value| event["event"] == "prompt_shown")
        .collect();
    assert_eq!(
        prompts.len(),
        2,
        "log mode must not bypass module prompts: {events}"
    );
    for prompt in prompts {
        assert!(prompt["text"].as_str().unwrap().contains("store.vacuum"));
    }
}

/// The full supervision + store proof: a real subc-core spawns the module, it
/// HELLO-registers as a routable ManagementSurface exposing the work.* ops, and a
/// full ready/blocks/claim lifecycle round-trips through a real store opened at the
/// daemon-delivered path.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_subc_core_supervises_work_graph_and_round_trips() {
    let daemon = start_real_daemon_for_operator_test(None, true).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;

    let entry = wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    eprintln!(
        "[real-daemon] catalog entry: {}",
        serde_json::to_string(&entry).unwrap()
    );
    let exposes_create = entry["roles"].as_array().is_some_and(|roles| {
        roles.iter().any(|role| {
            role["operations"]
                .as_array()
                .is_some_and(|ops| ops.iter().any(|op| op["name"] == "work.create"))
        })
    });
    assert!(
        exposes_create,
        "module must expose work.create in its catalog roles: {entry}"
    );

    let project_root = unique_temp_dir("prefrontal-core-real-daemon-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let route_channel = setup_route_open_with_identity(
        &mut consumer,
        &project_root,
        1,
        OPERATOR_APP_HARNESS,
        MANAGEMENT_ROUTE_SESSION,
    )
    .await;

    // Create A and B; A blocks B.
    let a = work_op(
        &mut consumer,
        route_channel,
        2,
        "work.create",
        json!({ "type": "task", "title": "A" }),
    )
    .await;
    let b = work_op(
        &mut consumer,
        route_channel,
        3,
        "work.create",
        json!({ "type": "task", "title": "B" }),
    )
    .await;
    let a_id = a["id"].as_str().unwrap().to_string();
    let b_id = b["id"].as_str().unwrap().to_string();
    assert!(a_id.starts_with("wi_"), "minted id shape: {a_id}");
    assert_eq!(a["status"], "open");

    work_op(
        &mut consumer,
        route_channel,
        4,
        "work.add_dep",
        json!({ "fromID": a_id, "toID": b_id, "type": "blocks" }),
    )
    .await;

    // B is not ready until A is done; list_ready returns only A.
    let ready = work_op(
        &mut consumer,
        route_channel,
        5,
        "work.list_ready",
        json!({}),
    )
    .await;
    let ready_ids: Vec<&str> = ready
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["id"].as_str().unwrap())
        .collect();
    assert_eq!(ready_ids, vec![a_id.as_str()], "only A is ready");
    let b_ready = work_op(
        &mut consumer,
        route_channel,
        6,
        "work.is_ready",
        json!({ "id": b_id }),
    )
    .await;
    assert_eq!(b_ready, json!(false));

    // Finish A → B becomes ready.
    work_op(
        &mut consumer,
        route_channel,
        7,
        "work.set_status",
        json!({ "id": a_id, "status": "done" }),
    )
    .await;
    let b_ready2 = work_op(
        &mut consumer,
        route_channel,
        8,
        "work.is_ready",
        json!({ "id": b_id }),
    )
    .await;
    assert_eq!(b_ready2, json!(true), "B ready after A done");

    // Two workers race to claim B → exactly one wins.
    let first = work_op(
        &mut consumer,
        route_channel,
        9,
        "work.claim",
        json!({ "id": b_id, "worker": "w1", "leafClaimer": true }),
    )
    .await;
    let second = work_op(
        &mut consumer,
        route_channel,
        10,
        "work.claim",
        json!({ "id": b_id, "worker": "w2", "leafClaimer": true }),
    )
    .await;
    assert_eq!(first["ok"], json!(true), "first claim wins");
    assert_eq!(second["ok"], json!(false), "second claim loses");
    assert_eq!(second["reason"], "conflict");

    let got = work_op(
        &mut consumer,
        route_channel,
        11,
        "work.get",
        json!({ "id": b_id }),
    )
    .await;
    assert_eq!(got["claimedBy"], "w1");
    assert_eq!(got["status"], "in_progress");

    // STORE MILESTONE: the round-trip above already proves the store served its
    // writes; this asserts the db physically opened at the daemon-DELIVERED path
    // (subc.jsonc storage -> HELLO_ACK.storage -> open), not the dev fallback.
    let store_db = daemon.expected_store_db(MODULE_ID);
    eprintln!(
        "[real-daemon] work-graph store db at: {}",
        store_db.display()
    );
    assert!(
        store_db.exists(),
        "work-graph store must open at the daemon-delivered path {}",
        store_db.display()
    );

    let _ = std::fs::remove_dir_all(&project_root);
}

/// The production default on a daemon that enforces required capabilities
/// and has no module providing `project-identity/v1`: prefrontal-core
/// declares that capability `need: required`, so the daemon refuses every
/// `route.open` to it with a retryable `module_warming` before the module
/// sees the bind. The refusal is asserted exactly as the daemon words it.
///
/// This test used to prove the no-entorhinal fallback end to end (a bind
/// stamped with the provisional directory-derived project id). An enforcing
/// daemon never lets a bind reach that fallback, but the fallback code and its
/// unit tests stay: installations whose daemon does not enforce required
/// capabilities still depend on it until `ck setup` installs entorhinal
/// everywhere, which subconscious will announce.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_without_a_project_identity_provider_refuses_route_open_as_warming() {
    // No project-identity stub and no registry switch: the production default.
    let daemon =
        start_real_daemon_with_module_env(json!({ "PREFRONTAL_CORE_DIAGNOSTICS": "1" }), true)
            .await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("prefrontal-core-real-daemon-no-project-identity");
    std::fs::create_dir_all(&project_root).unwrap();
    let frame = control_rpc_waiting(
        &mut consumer,
        100,
        json_route_open_with_identity("prefrontal-core-e2e", "session-1"),
        SETUP_TIMEOUT,
    )
    .await;
    assert_eq!(
        frame.header.ty,
        subc_protocol::FrameType::Error,
        "route.open must be refused: {}",
        String::from_utf8_lossy(&frame.body)
    );
    let refusal: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(
        refusal,
        json!({
            "code": "module_warming",
            "message": format!("module_id '{MODULE_ID}' requires capability 'project-identity/v1', which no registered module provides; retry"),
            "detail": {
                "reason": "required_capability_unprovided",
                "capability": "project-identity/v1"
            }
        })
    );

    let _ = std::fs::remove_dir_all(&project_root);
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_disabled_registry_opens_route_without_project_identity_provider() {
    let daemon = start_real_daemon_with_module_env(
        json!({ "PREFRONTAL_CORE_PROJECTS_REGISTRY": "disabled" }),
        true,
    )
    .await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    let project_root = unique_temp_dir("prefrontal-core-disabled-registry");
    std::fs::create_dir_all(&project_root).unwrap();
    let _route = route_open(&mut consumer, &project_root, 1).await;
    let _ = std::fs::remove_dir_all(&project_root);
}

/// Prefrontal registers before it runs its store steps. While those hold up the start, the
/// daemon refuses new routes itself; once they are done, the same request succeeds.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_refuses_route_open_as_warming_until_the_store_steps_are_done() {
    let daemon = start_real_daemon_with_module_env(
        json!({ "PREFRONTAL_CORE_PROJECTS_REGISTRY": "disabled" }),
        true,
    )
    .await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    // Startup writes to the store, so it can't finish while another connection
    // holds the write lock.
    let writer = rusqlite::Connection::open(daemon.expected_store_db(MODULE_ID)).unwrap();
    writer.busy_timeout(SETUP_TIMEOUT).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let restarted = control_rpc_waiting(
        &mut consumer,
        1,
        json!({ "op": "supervisor.restart", "module_id": MODULE_ID }),
        SETUP_TIMEOUT,
    )
    .await;
    assert_eq!(
        restarted.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        String::from_utf8_lossy(&restarted.body)
    );

    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    let mut corr = 100;
    let refusal = loop {
        let frame = control_rpc_waiting(
            &mut consumer,
            corr,
            json_route_open_with_identity("prefrontal-core-e2e", "session-1"),
            SETUP_TIMEOUT,
        )
        .await;
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_ne!(
            body["code"], "bind_busy",
            "the daemon must not ask a prefrontal that isn't ready"
        );
        if body["detail"]["reason"] == "declared_not_ready" {
            break body;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the restarted module never registered as not ready: {body}"
        );
        corr += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(refusal["code"], "module_warming", "{refusal}");
    writer.execute_batch("ROLLBACK").unwrap();

    let project_root = unique_temp_dir("prefrontal-core-warming");
    std::fs::create_dir_all(&project_root).unwrap();
    let _route = route_open(&mut consumer, &project_root, 2).await;
    let _ = std::fs::remove_dir_all(&project_root);
}

/// The module-level error contract holds through a real daemon: an unknown method
/// on the route channel returns a canonical `unknown_method` Error frame.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_unknown_method_returns_error_frame() {
    let daemon = start_real_daemon().await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("prefrontal-core-real-daemon-err");
    std::fs::create_dir_all(&project_root).unwrap();
    let route_channel = route_open(&mut consumer, &project_root, 1).await;

    let frame = raw_route_frame(
        &mut consumer,
        route_channel,
        2,
        json!({ "method": "does.not.exist", "params": {} }),
    )
    .await;
    assert_eq!(
        frame.header.ty,
        subc_protocol::FrameType::Error,
        "unknown method must return an Error frame"
    );
    let body: subc_protocol::ErrorBody = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body.code, "unknown_method");

    let _ = std::fs::remove_dir_all(&project_root);
}

/// Work-graph referential integrity is enforced module-side (moved off the TS tool
/// layer in the plugin cutover): a bad parent on create, and a self-link or an
/// unknown endpoint on add_dep, all return an `invalid_request` Error frame through
/// a real daemon; never a silent or store-level failure.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_work_graph_integrity_rejections() {
    let daemon = start_real_daemon_for_operator_test(None, true).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("prefrontal-core-real-daemon-integrity");
    std::fs::create_dir_all(&project_root).unwrap();
    let route_channel = setup_route_open_with_identity(
        &mut consumer,
        &project_root,
        1,
        OPERATOR_APP_HARNESS,
        MANAGEMENT_ROUTE_SESSION,
    )
    .await;

    // A real item to anchor the valid endpoint cases.
    let a = work_op(
        &mut consumer,
        route_channel,
        2,
        "work.create",
        json!({ "type": "task", "title": "A" }),
    )
    .await;
    let a_id = a["id"].as_str().unwrap().to_string();

    // Asserts the op returns an invalid_request Error frame.
    async fn expect_invalid(
        consumer: &mut tokio::net::TcpStream,
        route_channel: common::TestRoute,
        corr: u64,
        method: &str,
        params: serde_json::Value,
    ) {
        let frame = raw_route_frame(
            consumer,
            route_channel,
            corr,
            json!({ "method": method, "params": params }),
        )
        .await;
        assert_eq!(
            frame.header.ty,
            subc_protocol::FrameType::Error,
            "{method} should reject: {}",
            String::from_utf8_lossy(&frame.body)
        );
        let body: subc_protocol::ErrorBody = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(body.code, "invalid_request", "{method} rejection code");
    }

    // create with an unknown parent → rejected.
    expect_invalid(
        &mut consumer,
        route_channel,
        3,
        "work.create",
        json!({ "type": "task", "title": "orphan", "parentID": "wi_nope" }),
    )
    .await;

    // add_dep self-link (A → A) → rejected.
    expect_invalid(
        &mut consumer,
        route_channel,
        4,
        "work.add_dep",
        json!({ "fromID": a_id, "toID": a_id, "type": "blocks" }),
    )
    .await;

    // add_dep with an unknown source → rejected.
    expect_invalid(
        &mut consumer,
        route_channel,
        5,
        "work.add_dep",
        json!({ "fromID": "wi_nope", "toID": a_id, "type": "blocks" }),
    )
    .await;

    // add_dep with an unknown target (valid source) → rejected.
    expect_invalid(
        &mut consumer,
        route_channel,
        6,
        "work.add_dep",
        json!({ "fromID": a_id, "toID": "wi_nope", "type": "blocks" }),
    )
    .await;

    let _ = std::fs::remove_dir_all(&project_root);
}

/// Core serves work and peer messages on the same module. Two heads round-trip
/// a message through their runner routes: send, list, read, and discard.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_subc_core_serves_peer_messages_on_the_same_surface() {
    // Peer messages live within a project, so the heads' scopes need an
    // approved project root: this rig serves one through its registry.
    let mut rig = crate::common::host_rig::Rig::start_with_projects_registry(
        "real-daemon-peer",
        "provider-primary",
        crate::common::host_rig::HostState::default(),
        |root| {
            super::manager_llm_runner_substrate_e2e::init_git_project_at(root);
        },
    )
    .await;
    let store = rig.core_store_path();
    let consumer = &mut rig.consumer;

    let entry = wait_for_catalog(consumer, MODULE_ID, SETUP_TIMEOUT).await;
    // The single surface advertises BOTH work.* and peer.* ops.
    let names: Vec<String> = entry["roles"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|r| r["operations"].as_array().cloned().unwrap_or_default())
        .filter_map(|o| o["name"].as_str().map(str::to_string))
        .collect();
    assert!(names.iter().any(|n| n == "work.create"), "work.* present");
    assert!(
        names.iter().any(|n| n == "peer.enqueue_message"),
        "peer.* present"
    );

    // Peer messages run within a project. As in production, the sender is the
    // project's head and the recipient another Alfonso hired into the project
    // (a project has one head).
    let project = crate::common::host_rig::E2E_SINGLE_ROOT_PROJECT_ID;
    common::ensure_project_head(&store, "opencode", "ses_mc", project);
    common::ensure_project_hiree(&store, "opencode", "ses_main", project);
    let connection = rusqlite::Connection::open(&store).unwrap();
    let recipient: String = connection.query_row(
        "SELECT agent_id FROM agent WHERE json_extract(residence_address_json,'$.session')='ses_main' AND terminal_reason IS NULL",
        [], |row| row.get(0),
    ).unwrap();
    let (sender, sender_open) =
        common::head_tool_route_open_with_reply(consumer, &store, 2, "opencode", "ses_mc").await;
    let receiver = common::head_tool_route_open(consumer, &store, 3, "opencode", "ses_main").await;
    let enqueued = common::tool_call(
        consumer,
        sender,
        4,
        "peer_send",
        "wire-peer-send",
        json!({"agent_id":recipient,"message":"hello over the wire"}),
    )
    .await;
    if enqueued["isError"] == true {
        // Peer messages need the heads' scopes stamped with a folder and project;
        // show what core recorded for them and what the daemon holds.
        let reader = crate::scope_owner_e2e::connect_reader(&rig.daemon.connection_file).await;
        let sender_ref: String = connection
            .query_row(
                "SELECT scope_ref FROM session_scope WHERE bound_session='opencode:ses_mc'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let described = reader
            .scope_describe(crate::scope_owner_e2e::core_owner(), sender_ref)
            .await;
        eprintln!("daemon scope.describe for the sender: {described:?}");
        eprintln!(
            "project root {}\nsender route.open reply: {sender_open}\nsession_scope: {}\nrunner_head_binding: {}",
            rig.project_root.display(),
            dump_rows(&connection, "SELECT * FROM session_scope"),
            dump_rows(
                &connection,
                "SELECT agent_id, harness, native_session, project_root FROM runner_head_binding"
            ),
        );
    }
    let text = common::head_runner::tool_text(&enqueued);
    let pmid = text
        .split_whitespace()
        .find_map(|part| part.strip_prefix("pmid="))
        .expect("send receipt names its message");
    assert!(pmid.starts_with("pm_"), "{text}");
    assert_ne!(
        pmid, "wire-peer-send",
        "the call key is only a retry identity"
    );
    let attempts: i64 = connection
        .query_row(
            "SELECT attempts FROM peer_messages WHERE id=?1",
            [pmid],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 0);

    let inbox = common::tool_call(
        consumer,
        receiver,
        5,
        "peer_inbox",
        "wire-peer-list",
        json!({"action":"list"}),
    )
    .await;
    let rows = common::head_runner::tool_text(&inbox);
    let row = rows
        .lines()
        .find(|line| line.starts_with(&format!("{pmid}\t")))
        .expect("recipient sees the message");
    let columns: Vec<_> = row.split('\t').collect();
    assert_eq!(columns[2], "medium");
    assert_eq!(columns[4], "unread");
    assert!(
        rows.lines().any(|line| line == "showing 1-1 of 1"),
        "{rows}"
    );
    assert!(!rows.contains("messages under another scope"), "{rows}");
    assert!(
        !names.iter().any(|n| n == "peer.claim_undelivered"),
        "the old claim wire op is retired"
    );

    let read = common::tool_call(
        consumer,
        receiver,
        6,
        "peer_inbox",
        "wire-peer-read",
        json!({"action":"read","pmid":pmid}),
    )
    .await;
    let read = common::head_runner::tool_text(&read);
    assert!(
        read.lines().next().unwrap().ends_with("state=read"),
        "{read}"
    );
    assert!(
        read.lines().any(|line| line == "hello over the wire"),
        "{read}"
    );
    let discarded = common::tool_call(
        consumer,
        receiver,
        7,
        "peer_inbox",
        "wire-peer-discard",
        json!({"action":"discard","pmid":pmid}),
    )
    .await;
    assert_eq!(
        common::head_runner::tool_text(&discarded),
        format!("discarded {pmid}")
    );
    let empty = common::tool_call(
        consumer,
        receiver,
        8,
        "peer_inbox",
        "wire-peer-empty",
        json!({"action":"list","state":"all"}),
    )
    .await;
    assert!(
        common::head_runner::tool_text(&empty)
            .lines()
            .any(|line| line == "Inbox empty."),
        "{empty}"
    );
}

/// Record and resolve an ask through the real daemon, checking that repeated
/// answers are idempotent and conflicting answers are refused.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_subc_core_serves_ask_on_the_same_surface() {
    use prefrontal_core::ask::{store::AskStore, types::AskAnswerKind};
    use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};

    let daemon = start_real_daemon_for_operator_test(None, true).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("prefrontal-core-real-daemon-ask");
    std::fs::create_dir_all(&project_root).unwrap();
    common::head_runner::set_project_root(&daemon.rig, &project_root);
    let daemon_key_channel = route_open(&mut consumer, &project_root, 1).await;
    let operator_channel = common::route_open_with_identity(
        &mut consumer,
        8,
        common::OPERATOR_APP_HARNESS,
        MANAGEMENT_ROUTE_SESSION,
    )
    .await;

    // Record a user-ask carrying options -> answer_kind derives to "single".
    common::ensure_head(
        &daemon.expected_store_db(MODULE_ID),
        "opencode",
        MANAGEMENT_ROUTE_SESSION,
    );
    let route_channel = common::head_tool_route_open(
        &mut consumer,
        &daemon.expected_store_db(MODULE_ID),
        1,
        "opencode",
        MANAGEMENT_ROUTE_SESSION,
    )
    .await;
    let rec = common::tool_call(
        &mut consumer,
        route_channel,
        2,
        "ask",
        "wire-ask-create",
        json!({
            "action": "create",
            "question": "Pick a release lane",
            "default_decision": "stable",
            "why_it_matters": "The lane decides which build users get.",
            "scope": "This release",
            "reversibility": 0.8,
            "options": ["stable", "canary"],
            "recommended": "stable"
        }),
    )
    .await;
    let request_id = common::head_runner::filed_ask_id(&rec);
    let db = AlfonsoCoreStore::open_read_only(&dev_descriptor(
        MODULE_ID,
        daemon.expected_store_db(MODULE_ID).to_string_lossy(),
    ))
    .unwrap();
    let ask = db
        .get(request_id)
        .unwrap()
        .expect("parked ask recorded by the head tool");
    assert!(ask.answered_at.is_none());
    assert_eq!(ask.asker_session_id, MANAGEMENT_ROUTE_SESSION);
    assert_eq!(ask.answer_kind, AskAnswerKind::Single);

    let updated = common::tool_call(
        &mut consumer,
        route_channel,
        7,
        "ask",
        "wire-ask-update",
        json!({
            "action": "update",
            "id": request_id,
            "question": "Pick a lane after the restart",
            "context": "The restart finished",
        }),
    )
    .await;
    assert!(
        common::head_runner::tool_text(&updated)
            .starts_with(&format!("{request_id} · updated in place (revision 2)")),
        "{updated}"
    );
    let updated = db.get(request_id).unwrap().unwrap();
    assert_eq!(updated.request_id, request_id);
    assert_eq!(updated.question, "Pick a lane after the restart");
    assert_eq!(updated.options, ask.options);
    assert_eq!(updated.default_decision.as_deref(), Some("stable"));
    assert_eq!(updated.reversibility, Some(0.8));
    assert_eq!(updated.answer_kind, AskAnswerKind::Single);

    let refused = raw_route_frame(
        &mut consumer,
        daemon_key_channel,
        9,
        json!({"method": "agent.details", "params": {"agentId": "agent_missing"}}),
    )
    .await;
    assert_eq!(refused.header.ty, subc_protocol::FrameType::Error);
    let refusal: Value = serde_json::from_slice(&refused.body).unwrap();
    assert_eq!(refusal["code"], "operator_carrier_required", "{refusal}");

    // Answer; then the same answer is idempotent, a different one conflicts.
    let answered = work_op(
        &mut consumer,
        operator_channel,
        3,
        "ask.persist_answer",
        json!({ "requestID": request_id, "answer": "stable" }),
    )
    .await;
    assert_eq!(answered["ok"], json!(true));
    assert_eq!(answered["alreadyAnswered"], json!(false));

    let again = work_op(
        &mut consumer,
        operator_channel,
        4,
        "ask.persist_answer",
        json!({ "requestID": request_id, "answer": "stable" }),
    )
    .await;
    assert_eq!(again["alreadyAnswered"], json!(true));

    let conflict = work_op(
        &mut consumer,
        operator_channel,
        5,
        "ask.persist_answer",
        json!({ "requestID": request_id, "answer": "canary" }),
    )
    .await;
    assert_eq!(conflict["ok"], json!(false));
    assert_eq!(conflict["code"], "conflict");

    // The answered ask is no longer pending for its asker.
    let pending = common::tool_call(
        &mut consumer,
        route_channel,
        6,
        "ask",
        "wire-ask-list",
        json!({ "action":"list" }),
    )
    .await;
    assert_eq!(
        common::head_runner::tool_text(&pending),
        "No outstanding parked questions."
    );

    let _ = std::fs::remove_dir_all(&project_root);
}
/// A domain error (claiming an unknown item) crosses the wire as a structured
/// result, not a transport error: claim returns `{ ok: false, reason: not_found }`.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_claim_unknown_item_is_not_found_result() {
    let daemon = start_real_daemon_for_operator_test(None, true).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("prefrontal-core-real-daemon-claim");
    std::fs::create_dir_all(&project_root).unwrap();
    let route_channel = setup_route_open_with_identity(
        &mut consumer,
        &project_root,
        1,
        OPERATOR_APP_HARNESS,
        MANAGEMENT_ROUTE_SESSION,
    )
    .await;

    let result = work_op(
        &mut consumer,
        route_channel,
        2,
        "work.claim",
        json!({ "id": "wi_nope", "worker": "w1" }),
    )
    .await;
    assert_eq!(result["ok"], json!(false));
    assert_eq!(result["reason"], "not_found");

    let _ = std::fs::remove_dir_all(&project_root);
}

/// Exercises the Swift observability contract through the real daemon. The fixture rows are
/// inserted directly because the rig intentionally runs without model providers; every read still
/// crosses subc-core and the live module process.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_serves_observability_read_ops() {
    let daemon = start_real_daemon_for_operator_test(None, true).await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    let entry = wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    let operations = entry["roles"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|role| role["operations"].as_array().into_iter().flatten())
        .filter_map(|operation| operation["name"].as_str())
        .collect::<Vec<_>>();
    for operation in [
        "athena.list_consults",
        "athena.get_consult",
        "observe.recent_runs",
    ] {
        assert!(
            operations.contains(&operation),
            "catalog omitted {operation}"
        );
    }

    let project_root = unique_temp_dir("alfonso-observe-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let route = route_open(&mut consumer, &project_root, 700).await;
    let operator_route = common::route_open_with_identity(
        &mut consumer,
        707,
        common::OPERATOR_APP_HARNESS,
        MANAGEMENT_ROUTE_SESSION,
    )
    .await;
    let db = daemon.expected_store_db(MODULE_ID);
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.busy_timeout(Duration::from_secs(2)).unwrap();
    // Anchor every synthetic timestamp at the current clock: the module's retention
    // maintenance prunes terminal consults (30d) and observe runs (14d) on the recovery
    // cadence, so epoch-adjacent literals made this test flake whenever a cadence tick
    // landed between the inserts and the reads.
    let base = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        - 10_000;
    let plan = json!({
        "requestedPlan": {
            "schema": 1, "class": "AUDIT", "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted",
            "panel_spec": { "size": 1, "iq_floor": 70, "diversity": "none", "class": "AUDIT" },
            "gather": true
        },
        "executedPlan": {
            "schema": 1, "class": "AUDIT", "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted",
            "panel_spec": { "size": 1, "iq_floor": 70, "diversity": "none", "class": "AUDIT" },
            "gather": true
        },
        "requestedPanelOfOne": true,
        "clamps": []
    });
    conn.execute(
        // Fresh rig stores are born post-cutover, so raw consult inserts must
        // satisfy the identity trigger exactly as production writers do.
        "INSERT INTO consult
         (consult_id,caller_kind,caller_session,caller_directory,prompt_json,classified_plan_json,
          resolved_scope_json,phase,phase_epoch,round,next_unit_seq,created_at,updated_at,terminal_reason,
          caller_origin_dir,caller_project_id,caller_project_id_provisional,
          caller_project_id_provisional_since, effective_config_json)
         VALUES ('ct_wire','primary','session-1',?1,?2,?3,'{}','done',4,-1,2,?4,?5,'completed',
                 ?1,'pj-test-observability',0,NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
        rusqlite::params![
            project_root.to_string_lossy(),
            json!({ "prompt": format!("{} tail", "Q".repeat(200)), "panelSpecOverride": null }).to_string(),
            plan.to_string(),
            base,
            base + 1_000,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO classify_attempt
         (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at)
         VALUES ('ct_wire',?1,NULL,0,'attempt-classify',?2)",
        rusqlite::params![plan["requestedPlan"].to_string(), base + 1],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO panel_round
         (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
         VALUES ('ct_wire',0,?1,'[]','panel-decision',1,?2)",
        rusqlite::params![
            json!([{ "routeKey": "anthropic/claude", "promptParams": {}, "family": "claude" }]).to_string(),
            base + 100,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,input_evidence_watermark,
           payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at,settled_at)
          VALUES ('attempt-member','ct_wire','verdict','fanout',0,'slot0:anthropic/claude',1,2,1,'digest',
                 'session:member/opaque','send-member','replied',?1,?2,?3,?4)",
        rusqlite::params![
            base + 600,
            base + 200,
            base + 201,
            base + 500,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt_body VALUES ('attempt-member',?1)",
        [json!({ "model": { "provider": "anthropic", "model": "claude" } }).to_string()],
    )
    .unwrap();
    let verdict = json!({
        "member_id": "slot0:anthropic/claude", "round": 0, "verdict_status": "final",
        "based_on": "P0", "claims": [{ "id": "claim-1" }], "residual_gaps": [],
        "narrative": format!("{} tail", "V".repeat(500))
    });
    conn.execute(
        "INSERT INTO member_verdict
         (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
         VALUES ('ct_wire',0,'slot0:anthropic/claude','attempt-member',?1,1,'{}',?2)",
        rusqlite::params![verdict.to_string(), base + 500],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult_evidence
         (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
         VALUES ('ct_wire','ev-1',1,'snippet','{}','member','fingerprint',?1)",
        [base + 300],
    )
    .unwrap();
    let synthesis = json!({
        "header": { "sentinels": ["evidence_insufficient"] },
        "narrative": format!("{} tail", "S".repeat(500))
    });
    conn.execute(
        "INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at)
         VALUES ('ct_wire','attempt-member',?1,1,?2)",
        rusqlite::params![synthesis.to_string(), base + 600],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO consult
         (consult_id,caller_kind,caller_session,caller_directory,prompt_json,classified_plan_json,
          resolved_scope_json,phase,phase_epoch,round,next_unit_seq,created_at,updated_at,terminal_reason,
          caller_origin_dir,caller_project_id,caller_project_id_provisional,
          caller_project_id_provisional_since, effective_config_json)
         VALUES ('ct_newer','primary','session-1',?1,?2,?3,'{}','done',2,-1,1,?4,?5,'completed',
                 ?1,'pj-test-observability',0,NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
        rusqlite::params![
            project_root.to_string_lossy(),
            json!({ "prompt": format!("{} tail", "Q".repeat(200)), "panelSpecOverride": null }).to_string(),
            plan.to_string(),
            base + 1_100,
            base + 1_200,
        ],
    )
    .unwrap();
    for (kind, key, session, started, state) in [
        (
            "oneshot",
            "check-1",
            "session:one/opaque",
            base + 2_000,
            "ok",
        ),
        (
            "gather",
            "gather-gap",
            "session:gather/deleted",
            base + 2_100,
            "failed",
        ),
        (
            "gather",
            "gather-2",
            "session:gather/opaque",
            base + 2_200,
            "ok",
        ),
    ] {
        conn.execute(
            "INSERT INTO observe_runs
             (kind,run_key,session_id,project_root,model,started_at_ms,finished_at_ms,state,detail_json)
             VALUES (?1,?2,?3,?4,'openai/gpt-5',?5,?5+10,?6,?7)",
            rusqlite::params![
                kind,
                key,
                session,
                project_root.to_string_lossy(),
                started,
                state,
                json!({ "preview": format!("{} tail", "R".repeat(500)) }).to_string(),
            ],
        )
        .unwrap();
    }
    conn.execute("DELETE FROM observe_runs WHERE run_key='gather-gap'", [])
        .unwrap();
    drop(conn);

    let first = work_op(
        &mut consumer,
        operator_route,
        701,
        "athena.list_consults",
        json!({ "limit": 1 }),
    )
    .await;
    assert_eq!(
        first["consults"][0]["questionPreview"]
            .as_str()
            .unwrap()
            .len(),
        200
    );
    assert!(first["nextCursor"].is_string());
    let second = work_op(
        &mut consumer,
        operator_route,
        702,
        "athena.list_consults",
        json!({ "cursor": first["nextCursor"], "limit": 1 }),
    )
    .await;
    assert_eq!(second["consults"][0]["consultId"], "ct_wire");
    assert!(second["nextCursor"].is_null());
    let detail = work_op(
        &mut consumer,
        route,
        703,
        "athena.get_consult",
        json!({ "consultId": "ct_wire" }),
    )
    .await;
    assert_eq!(
        detail["attempts"][0]["projectRoot"],
        project_root.to_string_lossy().as_ref()
    );
    // The op serves the WIRE session form (bind-identity wrapped) so transcript
    // readers bind with the row verbatim.
    assert_eq!(
        detail["attempts"][0]["sessionId"],
        "alfonso:session:member/opaque"
    );
    assert_eq!(
        detail["verdicts"][0]["verdictPreview"]
            .as_str()
            .unwrap()
            .len(),
        500
    );
    assert_eq!(
        detail["synthesis"]["resultPreview"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        500
    );

    let recent = work_op(
        &mut consumer,
        route,
        704,
        "observe.recent_runs",
        json!({ "limit": 1 }),
    )
    .await;
    assert!(recent["nextCursor"].is_string());
    assert_eq!(
        recent["runs"][0]["projectRoot"],
        project_root.to_string_lossy().as_ref()
    );
    let next = work_op(
        &mut consumer,
        route,
        705,
        "observe.recent_runs",
        json!({ "cursor": recent["nextCursor"], "limit": 10 }),
    )
    .await;
    let ordinals = [
        recent["runs"][0]["ordinal"].as_i64().unwrap(),
        next["runs"][0]["ordinal"].as_i64().unwrap(),
    ];
    assert_eq!(
        ordinals[0] - ordinals[1],
        2,
        "deleted ordinal remains gap-detectable"
    );
    let gathers = work_op(
        &mut consumer,
        route,
        706,
        "observe.recent_runs",
        json!({ "kind": "gather", "limit": 10 }),
    )
    .await;
    assert_eq!(gathers["runs"].as_array().unwrap().len(), 1);
    assert_eq!(gathers["runs"][0]["kind"], "gather");

    eprintln!(
        "ATHENA_LIST_CAPTURE={}",
        serde_json::to_string(&first).unwrap()
    );
    eprintln!(
        "ATHENA_DETAIL_CAPTURE={}",
        serde_json::to_string(&detail).unwrap()
    );
    eprintln!(
        "OBSERVE_RUNS_CAPTURE={}",
        serde_json::to_string(&recent).unwrap()
    );
    let _ = std::fs::remove_dir_all(project_root);
}

/// Every row `sql` returns, one per line, for a failure message.
fn dump_rows(connection: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = connection.prepare(sql).unwrap();
    let names: Vec<String> = statement
        .column_names()
        .into_iter()
        .map(str::to_owned)
        .collect();
    statement
        .query_map([], |row| {
            Ok(names
                .iter()
                .enumerate()
                .map(|(index, name)| {
                    format!(
                        "{name}={:?}",
                        row.get::<_, rusqlite::types::Value>(index).unwrap()
                    )
                })
                .collect::<Vec<_>>()
                .join(" "))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect::<Vec<_>>()
        .join("\n")
}
