#![forbid(unsafe_code)]

//! Real-daemon catalog and room compatibility tests.
//!
//! `#[ignore]` by default (shells out to build subc-core in ../subconscious and
//! binds loopback ports):
//!   cargo test -p prefrontal-core-module --features fault-seams,test-support --test e2e persona_lifecycle_e2e:: -- --ignored --nocapture --test-threads=1

use crate::common;

use std::{path::PathBuf, process::Stdio, time::Duration};

use prefrontal_test_support::TestDaemon as Child;
use serde_json::json;

use common::{
    connect_consumer, route_open, unique_temp_dir, wait_for_catalog, MODULE_ID, SETUP_TIMEOUT,
};

struct RealDaemon {
    #[allow(dead_code)]
    child: Child,
    rig: PathBuf,
    connection_file: PathBuf,
    data_home: PathBuf,
    _head_runner_stop: tokio::sync::oneshot::Sender<()>,
    /// Serves core's room delivery and stands in for the shared rooms hub.
    _bus: common::test_bus::TestBus,
}

impl RealDaemon {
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
    let subc_core = prefrontal_test_support::SubcDaemonBinary::build();
    let module_bin = crate::common::core_module_binary();
    // Warm-exec the freshly built module binary too (same assessment stall).
    prefrontal_test_support::warm_exec_fenced(&module_bin);
    assert!(module_bin.exists());

    let rig = unique_temp_dir("alfonso-persona-real-daemon");
    let config_dir = rig.join("config/cortexkit");
    let runtime_dir = rig.join("runtime");
    let data_home = rig.join("data");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&runtime_dir).unwrap();
    std::fs::create_dir_all(&data_home).unwrap();
    crate::common::prepare_core_store(&data_home);
    // Room creates wait for the shared rooms hub, which the test bus provides.
    let bus = common::test_bus::start(&rig).await;
    let mut module_env = json!({ "PREFRONTAL_CORE_DIAGNOSTICS": "1", "PREFRONTAL_CORE_PROJECTS_REGISTRY": "disabled" });
    bus.add_module_env(&mut module_env);

    let mut subc_jsonc = json!({
        "version": 1,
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

    let child = subc_core
        .command(&rig)
        .env("SUBC_PORT", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn real subc-core daemon");

    let connection_file = runtime_dir.join("subc-connection.json");
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    while !connection_file.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon did not publish a connection file within {SETUP_TIMEOUT:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    crate::common::host_rig::register_project_identity_stub(&connection_file).await;
    let (_, head_runner_stop) = common::head_runner::connect(&rig, &connection_file).await;

    RealDaemon {
        child,
        rig,
        connection_file,
        data_home,
        _head_runner_stop: head_runner_stop,
        _bus: bus,
    }
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_advertises_persona_ops_in_catalog() {
    let daemon = start_real_daemon().await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    let entry = wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let names: Vec<String> = entry["roles"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|r| r["operations"].as_array().cloned().unwrap_or_default())
        .filter_map(|o| o["name"].as_str().map(str::to_string))
        .collect();

    assert!(
        names.iter().any(|name| name == "persona.check"),
        "{names:?}"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn real_daemon_no_persona_compatibility() {
    let daemon = start_real_daemon().await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;

    let project_root = unique_temp_dir("alfonso-persona-compat-project");
    std::fs::create_dir_all(&project_root).unwrap();
    common::head_runner::set_project_root(&daemon.rig, &project_root);
    // No persona bundles.

    route_open(&mut consumer, &project_root, 1).await;
    common::ensure_head(
        &daemon.expected_store_db(MODULE_ID),
        "opencode",
        "session-1",
    );
    let route_channel = common::head_tool_route_open(
        &mut consumer,
        &daemon.expected_store_db(MODULE_ID),
        1,
        "opencode",
        "session-1",
    )
    .await;

    let created = common::tool_call(
        &mut consumer,
        route_channel,
        2,
        "room",
        "persona-compat-create",
        json!({"action":"create", "title":"E2E Room", "invitees":[]}),
    )
    .await;
    let room_id = common::head_runner::created_room_id(&created);
    // The create replies before the hub echo applies it; wait for the room.
    let deadline = tokio::time::Instant::now() + common::head_runner::ROOM_CREATE_ECHO_TIMEOUT;
    let mut corr = 3;
    let opened = loop {
        let reply = common::tool_call(
            &mut consumer,
            route_channel,
            corr,
            "room_wait",
            &format!("persona-compat-open-{corr}"),
            json!({"room_id":room_id, "budget_ms":0}),
        )
        .await;
        corr += 1;
        if !common::head_runner::room_still_creating(&reply, room_id) {
            break reply;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the hub echo never applied the room create: {reply}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(
        common::head_runner::tool_text(&opened).contains("E2E Room"),
        "{opened}"
    );

    let _ = std::fs::remove_dir_all(&project_root);
}
