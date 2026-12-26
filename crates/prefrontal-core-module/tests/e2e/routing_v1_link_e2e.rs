#![forbid(unsafe_code)]

//! Core's routing link, proven against the real routing module.
//!
//! routing/v1 admits a `route.select` for a consumer only from that consumer's
//! owner: the module that declared it, as the daemon attests the caller. Core
//! declares `mason` (among others) and sends its unpinned Broca selections on
//! routing/v1, so every one of them depends on routing seeing core's routing
//! link as `reserved:prefrontal-core`. If the daemon stamped it `unattested`
//! or `direct`, every such selection would be refused `consumer_not_owned`.
//!
//! Here a real `subc-core` supervises the real prefrontal-core and
//! prefrontal-routing binaries, with the Claustrum and Fusiform stand-ins
//! routing reads before it selects (shared with routing's own real-daemon
//! tests). Core launches an unpinned Broca mason, which makes core itself send
//! a routing/v1 select for consumer `mason`; routing records the admitted
//! decision with the principal it saw, and the test reads that row. A select
//! for `mason` from the test's own, unattested connection is refused, which
//! shows the admission check is live.
//!
//! The test uses `ck-striatum` from the sibling build cache. Override it with
//! `CK_PREFRONTAL_ROUTING_BIN` when testing a specific executable:
//!   cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all routing_v1_link_e2e::

use crate::common;

use std::path::Path;
use std::time::Duration;

use common::host_rig::{
    spawn_single_root_entorhinal, start_reserved_core_daemon_with_projects_and_supervised_modules,
};
use common::{
    connect_consumer, control_rpc, raw_route_frame, rig_core_store, unique_temp_dir,
    wait_for_catalog, TestRoute, MODULE_ID, SETUP_TIMEOUT,
};
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::{json, Value};
use subc_protocol::{BindIdentity, FrameType, RouteTarget};

#[path = "../support/routing/daemon_fixtures.rs"]
mod routing_daemon_fixtures;

const ROUTING_MODULE_ID: &str = "striatum";

/// Restart routing after the stand-ins registered, so its first credential and
/// catalog reads find them, and wait until its health reports both reached.
async fn wait_until_routing_selects(consumer: &mut tokio::net::TcpStream) {
    wait_for_catalog(consumer, "claustrum", SETUP_TIMEOUT).await;
    wait_for_catalog(consumer, "fusiform", SETUP_TIMEOUT).await;
    wait_for_catalog(consumer, ROUTING_MODULE_ID, SETUP_TIMEOUT).await;
    let restarted = control_rpc(
        consumer,
        5899,
        json!({ "op": "supervisor.restart", "module_id": ROUTING_MODULE_ID }),
    )
    .await;
    let restarted: Value = serde_json::from_slice(&restarted.body).unwrap();
    assert_eq!(restarted["applied"], true, "{restarted}");
    wait_for_catalog(consumer, ROUTING_MODULE_ID, SETUP_TIMEOUT).await;
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    loop {
        let frame = control_rpc(
            consumer,
            5900,
            json!({ "op": "supervisor.health_probe", "module_id": ROUTING_MODULE_ID }),
        )
        .await;
        let health: Value = serde_json::from_slice(&frame.body).unwrap();
        if routing_daemon_fixtures::routing_health_reached_fixtures(&health) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "routing never reached its credential and catalog stand-ins: {health}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A route from the test's own connection to routing's management surface.
async fn routing_route(consumer: &mut tokio::net::TcpStream, corr: u64) -> TestRoute {
    let target = RouteTarget::ManagementSurface {
        module_id: ROUTING_MODULE_ID.to_string(),
    };
    let identity = BindIdentity::new(
        "routing-v1-link-e2e".to_string(),
        "test-consumer".to_string(),
    );
    let frame = control_rpc(
        consumer,
        corr,
        json!({ "op": "route.open", "target": target, "identity": identity }),
    )
    .await;
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "route.open to routing: {body}"
    );
    TestRoute {
        channel: body["route_channel"].as_u64().unwrap() as u16,
        epoch: body["route_epoch"].as_u64().unwrap() as u32,
    }
}

/// Every routing/v1 decision routing recorded: `(consumer, principal)`.
fn v1_decisions(routing_store: &Path) -> Vec<(String, String)> {
    let Ok(db) = rusqlite::Connection::open_with_flags(
        routing_store,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    ) else {
        return Vec::new();
    };
    let Ok(mut statement) = db.prepare("SELECT consumer, principal FROM routing_v1_decision")
    else {
        return Vec::new();
    };
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .map(|rows| rows.filter_map(Result::ok).collect())
        .unwrap_or_default()
}

#[tokio::test]
#[ignore = "builds subc-core and ck-striatum from sibling checkouts and binds loopback ports"]
async fn core_routing_link_is_attested_as_core_and_its_v1_mason_select_is_admitted() {
    let routing_bin = common::routing_module_binary();
    // Routing selects only among runners it enrolled: a daemon-started Broca that
    // declares a routing/v1 runner slot and says which providers it serves.
    let broca_root = unique_temp_dir("routing-v1-link-broca");
    let daemon = start_reserved_core_daemon_with_projects_and_supervised_modules(
        "routing-v1-link",
        json!({
            ROUTING_MODULE_ID: { "program": &routing_bin, "args": [], "env": {} },
            "broca": common::host_rig::supervised_runner_config(&broca_root, "broca"),
        }),
        |store_path, _| {
            // Seed operator substrate settings before core starts. Changing them
            // through a direct client route requires operator authentication,
            // which the routing-link test does not exercise.
            std::fs::create_dir_all(store_path.parent().unwrap()).unwrap();
            let store = prefrontal_core_store::open_migrated_for_tests(
                &prefrontal_core_store::dev_descriptor(MODULE_ID, store_path.to_string_lossy()),
            )
            .unwrap();
            store
                .save_module_config(
                    "substrates",
                    &json!({"default":"broca", "workloads":{"mason":"broca"}}).to_string(),
                    1,
                )
                .unwrap();
        },
    )
    .await;
    // Routing reads this when the restart below starts it again.
    routing_daemon_fixtures::write_operator_routing_config(
        &routing_bin,
        &daemon.rig_dir().join("config/cortexkit"),
    );
    let project_root = unique_temp_dir("routing-v1-link-project");
    super::manager_llm_runner_substrate_e2e::init_git_project_at(&project_root);
    let (_projects, _) = spawn_single_root_entorhinal(&daemon.connection_file, &project_root).await;
    common::head_runner::set_project_root(daemon.rig_dir(), &project_root);
    let _fixtures = routing_daemon_fixtures::serve_routing_fixtures(&daemon.connection_file).await;
    let broca_nonce = common::host_rig::supervised_runner_nonce(&broca_root).await;
    let _broca = common::host_rig::spawn_named_llm_runner_provider_with_nonce(
        &daemon.connection_file,
        std::sync::Arc::new(std::sync::Mutex::new(
            common::host_rig::LlmRunnerState::default(),
        )),
        "broca",
        Some(broca_nonce),
    )
    .await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    wait_for_catalog(&mut consumer, "broca", SETUP_TIMEOUT).await;
    wait_until_routing_selects(&mut consumer).await;

    common::route_open(&mut consumer, &project_root, 6000).await;
    let routing_store = daemon
        .rig_dir()
        .join("data/cortexkit")
        .join(ROUTING_MODULE_ID)
        .join("store.db");

    // Negative control: core declared `prefrontal-core.mason`, so a select for it from a
    // connection the daemon does not attest as core is refused.
    let to_routing = routing_route(&mut consumer, 6001).await;
    let frame = raw_route_frame(
        &mut consumer,
        to_routing,
        6002,
        json!({"method": "route.select",
               "params": {"consumer": prefrontal_core::module_name!(".mason"), "requirements": {"iq": 40}, "runners": ["broca"]}}),
    )
    .await;
    let refusal: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(frame.header.ty, FrameType::Error, "{refusal}");
    assert_eq!(refusal["code"], "consumer_not_owned", "{refusal}");
    assert!(v1_decisions(&routing_store).is_empty());

    // Core's own selection: an unpinned mason launched on Broca.
    let head = "routing-v1-link-head";
    let store = rig_core_store(daemon.rig_dir());
    common::ensure_head(&store, "opencode", head);
    let launch_route =
        common::head_tool_route_open(&mut consumer, &store, 6005, "opencode", head).await;
    let launched = common::tool_call(
        &mut consumer,
        launch_route,
        6006,
        "work",
        "routing-link-mason",
        json!({"action":"run", "prompt":"Implement the change", "title":"Routing link probe", "iq":40, "eq":0}),
    )
    .await;
    // The Broca here is a stand-in, so the launch may fail after its route is
    // chosen; the selection is what this measures. It must not fail at the selection.
    assert!(
        !launched.to_string().contains("broca_route_unavailable"),
        "core's v1 select was refused: {launched}"
    );
    let decisions = v1_decisions(&routing_store);
    assert_eq!(
        decisions,
        vec![(
            prefrontal_core::module_name!(".mason").to_string(),
            prefrontal_core::module_name!("reserved:", "").to_string()
        )],
        "routing must record exactly core's v1 mason decision, under core's principal; launch reply: {launched:?}"
    );
}
