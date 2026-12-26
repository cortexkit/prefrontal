#![forbid(unsafe_code)]

//! PROCESS-RESTART recovery proof: launch a task to running against a real subc-core
//! daemon, then KILL the daemon (which kills the module), RESTART subc-core against the
//! SAME data_home (so the durable store.db survives), and verify the module's
//! `rehydrate_on_boot` reseeded the in-flight task from the store: the candidacy map is
//! repopulated (manager.status.runningTasks reflects the reattached session) even though
//! all in-memory state was lost with the killed process.
//!
//! This is the recovery path the unit tests can only prove in-process; here it crosses a
//! real process boundary.
//!
//! `#[ignore]` by default (builds subc-core in ../subconscious, binds loopback):
//!   cargo test -p prefrontal-core-module --features fault-seams,test-support --test e2e manager_restart_e2e:: -- --ignored --nocapture --test-threads=1

use crate::common;

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_test_support::SubcDaemonBinary;
use prefrontal_test_support::TestDaemon as Child;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::oneshot;

use super::manager_llm_runner_substrate_e2e::init_git_project_at;
use common::host_rig::{
    spawn_llm_runner_provider_with_nonce, spawn_routing_provider, spawn_single_root_entorhinal,
    spawn_tool_role_provider, LlmRunnerState, SharedLlmRunner, ROUTING_PROVIDER_MODULE_ID,
};
use common::{
    connect_consumer, route_open, unique_temp_dir, wait_for_catalog, work_op,
    work_op_with_read_timeout, MODULE_ID, SETUP_TIMEOUT,
};

const DEAD_PROVIDER_SWEEP_READ_TIMEOUT: Duration = Duration::from_secs(20);

/// A daemon bound to a STABLE rig (so a restart reuses the same data_home + store.db).
struct StableDaemon {
    child: Child,
    rig: PathBuf,
    subc_core: SubcDaemonBinary,
    module_bin: PathBuf,
    connection_file: PathBuf,
    project_root: PathBuf,
    worker: SharedLlmRunner,
    services: Vec<oneshot::Sender<()>>,
    _head_runner_stop: tokio::sync::oneshot::Sender<()>,
}

/// Spawn subc-core against a rig, returning (child, connection_file). Shared by initial
/// spawn + restart (kept free-standing so restart doesn't move out of a Drop type).
async fn spawn_daemon_process(
    subc_core: &SubcDaemonBinary,
    module_bin: &Path,
    rig: &Path,
) -> (Child, PathBuf, tokio::sync::oneshot::Sender<()>) {
    let config_dir = rig.join("config/cortexkit");
    let runtime_dir = rig.join("runtime");
    let data_home = rig.join("data");
    for d in [&config_dir, &runtime_dir, &data_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    crate::common::prepare_core_store(&data_home);
    let mut subc_jsonc = json!({
        "version": 1,
        "storage": { "backend": "sqlite", "data_home": data_home },
        "modules": { MODULE_ID: { "program": module_bin, "args": [], "env": { "PREFRONTAL_CORE_DIAGNOSTICS": "1", "PREFRONTAL_WORKTREE_ROOT": rig.join("worktrees") } } }
    });
    common::head_runner::configure(rig, &mut subc_jsonc);
    common::head_runner::configure_named(rig, &mut subc_jsonc, "broca");
    std::fs::write(
        config_dir.join("subc.jsonc"),
        serde_json::to_vec_pretty(&subc_jsonc).unwrap(),
    )
    .unwrap();
    let connection_file = runtime_dir.join("subc-connection.json");
    let _ = std::fs::remove_file(&connection_file); // wait for the FRESH one
                                                    // Stamp the operator app's route, so the test can read work as the operator.
    let child = subc_core
        .command(rig)
        .env(
            "SUBC_TEST_OPERATOR_APP_HARNESS",
            crate::common::OPERATOR_APP_HARNESS,
        )
        .env("SUBC_PORT", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ck-subc");
    let deadline = tokio::time::Instant::now() + SETUP_TIMEOUT;
    while !connection_file.exists() {
        assert!(tokio::time::Instant::now() < deadline, "no connection file");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (_, stop) = common::head_runner::connect(rig, &connection_file).await;
    (child, connection_file, stop)
}

impl StableDaemon {
    async fn spawn(subc_core: SubcDaemonBinary, module_bin: PathBuf, rig: PathBuf) -> Self {
        prefrontal_test_support::warm_exec_fenced(&module_bin);
        let project_root = rig.join("project");
        init_git_project_at(&project_root);
        let project_root = project_root.canonicalize().unwrap();
        let worktrees = rig.join("worktrees");
        std::fs::create_dir_all(&worktrees).unwrap();
        common::write_prefrontal_settings(&rig, &common::isolated_worktree_settings(&worktrees));
        let (child, connection_file, stop) =
            spawn_daemon_process(&subc_core, &module_bin, &rig).await;
        common::head_runner::set_project_root(&rig, &project_root);
        let mut worker = LlmRunnerState::default();
        worker.plans_capability = true;
        let mut daemon = Self {
            child,
            rig,
            subc_core,
            module_bin,
            connection_file,
            project_root,
            worker: Arc::new(Mutex::new(worker)),
            services: Vec::new(),
            _head_runner_stop: stop,
        };
        daemon.register_services(true).await;
        daemon
    }

    /// Kill the daemon (and its module child) and respawn against the SAME rig.
    async fn restart(&mut self, runner_live: bool) {
        self.services.clear();
        self.child.stop();
        let _ = self.child.wait().await;
        let (child, connection_file, stop) =
            spawn_daemon_process(&self.subc_core, &self.module_bin, &self.rig).await;
        self.child = child;
        self.connection_file = connection_file;
        self._head_runner_stop = stop;
        self.register_services(runner_live).await;
    }

    async fn register_services(&mut self, runner_live: bool) {
        let (projects, _) =
            spawn_single_root_entorhinal(&self.connection_file, &self.project_root).await;
        let routing = spawn_routing_provider(&self.connection_file).await;
        let (tools, _) = spawn_tool_role_provider(
            &self.connection_file,
            "aft",
            &[
                ("read", &["code.read/v1"]),
                ("edit", &["code.edit/v1"]),
                ("bash", &["shell.exec/v1"]),
            ],
        )
        .await;
        self.services.extend([projects, routing, tools]);
        if runner_live {
            let nonce = common::head_runner::launch_nonce(&self.rig, "broca").await;
            self.services.push(
                spawn_llm_runner_provider_with_nonce(
                    &self.connection_file,
                    Arc::clone(&self.worker),
                    Some(nonce),
                )
                .await,
            );
        }
    }

    async fn management(&self) -> (TcpStream, common::TestRoute) {
        let mut consumer = connect_consumer(&self.connection_file).await;
        for module in [MODULE_ID, "entorhinal", ROUTING_PROVIDER_MODULE_ID, "aft"] {
            wait_for_catalog(&mut consumer, module, SETUP_TIMEOUT).await;
        }
        let route = route_open(&mut consumer, &self.project_root, 1).await;
        (consumer, route)
    }

    async fn launch(
        &self,
        consumer: &mut TcpStream,
        route: common::TestRoute,
        title: &str,
    ) -> (String, Value) {
        let store = common::rig_core_store(&self.rig);
        common::ensure_head(&store, "opencode", "ses_parent");
        let launch_route =
            common::head_tool_route_open(consumer, &store, 5, "opencode", "ses_parent").await;
        let launched = common::head_tool_call(
            consumer,
            launch_route,
            2,
            "work",
            "restart-fixture-launch",
            json!({"action":"run","prompt":"Do the work", "title":title, "iq":50, "eq":50}),
        )
        .await;
        let launched = common::head_runner::WorkLaunch::from_tool_reply(launched);
        let running = common::wait_for_running(
            consumer,
            route,
            2500,
            &launched.task_id,
            Duration::from_secs(10),
        )
        .await;
        (launched.task_id, running)
    }
}

impl Drop for StableDaemon {
    fn drop(&mut self) {
        self.child.stop();
        let _ = std::fs::remove_dir_all(&self.rig);
    }
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn module_rehydrates_in_flight_task_across_a_process_restart() {
    let subc_core = SubcDaemonBinary::build_with_test_support();
    let module_bin = crate::common::core_module_binary();
    let rig = unique_temp_dir("prefrontal-core-restart");
    let mut daemon = StableDaemon::spawn(subc_core, module_bin, rig).await;

    let (mut consumer, route) = daemon.management().await;
    let (_, launched) = daemon
        .launch(&mut consumer, route, "Recover running worker")
        .await;

    assert_eq!(
        launched["taskState"], "running",
        "task running before restart"
    );
    assert_eq!(daemon.worker.lock().unwrap().sends.len(), 1);

    // Pre-restart: the module tracks one running task.
    let before = work_op(&mut consumer, route, 3, "manager.status", json!({})).await;
    assert_eq!(
        before["trackedSessions"], 1,
        "one running task before the restart"
    );

    // KILL + RESTART the daemon (kills the module → all in-memory candidacy/slots lost).
    daemon.restart(true).await;

    // Reconnect to the FRESH daemon and wait for the module's catalog.
    let (mut consumer2, route2) = daemon.management().await;

    // The module's rehydrate_on_boot must have reseeded the in-flight task from the durable
    // store: the candidacy map is repopulated (runningTasks reflects the reattached session)
    // without re-sending the initial prompt to the existing runner session.
    let after = work_op(&mut consumer2, route2, 11, "manager.status", json!({})).await;
    assert_eq!(
        after["trackedSessions"], 1,
        "rehydrate_on_boot reattached the in-flight task from the durable store across a real process restart"
    );

    assert_eq!(daemon.worker.lock().unwrap().sends.len(), 1);
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn restart_normalizes_a_completing_task_no_hotloop() {
    // A task left mid-flight at `completing` when the module crashed is PRESERVED at
    // `completing` on rehydration (NOT resurrected to `running`: that would reopen the crash-
    // resurrection window the running→completing CAS closed). The completing-recovery pass
    // re-drives it idempotently to terminal; this test asserts no hot-loop in the meantime.
    let subc_core = SubcDaemonBinary::build_with_test_support();
    let module_bin = crate::common::core_module_binary();
    let rig = unique_temp_dir("prefrontal-core-completing");
    let mut daemon = StableDaemon::spawn(subc_core, module_bin, rig).await;
    let (mut consumer, route) = daemon.management().await;
    let (task, _) = daemon
        .launch(&mut consumer, route, "Recover completing worker")
        .await;

    // Plant the mid-flight `completing` token (simulates a crash during completion).
    work_op(
        &mut consumer,
        route,
        3,
        "manager.force_state",
        json!({ "backgroundTaskId": task, "taskState": "completing" }),
    )
    .await;

    let planted = work_op(
        &mut consumer,
        route,
        4,
        "manager.task_state",
        json!({ "backgroundTaskId": task }),
    )
    .await;
    assert_eq!(
        planted["taskState"], "completing",
        "the crash fixture must be completing before restart: {planted}"
    );

    daemon.restart(false).await;

    let (mut c2, route2) = daemon.management().await;

    // Rehydration PRESERVES `completing` (it does NOT resurrect to `running`, which
    // would reopen the crash-resurrection window the running→completing CAS closed). The slot
    // is reacquired (the task is in-flight). With the provider killed (no live host post-
    // restart), the completing-recovery pass has no transcript to snapshot, so it correctly
    // LEAVES the row `completing`, not hot-looping, not stranded, awaiting recovery (it will
    // complete once a provider reconnects + a transcript is readable).
    let st = work_op(
        &mut c2,
        route2,
        11,
        "manager.task_state",
        json!({ "backgroundTaskId": task }),
    )
    .await;
    assert_eq!(
        st["taskState"], "completing",
        "completing PRESERVED, not resurrected to running"
    );
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn restart_with_dead_provider_does_not_freeze_the_sweep() {
    // After a restart where the provider is GONE (the exact dead-provider-
    // after-restart case), the slow status sweep must NOT freeze: one unreachable provider
    // must not abort the whole sweep + all drains. We prove the sweep returns
    // promptly (a froze sweep would time out the wire call).
    let subc_core = SubcDaemonBinary::build_with_test_support();
    let module_bin = crate::common::core_module_binary();
    let rig = unique_temp_dir("prefrontal-core-deadprov");
    let mut daemon = StableDaemon::spawn(subc_core, module_bin, rig).await;
    let (mut consumer, route) = daemon.management().await;
    daemon
        .launch(&mut consumer, route, "Recover with runner disconnected")
        .await;

    // Restart the daemon but leave the runner's management surface disconnected.
    daemon.restart(false).await;

    let (mut c2, route2) = daemon.management().await;

    let swept = work_op_with_read_timeout(
        &mut c2,
        route2,
        11,
        "manager.run_sweep",
        json!({}),
        DEAD_PROVIDER_SWEEP_READ_TIMEOUT,
    )
    .await;
    assert_eq!(
        swept["ok"], true,
        "A3: the sweep completed despite a dead provider (did not freeze)"
    );
}
