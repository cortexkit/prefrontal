#![forbid(unsafe_code)]

//! How the prefrontal-core process ends, and what it keeps running while it serves.
//!
//! The daemon restarts a module by draining its routes, sending GOODBYE, and then
//! waiting a fixed budget for the process to exit before killing it. Core used to
//! sit out that budget: after serving ended it waited for every running
//! `spawn_blocking` task (runtime drop), and a request whose handler ignores its
//! cancellation kept serving itself open. Core's stderr goes straight to the
//! daemon's capture, so a child process that inherited it must not delay core's
//! exit either.
//!
//! Core's diagnostic seam starts a ten-minute blocking task and a ten-minute
//! `sleep` child holding stderr, so every test here runs with both in place.
//!
//! To reproduce just the shutdown tests:
//!   cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all core_shutdown_e2e::

use crate::common;

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use super::manager_llm_runner_substrate_e2e::{init_git_project_at, start_mason_rig_with_env};
use common::host_rig::Rig;
use common::{
    connect_consumer, control_rpc, unique_temp_dir, work_op, TestRoute, MODULE_ID, SETUP_TIMEOUT,
};
use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::net::TcpStream;

/// The restart's drain budget: the daemon waits up to this long for requests to
/// finish, sends GOODBYE, then waits up to this long again before it kills. The
/// production value, so the kill lands well after `EXIT_AFTER_GOODBYE`.
const DRAIN_MS: u64 = 30_000;

/// How long after the GOODBYE core may take to exit. The client's writer bound
/// and core's runtime bound add up to about 3 s; an idle run exits in
/// 1-3 s. The rest is slack for a loaded machine. Initialization is completed
/// separately under SETUP_TIMEOUT, before the shutdown clock starts.
/// Half of `DRAIN_MS`, so a core the daemon has to kill fails.
const EXIT_AFTER_GOODBYE: Duration = Duration::from_secs(15);

fn alive(pid: u32) -> bool {
    std::process::Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn kill(pid: u32) {
    let _ = std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

async fn wait_for_file(path: &Path, wait: Duration) -> String {
    let deadline = Instant::now() + wait;
    loop {
        if let Ok(text) = std::fs::read_to_string(path) {
            if !text.trim().is_empty() {
                return text;
            }
        }
        assert!(
            Instant::now() < deadline,
            "{} did not appear within {wait:?}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A real core, with a blocking task and a child that holds stderr open.
struct ShutdownRig {
    service: Rig,
    tool_consumer: TcpStream,
    _runner_stop: tokio::sync::oneshot::Sender<()>,
    _aft_stop: tokio::sync::oneshot::Sender<()>,
    scratch: PathBuf,
    core_pid: u32,
    child_pid: u32,
}

const HEAD: &str = "shutdown-head";
// Core's request ledger names a work tool call by its action.
const WAIT_METHOD: &str = "tool_call.work:wait";

impl ShutdownRig {
    async fn start(label: &str) -> Self {
        let scratch = unique_temp_dir(&format!("{label}-scratch"));
        std::fs::create_dir_all(&scratch).unwrap();
        let holders_file = scratch.join("holders.json");
        let worktrees = scratch.join("worktrees");
        let (service, _, runner_stop, aft_stop) = start_mason_rig_with_env(
            label,
            false,
            Some(&worktrees),
            |root| {
                init_git_project_at(root);
            },
            json!({"PREFRONTAL_CORE_TEST_SHUTDOWN_HOLDERS": holders_file}),
        )
        .await;
        let tool_consumer = connect_consumer(&service.daemon.connection_file).await;
        // Rig startup already proved manager.status succeeds over the daemon.
        assert!(
            !holders_file.exists(),
            "shutdown holders started before readiness"
        );
        std::fs::write(holders_file.with_extension("ready"), "ready").unwrap();
        let holders: Value =
            serde_json::from_str(&wait_for_file(&holders_file, SETUP_TIMEOUT).await).unwrap();
        let core_pid = holders["core_pid"].as_u64().unwrap() as u32;
        let child_pid = holders["child_pid"].as_u64().unwrap() as u32;
        assert!(alive(core_pid) && alive(child_pid), "{holders}");
        Self {
            service,
            tool_consumer,
            _runner_stop: runner_stop,
            _aft_stop: aft_stop,
            scratch,
            core_pid,
            child_pid,
        }
    }

    /// Keep a normal head request open by waiting on an active worker. The
    /// dedicated connection lets manager.status witness the in-flight call.
    async fn start_wait(&mut self, timeout: Duration) -> (TestRoute, Instant) {
        let launched = self
            .service
            .launch_work(HEAD, "Do the work", "Shutdown fixture worker")
            .await;
        self.service.launch_wait_running(&launched.task_id).await;
        let route = common::head_tool_route_open(
            &mut self.tool_consumer,
            &self.service.core_store_path(),
            10,
            "opencode",
            HEAD,
        )
        .await;
        let request = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            route.channel,
            route.epoch,
            11,
            serde_json::to_vec(
                &json!({"name":"work", "tool_call_id":"shutdown-wait", "arguments":{
                    "action":"wait", "id":launched.task_id, "timeout_ms":timeout.as_millis() as u64,
                }}),
            )
            .unwrap(),
        )
        .unwrap();
        let started = Instant::now();
        write_frame(&mut self.tool_consumer, &request)
            .await
            .unwrap();
        loop {
            tokio::select! {
                reply = read_frame(&mut self.tool_consumer) => panic!("work wait returned before holding the request: {reply:?}"),
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
            let status = self.service.status().await;
            if status["requests"]["oldestInFlight"]["method"] == WAIT_METHOD {
                return (route, started);
            }
            assert!(
                started.elapsed() < timeout.min(common::READ_TIMEOUT),
                "work wait did not become in flight: {status}"
            );
        }
    }

    /// Restart core and return how long its old process took to exit.
    async fn restart_and_time_exit(&mut self) -> Duration {
        let reply = control_rpc(
            &mut self.service.consumer,
            12,
            json!({ "op": "supervisor.restart", "module_id": MODULE_ID, "drain_timeout_ms": DRAIN_MS }),
        )
        .await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "restart refused: {}",
            String::from_utf8_lossy(&reply.body)
        );
        let restarted = Instant::now();
        let give_up = Duration::from_millis(DRAIN_MS * 2) + Duration::from_secs(15);
        loop {
            if !alive(self.core_pid) {
                return restarted.elapsed();
            }
            assert!(
                restarted.elapsed() < give_up,
                "core pid {} was still running {give_up:?} after the restart",
                self.core_pid
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn shutdown_line(&self) -> Option<String> {
        self.service
            .daemon
            .module_stderr_log()
            .lines()
            .find(|line| line.contains(prefrontal_core::module_name!("[", "] shutdown:")))
            .map(str::to_string)
    }

    fn context(&self, exited_after: Duration) -> String {
        format!(
            "exited {exited_after:?} after the restart; shutdown line: {:?}\n\
             --- daemon log, prefrontal-core lines, newest first ---\n{}",
            self.shutdown_line(),
            self.service
                .daemon
                .daemon_log()
                .lines()
                .filter(|line| line.contains(prefrontal_core::MODULE_ID))
                .rev()
                .take(15)
                .collect::<Vec<_>>()
                .join("\n")
        )
    }

    fn assert_not_killed(&self, exited_after: Duration) {
        assert!(
            !self
                .service
                .daemon
                .daemon_log()
                .contains("drain budget expired before the module exited"),
            "the daemon had to kill core: {}",
            self.context(exited_after)
        );
    }
}

impl Drop for ShutdownRig {
    fn drop(&mut self) {
        kill(self.child_pid);
        let _ = std::fs::remove_dir_all(&self.service.project_root);
        let _ = std::fs::remove_dir_all(&self.scratch);
    }
}

/// With nothing in flight the drain ends at once, and core must then exit
/// without waiting for its blocking task or for the child holding its stderr.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn restart_exits_core_promptly_leaving_blocking_work_and_a_child_holding_stderr() {
    let mut rig = ShutdownRig::start("prefrontal-core-shutdown-bounds").await;
    let exited_after = rig.restart_and_time_exit().await;
    let child_outlived_core = alive(rig.child_pid);
    let context = rig.context(exited_after);
    eprintln!("core_shutdown_e2e: {context}");

    rig.assert_not_killed(exited_after);
    assert!(
        exited_after <= EXIT_AFTER_GOODBYE,
        "core took too long to exit: {context}"
    );
    assert!(
        child_outlived_core,
        "the stderr child ended before core did, so core's exit proves nothing \
         about waiting for it: {context}"
    );
    let line = rig
        .shutdown_line()
        .unwrap_or_else(|| panic!("no shutdown line: {context}"));
    // Core does not wait for a child holding its stderr, so the line names
    // only the blocking work it left behind.
    assert!(
        line.contains("blocking work still running"),
        "the shutdown line does not name the blocking work: {line}"
    );
}

/// A consumer that closes its route mid-request while core is serving cancels
/// the request. A work wait keeps its call alive while it waits, so once the
/// call is gone it stops at its next check instead of waiting out its time;
/// core keeps serving and abandons nothing. Consumers drop routes in normal
/// operation (a client-side deadline or a runner reconnect).
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn a_request_whose_route_closed_stops_while_core_keeps_serving() {
    const WORK: Duration = Duration::from_secs(6);
    let mut rig = ShutdownRig::start("prefrontal-core-shutdown-route-close").await;
    let management = rig.service.route;
    let (tool_route, _) = rig.start_wait(WORK).await;
    let goodbye = Frame::build(
        FrameType::Goodbye,
        Flags::new(false, Priority::Interactive, false),
        tool_route.channel,
        tool_route.epoch,
        0,
        Vec::new(),
    )
    .unwrap();
    write_frame(&mut rig.tool_consumer, &goodbye).await.unwrap();
    let closed = Instant::now();

    // `manager.status` names the oldest request core is still awaiting. It
    // counts itself too, but it is always the newest. The wait leaves the
    // in-flight set before its own time could have run out.
    let mut corr = 101;
    loop {
        let status = work_op(
            &mut rig.service.consumer,
            management,
            corr,
            "manager.status",
            json!({}),
        )
        .await;
        if status["requests"]["oldestInFlight"]["method"] != WAIT_METHOD {
            break;
        }
        assert!(
            closed.elapsed() < WORK - Duration::from_secs(1),
            "core kept awaiting the work wait {:?} after its route closed: {}",
            closed.elapsed(),
            status["requests"]
        );
        corr += 1;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    // Core keeps serving after the stopped request.
    let status = work_op(
        &mut rig.service.consumer,
        management,
        corr + 1,
        "manager.status",
        json!({}),
    )
    .await;
    assert!(status["requests"].is_object(), "{status}");
    assert!(
        !rig.service
            .daemon
            .module_stderr_log()
            .contains(&format!("abandoned request {WAIT_METHOD}")),
        "core abandoned a request while serving:\n{}",
        rig.service.daemon.module_stderr_log()
    );
}

/// A restart hands back a wait before the service closes its route. The worker
/// does not have to finish for core to drain and exit cleanly.
#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn restart_hands_back_an_active_work_wait_before_closing_its_route() {
    let mut rig = ShutdownRig::start("prefrontal-core-shutdown-held").await;
    let wait = Duration::from_millis(prefrontal_core_module::runner_head_tools::WORK_WAIT_MAX_MS);
    let (route, started) = rig.start_wait(wait).await;
    let exited_after = rig.restart_and_time_exit().await;
    let context = rig.context(exited_after);
    eprintln!("core_shutdown_e2e: {context}");

    rig.assert_not_killed(exited_after);
    assert!(
        exited_after <= EXIT_AFTER_GOODBYE,
        "core did not leave before the service's drain budget: {context}"
    );
    assert!(
        started.elapsed() < wait,
        "the work wait must not reach its own deadline before core exits: {context}"
    );
    tokio::time::timeout(common::READ_TIMEOUT, async {
        let mut handed_back = false;
        let mut drained = false;
        loop {
            let frame = read_frame(&mut rig.tool_consumer)
                .await
                .unwrap()
                .expect("wait route closed without GOODBYE");
            match frame.header.ty {
                FrameType::Response
                    if frame.header.channel == route.channel && frame.header.corr == 11 =>
                {
                    assert!(
                        !handed_back && !drained,
                        "the service closed the route before handing back its wait"
                    );
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    assert_eq!(body["isError"], false, "{body}");
                    assert_eq!(body["structuredContent"]["outcome"], "restarting", "{body}");
                    handed_back = true;
                }
                FrameType::Push => {
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    if body["op"] == "route.closed"
                        && body["channels"]
                            .as_array()
                            .is_some_and(|channels| channels.contains(&json!(route.channel)))
                    {
                        assert!(
                            handed_back,
                            "the service closed the wait route without a reply: {body}"
                        );
                        assert_eq!(body["reason"], "restart", "{body}");
                        assert_eq!(body["drained"], true, "{body}");
                        drained = true;
                    }
                }
                FrameType::Goodbye if frame.header.channel == route.channel => {
                    assert!(
                        handed_back && drained,
                        "the wait was not handed back before GOODBYE"
                    );
                    break;
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no complete restart handshake on the wait route: {context}"));

    let line = rig
        .shutdown_line()
        .unwrap_or_else(|| panic!("no shutdown line: {context}"));
    assert!(
        !line.contains(WAIT_METHOD),
        "core abandoned a wait it handed back: {line}"
    );
    let mut consumer = connect_consumer(&rig.service.daemon.connection_file).await;
    common::wait_for_catalog(&mut consumer, MODULE_ID, SETUP_TIMEOUT).await;
    let route = common::route_open(&mut consumer, &rig.service.project_root, 101).await;
    let status = work_op(&mut consumer, route, 102, "manager.status", json!({})).await;
    assert!(status["requests"].is_object(), "{status}");
    assert_ne!(
        status["requests"]["oldestInFlight"]["method"], WAIT_METHOD,
        "{status}"
    );
}
