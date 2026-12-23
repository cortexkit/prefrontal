use super::{run::finish_run, *};
use crate::{ModuleManifest, ProjectsRegistryConfig, RequestLedger, PREFRONTAL_MODULE_ID};
use prefrontal_core_module::lock_recovery::{LockName, FAMILY};
use prefrontal_core_module::scope_owner::{ScopeWaitError, SyncOutcome};
use prefrontal_core_module::shutdown::ExitReport;
use serde_json::{json, Value};
use std::future::pending;
use std::path::{Path, PathBuf};
use std::time::Duration;
use subc_client_rs::{ModuleHandler, ModuleServeFuture};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{advance, timeout};

const WINDOW: Duration = Duration::from_secs(5);
const BUDGET: Duration = Duration::from_secs(10);
pub(super) const KEY: [u8; 32] = [0x41; 32];
pub(super) const DAEMON: [u8; 16] = [0x42; 16];

fn open_gap(lifecycle: &Lifecycle) -> Instant {
    let now = Instant::now();
    lifecycle.notice(now + WINDOW, |_| Ok(()));
    let state = lifecycle.lock();
    let gap = state.gap.as_ref().unwrap();
    assert_eq!(gap.target, 1);
    assert_eq!(gap.deadline, now + WINDOW);
    gap.deadline
}

pub(super) fn expect_failure(lifecycle: &Lifecycle, expected: Failure) {
    assert_eq!(lifecycle.decision(), Some(Decision::Failure(expected)));
}

fn request_shutdown(recovery: &LockRecovery) -> LockRecoveryError {
    let poisoned = Arc::new(Mutex::new(()));
    let held = Arc::clone(&poisoned);
    assert!(std::thread::spawn(move || {
        let _guard = held.lock().unwrap();
        panic!("intentional candidacy lock poison");
    })
    .join()
    .is_err());
    recovery.lock(&poisoned, LockName::Candidacy).unwrap_err()
}

#[tokio::test(start_paused = true)]
async fn whole_gap_deadline_is_fixed_at_notice_on_a_monotonic_clock() {
    let lifecycle = Lifecycle::default();
    let now = Instant::now();
    lifecycle.notice(now + WINDOW, |_| Ok(()));
    let recovery = LockRecovery::default();
    let exit = lifecycle.wait_for_exit(&recovery);
    tokio::pin!(exit);
    assert!(futures_util::poll!(&mut exit).is_pending());

    advance(WINDOW - Duration::from_millis(1)).await;
    assert!(futures_util::poll!(&mut exit).is_pending());
    advance(Duration::from_millis(1)).await;
    assert_eq!(exit.await, Decision::Failure(Failure::Deadline));
    assert_eq!(Instant::now(), now + WINDOW);
}

#[tokio::test(start_paused = true)]
async fn deadline_wins_the_same_tick_as_sdk_dial_eof_with_one_report() {
    let lifecycle = Lifecycle::default();
    let deadline = open_gap(&lifecycle);
    let recovery = LockRecovery::default();
    let sdk_end_polled = std::cell::Cell::new(false);
    let result = run::drive(
        &lifecycle,
        &recovery,
        async {
            tokio::time::sleep_until(deadline).await;
            sdk_end_polled.set(true);
            lifecycle.connection_end(ConnectionEnd::Eof).await;
            panic!("a gap end returned into the SDK");
        },
        async { Ok(()) },
    )
    .await;
    assert!(
        !sdk_end_polled.get(),
        "serving was polled before the terminal signal"
    );
    expect_failure(&lifecycle, Failure::Deadline);

    let mut lines = Vec::new();
    let result = finish_run(
        result,
        ExitReport {
            requests: vec!["held incoming request".into()],
            sidekick_interrupted: 1,
            ..ExitReport::default()
        },
        |line| lines.push(line.to_owned()),
    );
    assert!(
        result.is_err(),
        "main must return failure, not a clean stop"
    );
    assert_eq!(lines, [format!("[{PREFRONTAL_MODULE_ID}] shutdown: serving failed (daemon live upgrade failed: the reconnect deadline expired before readiness); exiting now; abandoned: 1 request(s) [held incoming request]; 1 sidekick request(s) interrupted")]);
}

#[tokio::test]
async fn connection_end_never_returns_into_the_sdk_during_gap_or_after_decision() {
    for end in [
        ConnectionEnd::Eof,
        ConnectionEnd::Reset,
        ConnectionEnd::Goodbye,
    ] {
        let lifecycle = Lifecycle::default();
        if end != ConnectionEnd::Goodbye {
            lifecycle.connection_end(end).await;
            assert!(
                lifecycle.decision().is_none(),
                "unannounced disconnects keep the SDK's existing path"
            );
        }
        open_gap(&lifecycle);
        let hook = lifecycle.connection_end(end);
        tokio::pin!(hook);
        assert!(futures_util::poll!(&mut hook).is_pending());
        expect_failure(&lifecycle, Failure::ConnectionEnded(end));
    }

    let lifecycle = Lifecycle::default();
    lifecycle.repair_failed(0, UnscopedReason::NotAuthority);
    let hook = lifecycle.connection_end(ConnectionEnd::Goodbye);
    tokio::pin!(hook);
    assert!(futures_util::poll!(&mut hook).is_pending());
    expect_failure(
        &lifecycle,
        Failure::RepairUnscoped(UnscopedReason::NotAuthority),
    );
}

#[tokio::test]
async fn an_undriven_lifecycle_returns_from_a_daemon_goodbye() {
    // An in-process harness serves the handler without the process coordinator.
    // Nothing would turn the GOODBYE into an exit, so the hook must return to the
    // SDK instead of waiting forever.
    let lifecycle = Lifecycle::default();
    timeout(
        Duration::from_secs(1),
        lifecycle.connection_end(ConnectionEnd::Goodbye),
    )
    .await
    .expect("the hook returns when no coordinator is driving");
    assert!(lifecycle.decision().is_none());
}

#[test]
fn daemon_goodbye_hook_reports_abandoned_work_and_exits_within_five_seconds() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let scratch = prefrontal_test_support::ScratchDir::new("goodbye-exit-report");
    let requests = RequestLedger::new();
    let handler = CoreHandler::new(
        PREFRONTAL_MODULE_ID.into(),
        scratch.path().join("connection.json"),
        Arc::clone(&requests),
        ProjectsRegistryConfig::default(),
    );
    let (release, blocker) = std::sync::mpsc::channel::<()>();
    let (started, running) = std::sync::mpsc::channel();
    runtime.spawn_blocking(move || {
        started.send(()).unwrap();
        let _ = blocker.recv();
    });
    running
        .recv_timeout(Duration::from_secs(2))
        .expect("the blocking task started");
    let request = requests.begin("tool_call.work");
    let since_handoff = std::cell::OnceCell::new();
    let served = runtime.block_on(async {
        handler
            .on_draining(
                subc_client_rs::RouteCloseReason::Restart,
                std::time::SystemTime::now(),
            )
            .await;
        requests.begin("manager.status").complete();
        // The SDK drops unfinished requests before it enters the end hook.
        drop(request);
        timeout(
            Duration::from_secs(4),
            run::drive(
                &handler.inner.live_upgrade,
                &LockRecovery::default(),
                async {
                    since_handoff.set(std::time::Instant::now()).unwrap();
                    handler.on_connection_end(ConnectionEnd::Goodbye).await;
                    panic!("the SDK must not reach process::exit before the report");
                },
                async { Ok(()) },
            ),
        )
        .await
        .expect("GOODBYE woke the process coordinator")
    });
    let mut lines = Vec::new();
    let served = run::close_process(runtime, &requests, served, 0, |line| {
        lines.push(line.to_owned())
    });
    drop(release);
    assert!(served.is_ok(), "a daemon GOODBYE is a clean exit");
    assert!(since_handoff.get().unwrap().elapsed() < Duration::from_secs(5));
    assert_eq!(lines, [format!("[{PREFRONTAL_MODULE_ID}] shutdown: the daemon connection ended; exiting now; abandoned: 1 request(s) [tool_call.work]; blocking work still running after 1000 ms")]);
}

#[tokio::test(start_paused = true)]
async fn lock_recovery_and_upgrade_failure_share_the_first_decision() {
    for lock_first in [true, false] {
        let lifecycle = Lifecycle::default();
        let deadline = open_gap(&lifecycle);
        let recovery = LockRecovery::default();
        if !lock_first {
            lifecycle.fail(Failure::GenerationUnready);
        }
        let shutdown = request_shutdown(&recovery);
        let result = run::drive(&lifecycle, &recovery, pending(), async { Ok(()) }).await;
        assert!(Instant::now() < deadline);
        let expected = if lock_first {
            let message = result.unwrap_err().to_string();
            assert!(message.contains(FAMILY));
            assert!(message.contains("candidacy"));
            Decision::LockRecovery(shutdown)
        } else {
            assert!(result.unwrap_err().to_string().contains("another notice"));
            Decision::Failure(Failure::GenerationUnready)
        };
        lifecycle.fail(Failure::Deadline);
        assert_eq!(lifecycle.decision(), Some(expected));
        assert!(lifecycle
            .while_running(|| panic!("terminal decisions forbid application effects"))
            .is_err());
    }
}

pub(super) fn handler(path: PathBuf) -> CoreHandler {
    CoreHandler::new(
        PREFRONTAL_MODULE_ID.into(),
        path,
        RequestLedger::new(),
        ProjectsRegistryConfig::default(),
    )
}

pub(super) fn discovery(path: &Path, port: u16) {
    let value = json!({
        "schema": 1, "endpoints": [{"host":"127.0.0.1", "port":port}],
        "key": KEY, "daemon_id": DAEMON, "pid": std::process::id(), "daemon_ver": "1",
    });
    prefrontal_base::private_state::write_private_file(path, value.to_string().as_bytes()).unwrap();
}

pub(super) async fn peer(
    handler: &CoreHandler,
    path: &Path,
    mut ack: Value,
) -> (TcpStream, u8, ModuleHandle, ModuleServeFuture) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    discovery(path, listener.local_addr().unwrap().port());
    let (connected, daemon) = tokio::join!(
        run::production_options().serve_with_handle(
            path,
            ModuleManifest::builder(PREFRONTAL_MODULE_ID, "1").build(),
            handler.clone()
        ),
        async {
            let (mut wire, _) = listener.accept().await.unwrap();
            authenticate_server(&mut wire, &KEY, &DAEMON, "test", BUDGET)
                .await
                .unwrap();
            let hello = read_frame(&mut wire).await.unwrap().unwrap();
            assert_eq!(hello.header.ty, FrameType::Hello);
            ack["negotiated_ver"] = json!(hello.header.ver);
            reply(
                &mut wire,
                hello.header.ver,
                hello.header.corr,
                FrameType::HelloAck,
                ack,
            )
            .await;
            (wire, hello.header.ver)
        },
    );
    let (handle, serving) = connected.unwrap().unwrap();
    (daemon.0, daemon.1, handle, serving)
}

pub(super) async fn reply(
    wire: &mut (impl tokio::io::AsyncWrite + Unpin),
    version: u8,
    corr: u64,
    ty: FrameType,
    body: Value,
) {
    let frame = Frame::build_with_version(
        version,
        ty,
        Flags::new(false, Priority::Interactive, false),
        0,
        0,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(wire, &frame).await.unwrap();
}

pub(super) fn config_view() -> subc_protocol::config::ConfigView {
    subc_protocol::config::ConfigView::new(
        1,
        json!({}),
        Default::default(),
        vec![],
        subc_protocol::config::ConfigStatus::Unstamped,
    )
}

#[tokio::test]
async fn held_boot_exits_after_first_scope_acceptance_without_committing_or_queueing_config() {
    let (scratch, descriptor) = {
        let fixture =
            prefrontal_core_module::scope_owner::tests::Fixture::new("live-upgrade-held-boot");
        let descriptor =
            crate::dev_descriptor(PREFRONTAL_MODULE_ID, fixture.path().to_string_lossy());
        (fixture.scratch, descriptor)
    };
    let handler = handler(scratch.path().join("unavailable.json"));
    let path = scratch.path().join("subc.json");
    let (mut wire, version, handle, serving) = peer(
        &handler,
        &path,
        json!({
            "subc_ops": ["scope.sync"],
            "subc_capabilities": [subc_client_rs::config::CONFIG_GATE_CAPABILITY],
            "storage": descriptor,
            "resume_token": "must-not-be-retained"
        }),
    )
    .await;
    assert!(handler
        .inner
        .startup_ack
        .get()
        .unwrap()
        .resume_token
        .is_none());
    let (send, mut initial) = tokio::sync::mpsc::channel(1);
    handler.inner.initial_config.set(send).unwrap();
    let recovery = LockRecovery::default();
    let (result, ()) = timeout(BUDGET, async {
        tokio::join!(
            run::drive(&handler.inner.live_upgrade, &recovery, serving, handler.startup_with_config(&handle, &mut initial)),
            async {
                // Withhold settings until scope.sync is accepted, so startup
                // cannot commit between that acceptance and the notice.
                loop {
                    let frame = read_frame(&mut wire).await.unwrap().unwrap();
                    assert_ne!(frame.header.ty, FrameType::Goodbye);
                    if frame.header.ty != FrameType::Request {
                        continue;
                    }
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    if body["op"] == "scope.sync" {
                        assert_eq!(body["scopes"], json!([]));
                        reply(&mut wire, version, frame.header.corr, FrameType::Response, json!({
                            "op":"scope.sync", "generation":body["generation"], "results":[], "ended":[],
                        })).await;
                        break;
                    }
                }
                let owner = handler.inner.live_upgrade.lock().owner.clone().unwrap();
                owner.synced_view().wait_for(|view| view.passes > 0 && view.last_sync_outcome == prefrontal_core_module::scope_owner::LastSyncOutcome::Accepted).await.unwrap();
                handler.on_upgrade_notice(Instant::now() + WINDOW);
                expect_failure(&handler.inner.live_upgrade, Failure::StartupUncommitted);
                assert!(handler.config_apply(config_view()).await.is_err());
            }
        )
    }).await.expect("boot must finish without a daemon hangup");
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("startup had not committed"));
    assert!(handler.state().is_none());
    assert!(matches!(
        initial.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    let _ = timeout(Duration::from_millis(50), async {
        while let Some(frame) = read_frame(&mut wire).await.unwrap() {
            assert_ne!(frame.header.ty, FrameType::Goodbye);
        }
    })
    .await;
}

#[tokio::test]
async fn a_config_sender_waiting_for_boot_channel_space_cannot_send_after_decision() {
    let handler = handler(PathBuf::new());
    let (send, mut initial) = tokio::sync::mpsc::channel(1);
    handler.inner.initial_config.set(send).unwrap();
    let first = handler.config_apply(config_view());
    let blocked = handler.config_apply(config_view());
    tokio::pin!(first, blocked);
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut blocked).is_pending());
    handler.on_upgrade_notice(Instant::now() + WINDOW);
    expect_failure(&handler.inner.live_upgrade, Failure::StartupUncommitted);
    let (_, complete) = initial.try_recv().expect("first view filled the channel");
    assert!(blocked.await.is_err());
    assert!(matches!(
        initial.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    complete.send(Ok(())).unwrap();
    assert!(first.await.is_ok());
}

#[tokio::test]
async fn terminal_notice_rejects_missing_gate_unscoped_owner_and_unready_generation() {
    use prefrontal_core_module::scope_owner::AcceptedSync;

    for expected in [
        Failure::NoConfigGate,
        Failure::Unscoped(UnscopedReason::NotSupported),
        Failure::GenerationUnready,
    ] {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let path = root.join("subc.json");
        let caps = if expected == Failure::NoConfigGate {
            vec![]
        } else {
            vec![subc_client_rs::config::CONFIG_GATE_CAPABILITY]
        };
        let (_wire, _, handle, _serving) = peer(
            &handler,
            &path,
            json!({"subc_ops":[], "subc_capabilities":caps}),
        )
        .await;
        let owner = Arc::new(Owner::new(
            handler.state().unwrap().store.clone(),
            handle.clone(),
            PREFRONTAL_MODULE_ID,
        ));
        handler.register_upgrade_scope_owner(&owner, &handle);
        if expected == Failure::Unscoped(UnscopedReason::NotSupported) {
            assert!(matches!(
                owner.sync_once(1).await,
                SyncOutcome::Unscoped(UnscopedReason::NotSupported)
            ));
        }
        if expected == Failure::GenerationUnready {
            handler.on_upgrade_notice(Instant::now() + WINDOW);
            let target = handler
                .inner
                .live_upgrade
                .lock()
                .gap
                .as_ref()
                .unwrap()
                .target;
            owner.begin_scope_reconnect(target);
            // The first full sync has succeeded, but readiness still needs
            // settings. A second notice must not reuse the prior generation.
            owner
                .seed_reconnected_scope_sync(
                    target,
                    vec![],
                    AcceptedSync {
                        generation: 1,
                        results: vec![],
                        ended: vec![],
                    },
                )
                .unwrap();
            let held = owner.wait_reconnect_scope_publication("held", 1, Instant::now() + WINDOW);
            tokio::pin!(held);
            assert!(futures_util::poll!(&mut held).is_pending());
            handler.on_upgrade_notice(Instant::now() + WINDOW);
            assert!(matches!(held.await, Err(ScopeWaitError::NoOwner)));
        } else {
            handler.on_upgrade_notice(Instant::now() + WINDOW);
        }
        expect_failure(&handler.inner.live_upgrade, expected);
        assert!(handler.config_apply(config_view()).await.is_err());
        assert!(handler
            .state()
            .unwrap()
            .manager
            .core_config_files()
            .user_view()
            .is_none());
    }
}

#[tokio::test]
async fn whole_gap_deadline_also_ends_dial_sync_and_settings_waits() {
    use prefrontal_core_module::scope_owner::AcceptedSync;

    #[derive(Debug)]
    enum WaitingFor {
        Dial,
        Sync,
        Settings,
    }

    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let (_wire, _, handle, _serving) = peer(
        &handler,
        &root.join("subc.json"),
        json!({"subc_ops":[], "subc_capabilities":[subc_client_rs::config::CONFIG_GATE_CAPABILITY]}),
    )
    .await;
    let store = handler.state().unwrap().store.clone();
    tokio::time::pause();
    for step in [WaitingFor::Dial, WaitingFor::Sync, WaitingFor::Settings] {
        let lifecycle = Lifecycle::default();
        let owner = Arc::new(Owner::new(
            store.clone(),
            handle.clone(),
            PREFRONTAL_MODULE_ID,
        ));
        lifecycle.lock().owner = Some(owner.clone());
        let deadline = open_gap(&lifecycle);
        let target = lifecycle.lock().gap.as_ref().unwrap().target;
        owner.begin_scope_reconnect(target);
        if matches!(step, WaitingFor::Settings) {
            owner
                .seed_reconnected_scope_sync(
                    target,
                    vec![],
                    AcceptedSync {
                        generation: 1,
                        results: vec![],
                        ended: vec![],
                    },
                )
                .unwrap();
        }

        // Simulate the pending SDK step: the current SDK does not expose the
        // upgrade notice. Drive the real scope publication wait and timer.
        let held = owner.wait_reconnect_scope_publication("held", 1, deadline + WINDOW);
        let recovery = LockRecovery::default();
        let (result, held) = tokio::join!(
            run::drive(&lifecycle, &recovery, pending(), async { Ok(()) }),
            held,
        );
        assert!(
            result.unwrap_err().to_string().contains("deadline expired"),
            "{step:?}"
        );
        assert!(
            matches!(held, Err(ScopeWaitError::NoOwner)),
            "{step:?}: {held:?}"
        );
        // Tokio rounds a timer deadline up to the next millisecond tick.
        assert!(
            (deadline..=deadline + Duration::from_millis(1)).contains(&Instant::now()),
            "{step:?}"
        );
    }
}

#[tokio::test]
async fn unexpected_sdk_resume_fails_closed_before_a_scope_frame_or_ack_effect() {
    let fixture =
        prefrontal_core_module::scope_owner::tests::Fixture::new("live-upgrade-no-notice");
    let path = fixture.scratch.path().join("subc.json");
    let handler = handler(path.clone());
    let (_wire, _, handle, _serving) = peer(
        &handler,
        &path,
        json!({"subc_ops":[], "subc_capabilities":[]}),
    )
    .await;
    assert!(handler.check_resume(&handle).await.is_err());
    let hook = handler.resume_scope_sync(&handle);
    tokio::pin!(hook);
    assert!(futures_util::poll!(&mut hook).is_pending());
    expect_failure(&handler.inner.live_upgrade, Failure::ResumeUnavailable);
    let ack = serde_json::from_value(json!({
        "negotiated_ver":1, "subc_ops":["scope.apply"],
        "subc_capabilities":[prefrontal_core_module::activity_ledger::CAPABILITY],
    }))
    .unwrap();
    handler.on_hello_ack(&ack).await;
    assert!(!handler
        .inner
        .scope_apply_supported
        .load(std::sync::atomic::Ordering::Acquire));
    assert!(!handler
        .inner
        .activity_supported
        .load(std::sync::atomic::Ordering::Acquire));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn production_inherited_hello_advertises_live_upgrade() {
    inherited_upgrade_notice(false, "production_inherited_hello_advertises_live_upgrade").await;
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn wire_upgrade_notice_reaches_the_lifecycle() {
    inherited_upgrade_notice(true, "wire_upgrade_notice_reaches_the_lifecycle").await;
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn inherited_upgrade_notice(send_notice: bool, test_name: &str) {
    use std::os::{unix::fs::MetadataExt, unix::net::UnixStream};
    use std::process::Stdio;
    use subc_os::registration_channel::{DAEMON_PID_ENV, REGISTRATION_FD_ENV};
    use subc_protocol::session::LIVE_UPGRADE_CAPABILITY;

    const CHILD_CONNECTION: &str = "PREFRONTAL_TEST_LIVE_UPGRADE_HELLO_CONNECTION";
    if let Some(path) = std::env::var_os(CHILD_CONNECTION) {
        let path = PathBuf::from(path);
        if !send_notice {
            // The parent ends the registration before an ACK, so no store is opened.
            let result = tokio::task::spawn_blocking(move || run::serve_process(path))
                .await
                .unwrap();
            assert!(result.is_err());
            return;
        }
        let handler = handler(path.clone());
        let manifest = ModuleManifest::builder(PREFRONTAL_MODULE_ID, "1")
            .registration_channel(true)
            .build();
        let (_, serving) = subc_client_rs::ServeOptions::default()
            .with_live_upgrade(true)
            .serve_with_handle(&path, manifest, handler.clone())
            .await
            .unwrap()
            .unwrap();
        let lifecycle = &handler.inner.live_upgrade;
        let result = run::drive(lifecycle, &LockRecovery::default(), serving, pending()).await;
        assert!(result.is_err());
        expect_failure(lifecycle, Failure::StartupUncommitted);
        return;
    }

    let scratch = prefrontal_test_support::ScratchDir::new("production-upgrade-hello");
    let path = scratch.path().join("subc.json");
    discovery(&path, 1); // Only the inherited registration socket can connect.
    let (daemon, module) = UnixStream::pair().unwrap();
    let inode = std::fs::File::from(std::os::fd::OwnedFd::from(module.try_clone().unwrap()))
        .metadata()
        .unwrap()
        .ino();
    // Spawn with the socket as stdin, then move it to the registration fd
    // before exec. No descriptor in the test process has to be made inheritable.
    let mut command = tokio::process::Command::new("sh");
    command
        .args([
            "-c",
            "exec 3<&0 </dev/null; exec \"$@\"",
            "registration-test",
        ])
        .arg(prefrontal_test_support::current_test_exe().unwrap())
        .arg("--exact")
        .arg(format!(
            "{}::{test_name}",
            module_path!().split_once("::").unwrap().1
        ))
        .envs(prefrontal_test_support::fenced_subc_daemon_env(
            scratch.path(),
        ))
        .env(CHILD_CONNECTION, &path)
        .env(DAEMON_PID_ENV, std::process::id().to_string())
        .env(REGISTRATION_FD_ENV, format!("3:{inode}"))
        .env("SUBC_MODULE_ID", PREFRONTAL_MODULE_ID)
        .env_remove("SUBC_LAUNCH_NONCE")
        .env_remove("SUBC_LAUNCH_NONCE_FD")
        .env_remove("SUBC_LAUNCH_NONCE_PIPE")
        .stdin(Stdio::from(std::os::fd::OwnedFd::from(module)))
        .kill_on_drop(true);
    let mut child = command.spawn().unwrap();
    drop(command);
    daemon.set_nonblocking(true).unwrap();
    let mut daemon = tokio::net::UnixStream::from_std(daemon).unwrap();
    authenticate_server(&mut daemon, &KEY, &DAEMON, "test", BUDGET)
        .await
        .unwrap();
    let hello = timeout(BUDGET, read_frame(&mut daemon))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    let header = hello.header;
    let hello: subc_protocol::ModuleHelloBody = serde_json::from_slice(&hello.body).unwrap();
    assert!(hello.launch_nonce.is_none());
    assert!(hello
        .module_capabilities
        .unwrap_or_default()
        .iter()
        .any(|cap| cap == LIVE_UPGRADE_CAPABILITY),);
    let _keep_open_until_child_exits = if send_notice {
        reply(&mut daemon, header.ver, header.corr, FrameType::HelloAck, json!({
            "negotiated_ver":header.ver, "subc_ops":[], "subc_capabilities":[LIVE_UPGRADE_CAPABILITY],
            "resume_token":"test-token",
        })).await;
        reply(&mut daemon, header.ver, 0, FrameType::Push, json!({
            "op":"module.upgrading", "reconnect_by_ms":crate::now_ms() + WINDOW.as_millis() as u64,
        })).await;
        Some(daemon)
    } else {
        drop(daemon);
        None
    };
    assert!(timeout(BUDGET, child.wait())
        .await
        .unwrap()
        .unwrap()
        .success());
}
