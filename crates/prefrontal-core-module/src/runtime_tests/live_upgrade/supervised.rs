use std::fs;
use std::future::Future;
use std::os::unix::{fs::MetadataExt, net::UnixStream as StdUnixStream, process::CommandExt};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use futures_util::FutureExt;
use prefrontal_core_module::shutdown::ExitReport;
use prefrontal_test_support::{
    current_test_exe, fenced_subc_daemon_env, registration_fixture, ScratchDir,
};
use serde_json::{json, Value};
use subc_client_rs::ServeOptions;
use subc_daemon::stderr_tail::TailEntry;
use subc_daemon::{ModuleSpec, Registry, RestartPolicy, SupervisedModule, Supervisor};
use subc_os::registration_channel::{DAEMON_PID_ENV, REGISTRATION_FD_ENV};
use subc_protocol::config::ConfigGetReply;
use subc_protocol::scope::{SCOPE_APPLY_OP, SCOPE_SYNC_OP};
use subc_protocol::session::{ModuleControlCommand, MODULE_TO_SUBC_OP_CATALOG_UPDATE};
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, ModuleHelloBody, Priority};
use subc_transport::connection_file::{self, ConnectionInfo, Endpoint, LocalEndpoint};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::io::AsyncReadExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::time::{sleep, timeout};

use super::tests::{config_view, DAEMON, KEY};
use crate::PREFRONTAL_MODULE_ID;

#[path = "supervised_probe.rs"]
mod probe;
#[cfg(target_os = "macos")]
#[path = "supervised_trampoline.rs"]
mod trampoline;

const BUDGET: Duration = Duration::from_secs(25);
const OPS: &[&str] = &[
    SCOPE_APPLY_OP,
    SCOPE_SYNC_OP,
    MODULE_TO_SUBC_OP_CATALOG_UPDATE,
];
const CHILD_ROOT: &str = "PREFRONTAL_SUPERVISED_UPGRADE_TEST_ROOT";
const CHILD_REGISTRATION: &str = "PREFRONTAL_SUPERVISED_UPGRADE_TEST_REGISTRATION";
const CHILD_PROBE: &str = "PREFRONTAL_SUPERVISED_UPGRADE_TEST_PROBE";
const CHILD_DAEMON_PID: &str = "PREFRONTAL_SUPERVISED_UPGRADE_TEST_DAEMON_PID";
const CHILD_TEST: &str = "live_upgrade::supervised_tests::module_process";

#[test]
#[ignore = "entry point for the supervisor, not a standalone test"]
fn module_process() {
    let root = PathBuf::from(std::env::var_os(CHILD_ROOT).expect("supervisor test root"));
    if std::env::var_os(REGISTRATION_FD_ENV).is_none() {
        inherit_registration(&PathBuf::from(
            std::env::var_os(CHILD_REGISTRATION).expect("registration socket path"),
        ));
    }
    prefrontal_base::test_mode::mark_binary_process();
    crate::core_log::install(crate::core_log::stderr_sink()).unwrap();
    let result = super::run::serve_process_with(
        root.join("subc.json"),
        ServeOptions::default().with_live_upgrade(true),
        Some(probe::booted),
    );
    if let Err(error) = result {
        eprintln!("Error: {error:?}");
        std::process::exit(1);
    }
}

fn inherit_registration(path: &Path) -> ! {
    let mailbox = StdUnixStream::connect(path).unwrap();
    mailbox.set_read_timeout(Some(BUDGET)).unwrap();
    let socket = registration_fixture::receive_endpoint(&mailbox).unwrap();
    drop(mailbox);
    let inode = fs::File::from(std::os::fd::OwnedFd::from(socket.try_clone().unwrap()))
        .metadata()
        .unwrap()
        .ino();
    // The fixture owns the daemon end; re-exec gives the SDK the same inherited
    // FD it gets from subc. `exec` keeps this child's process ID; the SDK reads the
    // supervisor's process ID from the daemon-PID environment variable instead.
    let error = Command::new("sh")
        .args(["-c", "exec 3<&0 </dev/null; exec \"$@\"", "upgrade-test"])
        .arg(prefrontal_test_support::current_test_exe().unwrap())
        .args(["--ignored", "--exact", CHILD_TEST, "--nocapture"])
        .env(REGISTRATION_FD_ENV, format!("3:{inode}"))
        .env(DAEMON_PID_ENV, std::env::var_os(CHILD_DAEMON_PID).unwrap())
        .stdin(Stdio::from(std::os::fd::OwnedFd::from(socket)))
        .exec();
    panic!("exec with registration socket: {error}");
}

struct Rig {
    module: SupervisedModule,
    _supervisor: Supervisor,
    registration: UnixListener,
    probe: UnixListener,
    scratch: ScratchDir,
    // macOS caps a Unix socket path at 104 bytes, which the scratch root
    // exceeds, so the registration socket lives in a short directory of its own.
    socket_dir: tempfile::TempDir,
}

impl Rig {
    async fn spawn() -> Self {
        let scratch = ScratchDir::new("upg");
        let root = scratch.path();
        // A cold test-store template runs the migration ladder. Prepare it
        // before starting the child so migration I/O doesn't spend the wire
        // scenario's budget or race the module's protocol deadlines.
        assert!(
            prefrontal_core_store::copy_migrated_template_for_tests(&crate::dev_descriptor(
                PREFRONTAL_MODULE_ID,
                root.join("store.db").to_string_lossy()
            ),)
            .expect("prepare the supervised module's migrated store")
        );
        let socket_dir = tempfile::Builder::new()
            .prefix("pfu")
            .tempdir_in("/tmp")
            .unwrap();
        let reg = socket_dir.path().join("reg");
        let registration = UnixListener::bind(&reg).unwrap();
        let probe_path = socket_dir.path().join("probe");
        let probe = UnixListener::bind(&probe_path).unwrap();
        connection(&root.join("subc.json"), socket_dir.path().join("before"));
        let program = current_test_exe().unwrap();
        let supervisor = Supervisor::new(
            Arc::new(Registry::default()),
            RestartPolicy::new(1, Duration::from_millis(50)),
        )
        .with_drain_timeout(Duration::from_millis(250))
        .with_capture_logs_dir(root.join("logs"));
        #[cfg(target_os = "macos")]
        let supervisor = supervisor.with_privacy_trampoline(trampoline::stage(root, &program));
        let env = fenced_subc_daemon_env(root)
            .into_iter()
            .map(|(key, value)| (key.into_string().unwrap(), value.into_string().unwrap()))
            .chain([
                (CHILD_ROOT.into(), root.to_str().unwrap().into()),
                (CHILD_REGISTRATION.into(), reg.to_str().unwrap().into()),
                (CHILD_PROBE.into(), probe_path.to_str().unwrap().into()),
                (CHILD_DAEMON_PID.into(), std::process::id().to_string()),
            ])
            .collect();
        let module = supervisor
            .spawn_async(ModuleSpec {
                module_id: PREFRONTAL_MODULE_ID.into(),
                program,
                args: ["--ignored", "--exact", CHILD_TEST, "--nocapture"]
                    .map(str::to_owned)
                    .into(),
                env,
                reserved: false,
                reserved_prefixes: vec![],
                // The child inherits the programmable peer rather than the
                // supervisor's opaque registration service. The supervisor
                // still owns the child, stderr and the restart decision.
                protocol: serde_json::from_value(json!("none")).unwrap(),
                script: None,
                overlap: Default::default(),
                carry_containment: false,
            })
            .await
            .expect("start the supervised module fixture");
        Self {
            module,
            _supervisor: supervisor,
            registration,
            probe,
            scratch,
            socket_dir,
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.scratch.path().join(name)
    }

    fn stderr(&self) -> Vec<String> {
        self.module
            .stderr_tail(None, None)
            .entries
            .into_iter()
            .filter_map(|entry| match entry {
                TailEntry::Line { text, .. } => Some(text),
                TailEntry::ProcessStart => None,
            })
            .collect()
    }

    fn daemon_log(&self) -> PathBuf {
        self.path("data")
            .join(prefrontal_core::DATA_DIRECTORY)
            .join("daemon.log")
    }

    fn assert_tokens_not_persisted(&self) {
        let captures = self.stderr().join("\n");
        let log = fs::read(self.daemon_log()).expect("module daemon log");
        let store = fs::read(self.path("store.db")).expect("module store");
        let wal = fs::read(self.path("store.db-wal")).unwrap_or_default();
        for byte in 1..=3 {
            let encoded = token(byte);
            for sensitive in [encoded.as_bytes(), &token_bytes(byte)] {
                for (name, contents) in [
                    ("supervisor stderr", captures.as_bytes()),
                    ("daemon.log", &log),
                    ("store.db", &store),
                    ("store.db-wal", &wal),
                ] {
                    assert!(
                        !contents.windows(sensitive.len()).any(|w| w == sensitive),
                        "{name} contains resume token bytes"
                    );
                }
            }
        }
    }

    async fn initial(&self, token: &str) -> (Peer, UnixStream) {
        self.initial_answering_ready(token, true).await
    }

    async fn initial_answering_ready(
        &self,
        token: &str,
        answers_ready: bool,
    ) -> (Peer, UnixStream) {
        let (mailbox, _) = self.registration.accept().await.unwrap();
        // Do not let the child re-exec into the FD adapter until the Supervisor
        // has confirmed the native trampoline reached the module image.
        let pid = wait_for(|| self.module.status().unwrap().pid).await;
        let (daemon, module) = StdUnixStream::pair().unwrap();
        let mailbox = mailbox.into_std().unwrap();
        registration_fixture::send_endpoint(&mailbox, &module).unwrap();
        daemon.set_nonblocking(true).unwrap();
        // A successful sendmsg only queues the descriptor. Keep both the
        // mailbox and the sender's endpoint until HELLO proves child adoption.
        let mut peer = Peer::hello(UnixStream::from_std(daemon).unwrap(), None).await;
        drop((mailbox, module));
        assert_eq!(peer.registered_ready, Some(false));
        peer.answers_ready = answers_ready;
        peer.ack(self.path("store.db"), token, OPS).await;
        let probe = peer
            .answer_until(true, async {
                let (mut probe, _) = self.probe.accept().await.unwrap();
                assert_eq!(probe.read_u32().await.expect("booted child PID"), pid);
                probe
            })
            .await;
        (peer, probe)
    }

    async fn reconnect(&self, mut old: Peer, previous_token: &str) -> Peer {
        old.send(
            0,
            FrameType::Push,
            json!(ModuleControlCommand::Upgrading {
                reconnect_by_ms: crate::now_ms() + 15_000,
            }),
        )
        .await;
        drop(old);
        let path = self.socket_dir.path().join("after");
        let listener = UnixListener::bind(&path).unwrap();
        connection(&self.path("subc.json"), path);
        let (wire, _) = listener.accept().await.unwrap();
        Peer::hello(wire, Some(previous_token)).await
    }

    async fn assert_failure(&self, spawn_generation: u64, reason: &str) {
        let after = wait_for(|| {
            let status = self.module.status().unwrap();
            (status.spawn_generation > spawn_generation).then_some(status)
        })
        .await;
        assert_eq!(after.spawn_generation, spawn_generation + 1);
        assert_eq!(
            after
                .last_exit
                .expect("supervisor observed child exit")
                .code,
            Some(1)
        );

        let expected = ExitReport {
            blocking_work_left: true,
            ..ExitReport::default()
        }
        .line(&format!("serving failed ({reason})"));
        let prefix = format!("[{PREFRONTAL_MODULE_ID}] shutdown:");
        let captured = wait_for(|| {
            let lines: Vec<_> = self
                .stderr()
                .into_iter()
                .filter(|line| line.starts_with(&prefix))
                .collect();
            (!lines.is_empty()).then_some(lines)
        })
        .await;
        assert!(
            captured == [expected],
            "expected exactly one full exit report: {reason}"
        );
        // The exit report goes to standard error only, which the supervisor
        // captures; it is not copied into the module's daemon log.
        let local = fs::read_to_string(self.daemon_log()).unwrap();
        assert!(!local.lines().any(|line| line.starts_with(&prefix)));
        self.assert_tokens_not_persisted();
    }
}

fn connection(path: &Path, socket: PathBuf) {
    connection_file::write_atomic_with_local_endpoint(
        path,
        &ConnectionInfo {
            schema: 1,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: 1,
            }],
            key: KEY.into(),
            daemon_id: DAEMON,
            pid: std::process::id(),
            daemon_ver: "1".into(),
        },
        Some(&LocalEndpoint::Unix { path: socket }),
    )
    .unwrap();
}

struct Peer {
    wire: UnixStream,
    version: u8,
    hello_corr: u64,
    /// `ready` in the manifest this connection registered with.
    registered_ready: Option<bool>,
    /// `ready` of every catalog update this connection has read.
    ready_updates: Vec<Value>,
    answers_ready: bool,
}

impl Peer {
    async fn hello(mut wire: UnixStream, expected_token: Option<&str>) -> Self {
        authenticate_server(&mut wire, &KEY, &DAEMON, "upgrade-test", BUDGET)
            .await
            .unwrap();
        let hello = read_frame(&mut wire).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let body: ModuleHelloBody = serde_json::from_slice(&hello.body).unwrap();
        assert!(body.launch_nonce.is_none());
        assert!(
            body.resume_token.as_deref() == expected_token,
            "unexpected SDK resume token"
        );
        assert!(body
            .module_capabilities
            .unwrap_or_default()
            .iter()
            .any(|cap| cap == subc_protocol::session::LIVE_UPGRADE_CAPABILITY));
        Self {
            wire,
            version: hello.header.ver,
            hello_corr: hello.header.corr,
            registered_ready: body.manifest.ready,
            ready_updates: Vec::new(),
            answers_ready: true,
        }
    }

    async fn ack(&mut self, store: PathBuf, token: &str, ops: &[&str]) {
        self.send(
            self.hello_corr,
            FrameType::HelloAck,
            json!({
                "negotiated_ver": self.version,
                "machine_id": "0123456789abcdef0123456789abcdef",
                "subc_ops": ops,
                "subc_capabilities": [subc_client_rs::config::CONFIG_GATE_CAPABILITY],
                "storage": crate::dev_descriptor(PREFRONTAL_MODULE_ID, store.to_string_lossy()),
                "resume_token": token,
            }),
        )
        .await;
    }

    async fn read(&mut self) -> Frame {
        read_frame(&mut self.wire)
            .await
            .unwrap()
            .expect("module closed its wire")
    }

    async fn send(&mut self, corr: u64, ty: FrameType, value: Value) {
        let frame = Frame::build_with_version(
            self.version,
            ty,
            Flags::new(false, Priority::Interactive, false),
            0,
            0,
            corr,
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
        write_frame(&mut self.wire, &frame).await.unwrap();
    }

    async fn answer_until<T>(&mut self, allow_scopes: bool, event: impl Future<Output = T>) -> T {
        // The caller is done reading this generation when the probe responds.
        tokio::pin!(event);
        loop {
            tokio::select! {
                biased;
                result = &mut event => return result,
                frame = self.read() => {
                    if !allow_scopes {
                        let body: Value = serde_json::from_slice(&frame.body).unwrap();
                        assert!(scope_op(&body).is_none(), "unexpected scope request after repair and apply: {body}");
                    }
                    self.answer(&frame).await;
                }
            }
        }
    }

    async fn answer_until_ready_update(&mut self) {
        while self.ready_updates.is_empty() {
            let frame = self.read().await;
            self.answer(&frame).await;
        }
    }

    async fn next_scope_request(&mut self, expected: &str) -> (Frame, Value) {
        loop {
            let frame = self.read().await;
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            if let Some(op) = scope_op(&body) {
                assert_eq!(frame.header.ty, FrameType::Request);
                assert_eq!(op, expected, "unexpected scope request: {body}");
                return (frame, body);
            }
            self.answer(&frame).await;
        }
    }

    async fn answer(&mut self, frame: &Frame) {
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        let (ty, reply) = match (frame.header.ty, body["op"].as_str()) {
            (FrameType::Request, Some(MODULE_TO_SUBC_OP_CATALOG_UPDATE)) => {
                self.ready_updates.push(body["ready"].clone());
                if !self.answers_ready {
                    return;
                }
                (
                    FrameType::Response,
                    json!({"op": MODULE_TO_SUBC_OP_CATALOG_UPDATE}),
                )
            }
            (FrameType::Request, Some("config.declare")) => {
                (FrameType::Response, json!({"op":"config.declare"}))
            }
            (FrameType::Request, Some("config.get")) => (
                FrameType::Response,
                json!(ConfigGetReply::new(Some(config_view()), None)),
            ),
            (FrameType::Request, Some("scope.sync")) => {
                (FrameType::Response, scope_reply(&body, "scopes"))
            }
            (FrameType::Request, Some("scope.apply")) => {
                (FrameType::Response, scope_reply(&body, "upsert"))
            }
            (FrameType::Request, _) => (
                FrameType::Error,
                json!({
                    "code": "not_supported",
                    "message": "not offered by the upgrade test peer",
                }),
            ),
            _ => panic!("unexpected request frame type: {:?}", frame.header.ty),
        };
        self.send(frame.header.corr, ty, reply).await;
    }
}

fn scope_op(body: &Value) -> Option<&str> {
    body["op"]
        .as_str()
        .filter(|op| matches!(*op, SCOPE_SYNC_OP | SCOPE_APPLY_OP))
}

fn scope_reply(request: &Value, records_key: &str) -> Value {
    let results: Vec<_> = request[records_key]
        .as_array()
        .unwrap()
        .iter()
        .map(|record| {
            let mut result = json!({
                "ref": record["ref"], "scope_epoch": record["scope_epoch"],
                "outcome": "created", "version": 1,
            });
            if record["parent"].is_object() {
                result["parent_state"] = json!("linked");
            }
            result
        })
        .collect();
    let mut reply = json!({
        "op": request["op"], "generation": request["generation"], "results": results,
        "ended": [],
    });
    if records_key == "upsert" {
        reply["end_results"] = json!([]);
    }
    reply
}

async fn wait_for<T>(mut predicate: impl FnMut() -> Option<T>) -> T {
    loop {
        if let Some(value) = predicate() {
            return value;
        }
        sleep(Duration::from_millis(10)).await;
    }
}

fn token(byte: u8) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(token_bytes(byte))
}

fn token_bytes(seed: u8) -> [u8; 32] {
    std::array::from_fn(|i| seed.wrapping_mul(89).wrapping_add(i as u8 * 7))
}

#[tokio::test]
async fn supervised_resume_token_refusal_reports_failure_and_respawns() {
    supervised(async |rig| {
        let initial_token = token(1);
        let (original, mut probe) = rig.initial(&initial_token).await;
        probe::hold_blocking_work(&mut probe).await;
        let before = rig.module.status().unwrap();
        let mut replacement = rig.reconnect(original, &initial_token).await;
        let pending = rig.module.status().unwrap();
        assert_eq!(pending.pid, before.pid);
        assert_eq!(pending.spawn_generation, before.spawn_generation);
        replacement
            .send(
                replacement.hello_corr,
                FrameType::Error,
                json!(ErrorBody::new(
                    subc_protocol::error_codes::RESUME_REFUSED,
                    "module resume refused"
                )),
            )
            .await;
        assert!(read_frame(&mut replacement.wire).await.unwrap().is_none());
        rig.assert_failure(
            before.spawn_generation,
            "daemon live upgrade failed: the connection ended (eof)",
        )
        .await;
        drop(probe);
    })
    .await;
}

#[tokio::test]
async fn supervised_announced_upgrade_repairs_scopes_before_held_work_without_a_restart() {
    use probe::Event;

    supervised(async |rig| {
        let initial_token = token(1);
        let (mut original, mut probe) = rig.initial(&initial_token).await;
        original.answer_until_ready_update().await;
        assert_eq!(original.ready_updates, [json!(true)]);
        let before = rig.module.status().unwrap();
        let strikes = || match fs::read(rig.path("boot-strikes.json")) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => panic!("read boot strikes: {error}"),
        };
        let before_strikes = strikes();
        let mut replacement = rig.reconnect(original, &initial_token).await;
        assert_eq!(replacement.registered_ready, Some(true));
        replacement.ack(rig.path("store.db"), &token(2), OPS).await;
        let hook = replacement.read().await;
        assert_eq!(hook.header.ty, FrameType::Request);
        let hook_body: Value = serde_json::from_slice(&hook.body).unwrap();
        assert_eq!(
            hook_body["op"], SCOPE_SYNC_OP,
            "the hook sync must be the first frame after the ACK"
        );
        let run = run_record(&hook_body);
        Event::HookInFlight.send(&mut probe).await;
        Event::Held.expect(&mut probe).await;
        replacement.answer(&hook).await;

        let (repair, repair_body) = replacement.next_scope_request(SCOPE_SYNC_OP).await;
        assert_eq!(
            run_record(&repair_body),
            run,
            "the pre-cut run was not preserved"
        );
        assert!(generation(&repair_body) > generation(&hook_body));
        Event::RepairInFlight.send(&mut probe).await;
        Event::RepairHeld.expect(&mut probe).await;
        replacement.answer(&repair).await;

        let (apply, apply_body) = replacement.next_scope_request(SCOPE_APPLY_OP).await;
        assert!(generation(&apply_body) > generation(&repair_body));
        let upserts = apply_body["upsert"].as_array().unwrap();
        assert_eq!(upserts.len(), 1);
        assert_eq!(upserts[0]["ref"], probe::HELD_REF);
        replacement.answer(&apply).await;
        replacement
            .answer_until(false, Event::Resumed.expect(&mut probe))
            .await;

        let after = rig.module.status().unwrap();
        assert_eq!(after.pid, before.pid);
        assert_eq!(after.spawn_generation, before.spawn_generation);
        assert_eq!(strikes(), before_strikes);
        assert!(
            replacement.ready_updates.is_empty(),
            "a module that registered as ready has nothing to update"
        );
        rig.assert_tokens_not_persisted();
    })
    .await;
}

#[tokio::test]
async fn supervised_ready_update_lost_with_the_connection_is_sent_on_the_next_one() {
    supervised(async |rig| {
        let initial_token = token(1);
        let (mut original, _probe) = rig.initial_answering_ready(&initial_token, false).await;
        original.answer_until_ready_update().await;
        let before = rig.module.status().unwrap();

        let mut replacement = rig.reconnect(original, &initial_token).await;
        // The old daemon never accepted the update, so the SDK still registers
        // with the manifest of the start.
        assert_eq!(replacement.registered_ready, Some(false));
        replacement.ack(rig.path("store.db"), &token(2), OPS).await;
        replacement.answer_until_ready_update().await;
        assert_eq!(replacement.ready_updates, [json!(true)]);
        assert_eq!(rig.module.status().unwrap().pid, before.pid);
    })
    .await;
}

fn run_record(sync: &Value) -> &Value {
    sync["scopes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["ref"] == probe::RUN)
        .expect("the full sync must carry the pre-cut program run")
}

fn generation(request: &Value) -> u64 {
    request["generation"].as_u64().unwrap()
}

#[tokio::test]
async fn supervised_replacement_missing_scope_sync_fails_closed_and_respawns() {
    supervised(async |rig| {
        let initial_token = token(1);
        let (original, mut probe) = rig.initial(&initial_token).await;
        probe::hold_blocking_work(&mut probe).await;
        let before = rig.module.status().unwrap();
        let mut replacement = rig.reconnect(original, &initial_token).await;
        replacement
            .ack(rig.path("store.db"), &token(2), &[SCOPE_APPLY_OP])
            .await;
        if let Some(frame) = read_frame(&mut replacement.wire).await.unwrap() {
            let body: Value = serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
            panic!(
                "the unvalidated replacement received {:?} ({:?})",
                frame.header.ty,
                body["op"].as_str()
            );
        }
        rig.assert_failure(
            before.spawn_generation,
            "daemon live upgrade failed: the replacement daemon does not offer scope.sync",
        )
        .await;
        drop(probe);
    })
    .await;
}

async fn supervised(scenario: impl AsyncFnOnce(&Rig)) {
    let rig = Rig::spawn().await;
    let outcome = AssertUnwindSafe(timeout(BUDGET, scenario(&rig)))
        .catch_unwind()
        .await;
    rig.module.stop().await.unwrap();
    if !matches!(outcome, Ok(Ok(()))) {
        let mut log = rig.stderr().join("\n");
        for byte in 1..=3 {
            log = log.replace(&token(byte), "<redacted>");
        }
        eprintln!("supervisor-captured stderr:\n{log}");
    }
    match outcome {
        Ok(result) => result.expect("supervised scenario did not complete"),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}
