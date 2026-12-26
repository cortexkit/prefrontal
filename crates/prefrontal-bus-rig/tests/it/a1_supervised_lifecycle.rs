// The daemon restart controls exercise Unix signal delivery: SIGTERM and
// escalation to SIGKILL when a module ignores SIGTERM.
#![cfg(unix)]

use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prefrontal_bus_rig::{
    ArmId, ResultStatus, RigReport, ServerDiscovery, SkipRecord, SERVER_ABSENT_REASON,
    SERVER_TOO_OLD_REASON,
};
use prefrontal_test_support::SubcDaemonBinary;
use prefrontal_test_support::TestDaemon as Child;
use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout, Instant};

const MODULE_ID: &str = "nats";
const CONTROL_NAME: &str = "declaration-removed-hits-drain-ceiling";
const SCRIPT_DECLARED_CONTROL_NAME: &str = "script-under-declaration-dies-by-sigterm";
const SUBC_ARG_SKIP_REASON: &str = "subc-protocol-none-appends-subc-arg";
const SUBC_ARG_REFUSAL: &str = "flag provided but not defined: -subc";
const SETUP_TIMEOUT: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Debug, Clone)]
struct RestartObservation {
    entry: Value,
    requested_at_ms: u64,
    drain_timeout_ms: u64,
}

impl RestartObservation {
    fn at_ms(&self) -> u64 {
        self.entry["at_ms"].as_u64().expect("terminal at_ms")
    }

    fn elapsed_ms(&self) -> u64 {
        self.at_ms()
            .checked_sub(self.requested_at_ms)
            .expect("terminal record must not predate restart request")
    }
}

enum DaemonStart {
    Ready(ScratchDaemon),
    AppendedSubcArg(String),
}

enum ModuleFixture<'a> {
    Nats(&'a Path),
    SleepScript,
    TermResistantSleepScript,
}

struct ScratchDaemon {
    child: Child,
    _directory: TempDir,
    connection_file: PathBuf,
    config_path: PathBuf,
    nats_address: Option<String>,
    data_home: PathBuf,
    logs_dir: PathBuf,
}

impl ScratchDaemon {
    async fn start(
        label: &str,
        subc_core: &SubcDaemonBinary,
        fixture: ModuleFixture<'_>,
        protocol_none: bool,
    ) -> DaemonStart {
        let directory = tempfile::Builder::new()
            .prefix(label)
            .tempdir_in(prefrontal_test_support::scratch_root())
            .expect("create A1 scratch directory");
        let config_dir = directory.path().join("config/cortexkit");
        let runtime_dir = directory.path().join("runtime");
        let data_home = directory.path().join("data");
        let store_dir = directory.path().join("nats-store");
        for path in [&config_dir, &runtime_dir, &data_home, &store_dir] {
            std::fs::create_dir_all(path).expect("create isolated daemon directory");
        }

        let (program, args, nats_address) = match fixture {
            ModuleFixture::Nats(nats_server) => {
                let listener = TcpListener::bind("127.0.0.1:0").expect("reserve NATS port");
                let port = listener.local_addr().expect("reserved NATS address").port();
                drop(listener);
                (
                    nats_server.to_path_buf(),
                    vec![
                        "--jetstream".to_owned(),
                        "--store_dir".to_owned(),
                        store_dir.to_string_lossy().into_owned(),
                        "--port".to_owned(),
                        port.to_string(),
                    ],
                    Some(format!("127.0.0.1:{port}")),
                )
            }
            ModuleFixture::SleepScript | ModuleFixture::TermResistantSleepScript => {
                let script = directory.path().join("ignore-subc-argv.sh");
                let body = if matches!(fixture, ModuleFixture::TermResistantSleepScript) {
                    "#!/bin/sh\ntrap '' TERM\n: > \"$0.ready\"\nexec sleep 3600\n"
                } else {
                    "#!/bin/sh\nexec sleep 3600\n"
                };
                std::fs::write(&script, body).expect("write sleep control script");
                let mut permissions = std::fs::metadata(&script)
                    .expect("sleep control script metadata")
                    .permissions();
                permissions.set_mode(0o700);
                std::fs::set_permissions(&script, permissions)
                    .expect("make sleep control script executable");
                (script, Vec::new(), None)
            }
        };

        let mut module = json!({
            "program": program,
            "args": args,
            "drain_timeout_ms": 2000
        });
        if protocol_none {
            module["protocol"] = json!("none");
        }
        let config = json!({
            "version": 1,
            "modules": { MODULE_ID: module }
        });
        let config_path = config_dir.join("subc.jsonc");
        std::fs::write(
            &config_path,
            serde_json::to_vec_pretty(&config).expect("encode subc config"),
        )
        .expect("write subc config");

        let daemon_stderr = std::fs::File::create(directory.path().join("daemon.stderr.log"))
            .expect("create daemon stderr log");
        // The daemon's run directory is derived from the data home. The fenced
        // command redirects it (and every other ambient root) into the scratch
        // directory, keeping child captures out of the operator's live run
        // directory (subconscious/crates/subc-core/src/main.rs:107-115).
        let child = subc_core
            .command(directory.path())
            .env("SUBC_PORT", "0")
            .stdout(Stdio::null())
            .stderr(Stdio::from(daemon_stderr))
            .kill_on_drop(true)
            .spawn()
            .expect("spawn scratch ck-subc daemon");

        let connection_file = runtime_dir.join("subc-connection.json");
        wait_for_path(&connection_file, "subc connection file").await;

        // The daemon opens a dated segment at boot. Its presence is a positive
        // control that the XDG_DATA_HOME fence is active rather than silently using
        // the operator's data home (subconscious/crates/subc-core/src/main.rs:111-138).
        let logs_dir = data_home.join("cortexkit/run/logs");
        let rig_daemon_log = wait_for_daemon_log(&logs_dir).await;
        assert!(rig_daemon_log.starts_with(&data_home));

        let mut daemon = Self {
            child,
            _directory: directory,
            connection_file,
            config_path,
            nats_address,
            data_home,
            logs_dir,
        };
        if let Some(address) = daemon.nats_address.as_deref() {
            match wait_for_nats_preflight(address, &daemon.logs_dir).await {
                Ok(()) => {
                    daemon.wait_for_running().await;
                    DaemonStart::Ready(daemon)
                }
                Err(observed) => {
                    daemon.shutdown().await;
                    DaemonStart::AppendedSubcArg(observed)
                }
            }
        } else {
            daemon.wait_for_running().await;
            if matches!(fixture, ModuleFixture::TermResistantSleepScript) {
                wait_for_path(
                    &daemon._directory.path().join("ignore-subc-argv.sh.ready"),
                    "SIGTERM-ignore readiness marker",
                )
                .await;
            }
            sleep(POLL_INTERVAL).await;
            daemon.wait_for_running().await;
            assert!(
                daemon.terminal_entries(50).await.is_empty(),
                "sleep control exited or was restarted before the requested restart"
            );
            DaemonStart::Ready(daemon)
        }
    }

    fn drain_timeout_ms(&self) -> u64 {
        let config: Value = serde_json::from_slice(
            &std::fs::read(&self.config_path).expect("read the config written by the A1 arm"),
        )
        .expect("decode the config written by the A1 arm");
        config["modules"][MODULE_ID]["drain_timeout_ms"]
            .as_u64()
            .expect("declared nats drain_timeout_ms")
    }

    async fn restart(&self) -> RestartObservation {
        let baseline = self.terminal_entries(100).await.len();
        let requested_at_ms = unix_ms();
        let response = self
            .rpc(
                101,
                json!({ "op": "supervisor.restart", "module_id": MODULE_ID }),
            )
            .await;
        assert_eq!(response["op"], "supervisor.ack");
        assert_eq!(response["module_id"], MODULE_ID);
        assert_eq!(response["applied"], true);

        if let Some(address) = self.nats_address.as_deref() {
            wait_for_nats(address, &self.logs_dir).await;
        }
        self.wait_for_running().await;
        let entry = self.wait_for_new_terminal(baseline).await;
        RestartObservation {
            entry,
            requested_at_ms,
            drain_timeout_ms: self.drain_timeout_ms(),
        }
    }

    async fn terminal_entries(&self, corr: u64) -> Vec<Value> {
        self.rpc(
            corr,
            json!({ "op": "supervisor.terminals", "module_id": MODULE_ID }),
        )
        .await["entries"]
            .as_array()
            .expect("terminal history entries")
            .clone()
    }

    async fn wait_for_new_terminal(&self, baseline: usize) -> Value {
        let deadline = Instant::now() + SETUP_TIMEOUT;
        let mut corr = 200;
        loop {
            let entries = self.terminal_entries(corr).await;
            if entries.len() > baseline {
                return entries.last().expect("newest terminal entry").clone();
            }
            assert!(
                Instant::now() < deadline,
                "nats terminal record did not appear within {SETUP_TIMEOUT:?}"
            );
            corr += 1;
            sleep(POLL_INTERVAL).await;
        }
    }

    async fn wait_for_running(&self) {
        // Neither fixture has to register on the subc wire: protocol:none declares
        // that it never will, while the script deliberately never sends HELLO. The
        // prober arms only after registration advertises health.check, so process
        // state is the script's complete readiness signal
        // (subconscious/crates/subc-daemon/src/supervise.rs:2186-2201).
        let deadline = Instant::now() + SETUP_TIMEOUT;
        let mut corr = 1_000;
        loop {
            let response = self.rpc(corr, json!({ "op": "supervisor.list" })).await;
            let running = response["modules"].as_array().is_some_and(|modules| {
                modules
                    .iter()
                    .any(|module| module["module_id"] == MODULE_ID && module["state"] == "running")
            });
            if running {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "control fixture did not return to running within {SETUP_TIMEOUT:?}: {response}"
            );
            corr += 1;
            sleep(POLL_INTERVAL).await;
        }
    }

    async fn rpc(&self, corr: u64, body: Value) -> Value {
        let connection = connection_file::read(&self.connection_file)
            .expect("read scratch daemon connection file");
        let endpoint = connection
            .endpoints
            .first()
            .expect("scratch daemon connection endpoint");
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .expect("connect scratch daemon control client");
        authenticate_client(&mut stream, &connection, Duration::from_secs(2))
            .await
            .expect("authenticate scratch daemon control client");
        let request = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            corr,
            serde_json::to_vec(&body).expect("encode control request"),
        )
        .expect("build control request");
        write_frame(&mut stream, &request)
            .await
            .expect("write control request");
        let frame = timeout(SETUP_TIMEOUT, read_frame(&mut stream))
            .await
            .expect("control response deadline")
            .expect("read control response")
            .expect("daemon closed before control response");
        assert_eq!(
            frame.header.ty,
            FrameType::Response,
            "control body: {}",
            String::from_utf8_lossy(&frame.body)
        );
        assert_eq!(frame.header.channel, 0);
        assert_eq!(frame.header.corr, corr);
        serde_json::from_slice(&frame.body).expect("decode control response")
    }

    async fn shutdown(&mut self) {
        let response = self
            .rpc(
                9_000,
                json!({
                    "op": "supervisor.set_enabled",
                    "module_id": MODULE_ID,
                    "enabled": false
                }),
            )
            .await;
        assert_eq!(response["op"], "supervisor.ack");
        if let Some(address) = self.nats_address.as_deref() {
            wait_for_nats_stopped(address).await;
        }

        let pid = self.child.id().expect("scratch daemon pid");
        let status = std::process::Command::new("kill")
            .arg("-TERM")
            .arg(pid.to_string())
            .status()
            .expect("signal scratch daemon");
        assert!(status.success(), "SIGTERM scratch daemon");
        let wait =
            Duration::from_millis(self.drain_timeout_ms()).saturating_add(Duration::from_secs(5));
        if timeout(wait, self.child.wait()).await.is_err() {
            self.child.start_kill().expect("kill stuck scratch daemon");
            self.child.wait().await.expect("reap scratch daemon");
        }
        assert!(self.data_home.starts_with(self._directory.path()));
    }
}

impl Drop for ScratchDaemon {
    fn drop(&mut self) {
        self.child.stop();
    }
}

async fn exercise_half(
    label: &str,
    subc_core: &SubcDaemonBinary,
    fixture: ModuleFixture<'_>,
    protocol_none: bool,
) -> Result<RestartObservation, String> {
    let mut daemon = match ScratchDaemon::start(label, subc_core, fixture, protocol_none).await {
        DaemonStart::Ready(daemon) => daemon,
        DaemonStart::AppendedSubcArg(observed) => return Err(observed),
    };
    let observation = daemon.restart().await;
    daemon.shutdown().await;
    Ok(observation)
}

async fn wait_for_path(path: &Path, description: &str) {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "{description} did not appear at {} within {SETUP_TIMEOUT:?}",
            path.display()
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_daemon_log(logs_dir: &Path) -> PathBuf {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    loop {
        if let Ok(entries) = std::fs::read_dir(logs_dir) {
            if let Some(path) = entries
                .filter_map(Result::ok)
                .map(|entry| entry.path())
                .find(|path| {
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| name.starts_with("subc.") && name.ends_with(".log"))
                })
            {
                return path;
            }
        }
        assert!(
            Instant::now() < deadline,
            "daemon log did not appear under rig XDG_DATA_HOME at {} within {SETUP_TIMEOUT:?}",
            logs_dir.display()
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_nats_preflight(address: &str, logs_dir: &Path) -> Result<(), String> {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    loop {
        if TcpStream::connect(address).await.is_ok() {
            return Ok(());
        }
        let child_log = logs_dir.join(format!("{MODULE_ID}.stderr.log"));
        if let Ok(body) = std::fs::read_to_string(&child_log) {
            if let Some(line) = body.lines().find(|line| *line == SUBC_ARG_REFUSAL) {
                return Err(line.to_owned());
            }
        }
        assert!(
            Instant::now() < deadline,
            "nats-server did not listen on {address} within {SETUP_TIMEOUT:?}; rig logs:\n{}",
            render_logs(logs_dir)
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_nats(address: &str, logs_dir: &Path) {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    while TcpStream::connect(address).await.is_err() {
        assert!(
            Instant::now() < deadline,
            "nats-server did not listen on {address} within {SETUP_TIMEOUT:?}; rig logs:\n{}",
            render_logs(logs_dir)
        );
        sleep(POLL_INTERVAL).await;
    }
}

fn render_logs(logs_dir: &Path) -> String {
    let Ok(entries) = std::fs::read_dir(logs_dir) else {
        return format!("{} is absent", logs_dir.display());
    };
    let mut rendered = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .map(|path| {
            let body = std::fs::read_to_string(&path)
                .unwrap_or_else(|error| format!("<unreadable: {error}>"));
            format!("--- {} ---\n{body}", path.display())
        })
        .collect::<Vec<_>>();
    rendered.sort();
    rendered.join("\n")
}

async fn wait_for_nats_stopped(address: &str) {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    while TcpStream::connect(address).await.is_ok() {
        assert!(
            Instant::now() < deadline,
            "nats-server remained reachable on {address} after supervisor stop"
        );
        sleep(POLL_INTERVAL).await;
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after unix epoch")
        .as_millis()
        .try_into()
        .expect("unix milliseconds fit u64")
}

/// The gating half proves the supervisor ASKED the server to stop and it complied
/// inside the declared ceiling. A server that handles SIGTERM (nats-server does:
/// it flushes JetStream and exits 0) leaves no signal in the record, only a clean
/// exit; a process that does not handle it dies by the signal. Both are the
/// requested stop honoured; what neither may show is SIGKILL, or an exit at or
/// past the ceiling. A clean exit without a signal is valid: requiring a
/// recorded SIGTERM would reject a server that handled the request and exited 0.
fn validate_gating_terminal(observation: &RestartObservation) -> Result<(), String> {
    let signal = observation.entry["exit_signal"].as_i64();
    let code = observation.entry.get("exit_code").and_then(Value::as_i64);
    let honoured = matches!((signal, code), (None, Some(0)) | (Some(15), None));
    if !honoured {
        return Err(format!(
            "protocol:none restart must end in a clean exit or a SIGTERM death, never SIGKILL: {}",
            observation.entry
        ));
    }
    if observation.elapsed_ms() >= observation.drain_timeout_ms {
        return Err(format!(
            "protocol:none restart terminal took {}ms, at or beyond config drain_timeout_ms={}ms",
            observation.elapsed_ms(),
            observation.drain_timeout_ms
        ));
    }
    Ok(())
}

fn validate_script_declared_terminal(observation: &RestartObservation) -> Result<(), String> {
    let signal = observation.entry["exit_signal"].as_i64();
    let code = observation.entry.get("exit_code").and_then(Value::as_i64);
    if (signal, code) != (Some(15), None) {
        return Err(format!(
            "protocol:none sleep script must die by SIGTERM (15): {}",
            observation.entry
        ));
    }
    if observation.elapsed_ms() >= observation.drain_timeout_ms {
        return Err(format!(
            "protocol:none sleep-script terminal took {}ms, at or beyond config drain_timeout_ms={}ms",
            observation.elapsed_ms(),
            observation.drain_timeout_ms
        ));
    }
    Ok(())
}

fn validate_control_terminal(observation: &RestartObservation) -> Result<(), String> {
    if observation.entry["exit_signal"].as_i64() != Some(9) {
        return Err(format!(
            "declaration-removed restart must record SIGKILL (9): {}",
            observation.entry
        ));
    }
    if observation
        .entry
        .get("exit_code")
        .and_then(Value::as_i64)
        .is_some()
    {
        return Err(format!(
            "declaration-removed signal exit must not record an exit code: {}",
            observation.entry
        ));
    }
    if observation.elapsed_ms() < observation.drain_timeout_ms {
        return Err(format!(
            "declaration-removed restart terminal took {}ms, before config drain_timeout_ms={}ms",
            observation.elapsed_ms(),
            observation.drain_timeout_ms
        ));
    }
    Ok(())
}

fn synthetic_observation(
    signal: Option<i64>,
    code: Option<i64>,
    elapsed_ms: u64,
    drain_timeout_ms: u64,
) -> RestartObservation {
    let requested_at_ms = 10_000;
    let mut entry = json!({
        "at_ms": requested_at_ms + elapsed_ms,
        "disposition": "restarting",
    });
    if let Some(signal) = signal {
        entry["exit_signal"] = json!(signal);
    }
    if let Some(code) = code {
        entry["exit_code"] = json!(code);
    }
    RestartObservation {
        entry,
        requested_at_ms,
        drain_timeout_ms,
    }
}

#[test]
fn a1_terminal_assertions_discriminate_sigterm_gate_from_sigkill_control() {
    let clean_exit = synthetic_observation(None, Some(0), 20, 2_000);
    let sigterm_death = synthetic_observation(Some(15), None, 20, 2_000);
    let sigkill = synthetic_observation(Some(9), None, 2_000, 2_000);
    let slow_clean_exit = synthetic_observation(None, Some(0), 2_000, 2_000);

    assert!(validate_gating_terminal(&clean_exit).is_ok());
    assert!(validate_gating_terminal(&sigterm_death).is_ok());
    assert!(validate_gating_terminal(&sigkill).is_err());
    assert!(validate_gating_terminal(&slow_clean_exit).is_err());
    assert!(validate_script_declared_terminal(&sigterm_death).is_ok());
    assert!(validate_script_declared_terminal(&clean_exit).is_err());
    assert!(validate_script_declared_terminal(&sigkill).is_err());
    assert!(validate_control_terminal(&sigkill).is_ok());
    assert!(validate_control_terminal(&clean_exit).is_err());
    assert!(validate_control_terminal(&sigterm_death).is_err());

    // The control bound moves with the declared drain ceiling, not a constant.
    let after_short_ceiling = synthetic_observation(Some(9), None, 1_500, 1_000);
    let mut before_long_ceiling = after_short_ceiling.clone();
    before_long_ceiling.drain_timeout_ms = 2_000;
    assert!(validate_control_terminal(&after_short_ceiling).is_ok());
    assert!(validate_control_terminal(&before_long_ceiling).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a1_supervised_nats_restart_records_sigterm_and_control_hits_drain_ceiling() {
    let server = match ServerDiscovery::discover() {
        ServerDiscovery::Available(server) => server,
        ServerDiscovery::Skipped(skip) => {
            assert!(
                matches!(
                    skip.reason.as_str(),
                    SERVER_ABSENT_REASON | SERVER_TOO_OLD_REASON
                ),
                "A1 must use an existing named nats-server skip: {}",
                skip.reason
            );
            let mut report = RigReport::new();
            report.record_skip(
                ArmId::A1SupervisedLifecycle,
                SkipRecord::named(
                    "nats-server at or above the declared minimum",
                    skip.reason,
                    skip.observed_version.or(skip.failure_output),
                )
                .expect("named A1 skip"),
            );
            eprintln!(
                "A1 recorded skip: {}",
                serde_json::to_string(&report).expect("encode A1 skip")
            );
            panic!("A1 requires a supported nats-server");
        }
    };

    let subc_core = SubcDaemonBinary::build();
    let gating = match exercise_half(
        "bus-rig-a1-protocol-none-",
        &subc_core,
        ModuleFixture::Nats(&server.binary),
        true,
    )
    .await
    {
        Ok(observation) => observation,
        Err(observed) => {
            assert_eq!(observed, SUBC_ARG_REFUSAL);
            let mut report = RigReport::new();
            report.record_skip(
                ArmId::A1SupervisedLifecycle,
                SkipRecord::named(
                    "SUBC spawn omits --subc for protocol:none",
                    SUBC_ARG_SKIP_REASON,
                    Some(observed),
                )
                .expect("named protocol:none spawn skip"),
            );
            eprintln!(
                "A1 recorded skip: {}",
                serde_json::to_string(&report).expect("encode A1 protocol:none spawn skip")
            );
            panic!("A1 requires Subconscious to launch protocol:none modules without --subc");
        }
    };
    eprintln!(
        "A1 protocol-none terminal entry: {}",
        serde_json::to_string(&gating.entry).unwrap()
    );
    validate_gating_terminal(&gating).expect("A1 protocol:none terminal contract");

    let script_declared = exercise_half(
        "bus-rig-a1-script-protocol-none-",
        &subc_core,
        ModuleFixture::SleepScript,
        true,
    )
    .await
    .expect("protocol:none sleep script must reach restart");
    eprintln!(
        "A1 sleep-script protocol-none terminal entry: {}",
        serde_json::to_string(&script_declared.entry).unwrap()
    );
    validate_script_declared_terminal(&script_declared)
        .expect("A1 protocol:none sleep-script terminal contract");

    // The daemon sends SIGTERM even when a child has not registered with it. Test that
    // case separately, then verify a child that ignores SIGTERM is killed with SIGKILL
    // only after the configured stop timeout.
    let undeclared = exercise_half(
        "bus-rig-a1-script-pre-hello-",
        &subc_core,
        ModuleFixture::SleepScript,
        false,
    )
    .await
    .expect("pre-HELLO sleep script must reach restart");
    validate_script_declared_terminal(&undeclared)
        .expect("A1 pre-HELLO sleep-script SIGTERM contract");

    let control = exercise_half(
        "bus-rig-a1-script-declaration-removed-",
        &subc_core,
        ModuleFixture::TermResistantSleepScript,
        false,
    )
    .await
    .expect("declaration-removed sleep script must reach restart");
    eprintln!(
        "A1 sleep-script declaration-removed terminal entry: {}",
        serde_json::to_string(&control.entry).unwrap()
    );
    validate_control_terminal(&control).expect("A1 declaration-removed terminal contract");

    let mut report = RigReport::new();
    report
        .record_result(
            ArmId::A1SupervisedLifecycle,
            ResultStatus::Passed,
            format!(
                "nats protocol:none newest terminal {}; sleep script protocol:none newest terminal {}; pre-HELLO sleep script newest terminal {}; SIGTERM-resistant sleep script declaration removed newest terminal {}",
                gating.entry, script_declared.entry, undeclared.entry, control.entry
            ),
            [(SCRIPT_DECLARED_CONTROL_NAME, true), (CONTROL_NAME, true)],
        )
        .expect("record passing A1 result");
    let record = report
        .arms
        .get(&ArmId::A1SupervisedLifecycle)
        .expect("recorded A1 arm");
    assert_eq!(
        record.result.as_ref().map(|result| result.status),
        Some(ResultStatus::Passed)
    );
    assert_eq!(record.controls.get(CONTROL_NAME), Some(&true));
    assert_eq!(
        record.controls.get(SCRIPT_DECLARED_CONTROL_NAME),
        Some(&true)
    );
    eprintln!(
        "A1 rig report: {}",
        serde_json::to_string(&report).expect("encode A1 result")
    );
}
