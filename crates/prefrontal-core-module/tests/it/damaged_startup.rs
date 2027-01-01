//! Exercise startup and health on the real program's module connection.

use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};

use prefrontal_test_support::{fenced_command, fenced_subc_env_dir, stage_test_binary, ScratchDir};
use rusqlite::Connection;
use serde_json::{json, Value};
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, ModuleHelloBody, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::{
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    time::{sleep, timeout},
};

const BUDGET: Duration = Duration::from_secs(20);
const DAMAGED_STOP: Duration = Duration::from_secs(1);
const READY: &str = subc_protocol::session::MODULE_TO_SUBC_OP_CATALOG_UPDATE;
const STORE_SUMMARY: &str = "Fonsos, questions and boards can't be opened, because the database of Agent Coordination is damaged. Run `ck doctor` to see what can be done.";
const ARCHIVE_SUMMARY: &str = "Fonsos, questions and boards can't be opened, because the archive file of Agent Coordination is damaged. Run `ck doctor` to see what can be done.";

struct Peer {
    wire: TcpStream,
    child: Child,
    version: u8,
}

impl Peer {
    async fn start(scratch: &ScratchDir, store: &Path, candidate: bool) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let key = [0x41; 32];
        let id = [0x42; 16];
        let discovery = json!({
            "schema": 1,
            "endpoints": [{"host":"127.0.0.1", "port":listener.local_addr().unwrap().port()}],
            "key": key, "daemon_id": id, "pid": std::process::id(), "daemon_ver": "1",
        });
        let connection_file = scratch.path().join("connection.json");
        prefrontal_base::private_state::write_private_file(
            &connection_file,
            discovery.to_string().as_bytes(),
        )
        .unwrap();
        let mut command = Command::from(fenced_command(
            stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-prefrontal"))),
            scratch.path(),
        ));
        command
            .arg("--subc")
            .arg(connection_file)
            .stdin(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if candidate {
            command.env("SUBC_SPAWN_ROLE", "swap_candidate");
        }
        let child = command.spawn().unwrap();
        let (mut wire, _) = timeout(BUDGET, listener.accept()).await.unwrap().unwrap();
        authenticate_server(&mut wire, &key, &id, "test", BUDGET)
            .await
            .unwrap();
        let hello = timeout(BUDGET, read_frame(&mut wire))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let registered: ModuleHelloBody = serde_json::from_slice(&hello.body).unwrap();
        assert_eq!(registered.manifest.ready, Some(false));
        let mut peer = Self {
            wire,
            child,
            version: hello.header.ver,
        };
        peer.send(
            FrameType::HelloAck,
            0,
            hello.header.corr,
            json!({
                "negotiated_ver": peer.version,
                "subc_ops": [READY], "subc_capabilities": [],
                "storage": prefrontal_core_store::production_descriptor(store.to_string_lossy()),
            }),
        )
        .await;
        peer
    }

    async fn send(&mut self, ty: FrameType, channel: u16, corr: u64, body: Value) {
        let frame = Frame::build_with_version(
            self.version,
            ty,
            Flags::new(false, Priority::Interactive, false),
            channel,
            if channel == 0 { 0 } else { 1 },
            corr,
            if body.is_null() {
                Vec::new()
            } else {
                serde_json::to_vec(&body).unwrap()
            },
        )
        .unwrap();
        write_frame(&mut self.wire, &frame).await.unwrap();
    }

    async fn response(&mut self, corr: u64) -> Frame {
        let frame = timeout(BUDGET, read_frame(&mut self.wire))
            .await
            .unwrap_or_else(|_| panic!("module did not reply to correlation {corr}"))
            .unwrap()
            .expect("module exited before replying");
        assert_eq!(
            frame.header.corr, corr,
            "unexpected frame: {:?}",
            frame.header
        );
        frame
    }

    async fn health(&mut self, corr: u64) -> Value {
        self.send(FrameType::Request, 0, corr, json!({"op":"health.check"}))
            .await;
        let frame = self.response(corr).await;
        assert_eq!(frame.header.ty, FrameType::Response);
        serde_json::from_slice(&frame.body).unwrap()
    }

    async fn wait_until_failing(&mut self, summary: &str) {
        self.wait_until_ready().await;
        timeout(BUDGET, async {
            for corr in 100.. {
                let report = self.health(corr).await;
                if report["status"] == "failing" {
                    assert_eq!(report["summary"], summary);
                    // `ck health`, `ck doctor` and the apps word this code, not the summary.
                    assert_eq!(report["causes"][0]["code"], "own_store_damaged", "{report}");
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("registered process did not report failing health");
    }

    async fn wait_until_ready(&mut self) {
        let frame = timeout(BUDGET, read_frame(&mut self.wire))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(body["op"], READY);
        assert_eq!(body["ready"], true);
        self.send(
            FrameType::Response,
            0,
            frame.header.corr,
            json!({"op": READY}),
        )
        .await;
    }

    async fn stop(mut self, deadline: Duration) -> Output {
        self.send(FrameType::Goodbye, 0, 0, Value::Null).await;
        let output = timeout(deadline, self.child.wait_with_output())
            .await
            .unwrap_or_else(|_| panic!("module did not stop within {deadline:?}"))
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }
}

fn store_path(scratch: &ScratchDir) -> PathBuf {
    let path = fenced_subc_env_dir(scratch.path(), "XDG_DATA_HOME")
        .join(prefrontal_core::DATA_DIRECTORY)
        .join("store.db");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    path
}

fn snapshot(store: &Path) -> BTreeMap<OsString, Vec<u8>> {
    fs::read_dir(store.parent().unwrap())
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name(),
                if entry.file_type().unwrap().is_file() {
                    fs::read(entry.path()).unwrap()
                } else {
                    Vec::new()
                },
            )
        })
        .collect()
}

fn assert_damage_log(output: &Output, path: &Path, code: i32) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    let errors: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains(" ERROR "))
        .collect();
    assert_eq!(errors.len(), 1, "{stderr}");
    assert!(errors[0].contains(&path.display().to_string()), "{stderr}");
    assert!(
        errors[0].contains(&format!("sqlite_code={code}")),
        "{stderr}"
    );
}

#[tokio::test]
async fn damaged_store_stays_registered_refuses_requests_and_stops_without_writing() {
    for (fixture, code) in [("header", 26), ("schema-page", 11), ("not-a-database", 26)] {
        let scratch = ScratchDir::new(fixture);
        let path = store_path(&scratch);
        if fixture == "not-a-database" {
            fs::write(&path, b"this is not a database").unwrap();
        } else {
            let db = Connection::open(&path).unwrap();
            db.execute_batch("CREATE TABLE fixture (id INTEGER PRIMARY KEY);")
                .unwrap();
            drop(db);
            let mut bytes = fs::read(&path).unwrap();
            let index = if fixture == "header" { 0 } else { 100 };
            bytes[index] = 0;
            fs::write(&path, bytes).unwrap();
        }
        let before = snapshot(&path);
        let mut peer = Peer::start(&scratch, &path, false).await;
        peer.wait_until_failing(STORE_SUMMARY).await;
        peer.send(
            FrameType::Request,
            0,
            7,
            json!({
                "op":"route.bind", "route_channel":7, "epoch":1,
                "target":{"kind":"management_surface", "module_id":prefrontal_core::MODULE_ID},
                "identity":{"harness":"broca", "session":"test-session"},
            }),
        )
        .await;
        assert_eq!(peer.response(7).await.header.ty, FrameType::Response);
        peer.send(
            FrameType::Request,
            7,
            8,
            json!({"method":"manager.status", "params":{}}),
        )
        .await;
        let reply = peer.response(8).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let refusal: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(refusal.code, "store_damaged");
        assert_eq!(refusal.message, STORE_SUMMARY);
        assert_eq!(refusal.detail.unwrap()["retryable"], false);
        for (corr, method, params) in [
            (9, "restore.here", json!({})),
            (10, "restore.here_since", json!({"since_ms": 1})),
        ] {
            let body = json!({"method":method, "params":params});
            peer.send(FrameType::Request, 7, corr, body).await;
            let reply = peer.response(corr).await;
            assert_eq!(reply.header.ty, FrameType::Response);
            let reply: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(
                reply["result"],
                json!({"here_now": [{"what": "unreadable"}]})
            );
        }
        assert_eq!(
            snapshot(&path),
            before,
            "{fixture} was changed while serving"
        );
        assert_damage_log(&peer.stop(DAMAGED_STOP).await, &path, code);
        assert_eq!(snapshot(&path), before, "{fixture} was changed on stop");
    }
}

#[tokio::test]
async fn empty_store_still_migrates_and_newer_store_still_refuses_startup() {
    let scratch = ScratchDir::new("empty-store-startup");
    let path = store_path(&scratch);
    fs::write(&path, []).unwrap();
    let mut peer = Peer::start(&scratch, &path, false).await;
    peer.wait_until_ready().await;
    peer.stop(BUDGET).await;
    assert!(path.metadata().unwrap().len() > 0);

    let db = Connection::open(&path).unwrap();
    assert!(
        db.execute(
            "UPDATE cortexkit_schema_version SET version = 1000000 WHERE namespace = ?1",
            [prefrontal_core_store::baseline::NAMESPACE]
        )
        .unwrap()
            > 0
    );
    drop(db);
    let peer = Peer::start(&scratch, &path, false).await;
    let output = timeout(BUDGET, peer.child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("store_ahead:"), "{stderr}");
}

#[tokio::test]
async fn damaged_archive_only_blocks_startup_after_publishing_references() {
    let scratch = ScratchDir::new("damaged-archive-startup");
    let path = store_path(&scratch);
    let archive = path.with_file_name("archive.db");
    fs::write(&archive, b"this is not a database").unwrap();
    let mut peer = Peer::start(&scratch, &path, false).await;
    peer.wait_until_ready().await;
    peer.stop(BUDGET).await;
    assert_eq!(fs::read(&archive).unwrap(), b"this is not a database");

    let db = Connection::open(&path).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE payload_archive_state SET references_published=1",
            []
        )
        .unwrap(),
        1
    );
    drop(db);
    let before = snapshot(&path);
    let mut peer = Peer::start(&scratch, &path, false).await;
    peer.wait_until_failing(ARCHIVE_SUMMARY).await;
    assert_damage_log(&peer.stop(DAMAGED_STOP).await, &archive, 26);
    assert_eq!(snapshot(&path), before);

    // Breaker mode has always let reads through even if the archive won't open.
    let ledger = prefrontal_base::boot_breaker::ledger_path_for_store(&path);
    prefrontal_base::boot_breaker::trip_after_start(
        &ledger,
        "fixture",
        prefrontal_base::clock::now_ms().try_into().unwrap(),
    );
    let mut peer = Peer::start(&scratch, &path, false).await;
    peer.wait_until_ready().await;
    peer.stop(BUDGET).await;
}

#[tokio::test]
async fn damaged_page_outside_the_startup_reads_does_not_prevent_readiness() {
    let scratch = ScratchDir::new("damaged-unused-page");
    let path = store_path(&scratch);
    let descriptor = prefrontal_core_store::production_descriptor(path.to_string_lossy());
    prefrontal_core_store::copy_migrated_template_for_tests(&descriptor).unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE extension_fixture (value TEXT); INSERT INTO extension_fixture VALUES ('untouched at startup');").unwrap();
    let page: u32 = db
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='extension_fixture'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let size: u32 = db
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap();
    drop(db);
    let mut bytes = fs::read(&path).unwrap();
    bytes[((page - 1) * size) as usize] = 0;
    fs::write(&path, bytes).unwrap();
    let db =
        Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let error = db
        .query_row("SELECT value FROM extension_fixture", [], |row| {
            row.get::<_, String>(0)
        })
        .unwrap_err();
    assert_eq!(
        error.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseCorrupt)
    );
    drop(db);

    let mut peer = Peer::start(&scratch, &path, false).await;
    peer.wait_until_ready().await;
    peer.stop(BUDGET).await;
}

#[tokio::test]
async fn damaged_swap_candidate_exits_without_displacing_the_incumbent() {
    let old = ScratchDir::new("incumbent-store");
    let mut incumbent = Peer::start(&old, &store_path(&old), false).await;
    incumbent.wait_until_ready().await;

    let new = ScratchDir::new("candidate-damaged-store");
    let path = store_path(&new);
    fs::write(&path, b"this is not a database").unwrap();
    let before = snapshot(&path);
    let mut candidate = Peer::start(&new, &path, true).await;
    let output = timeout(BUDGET, candidate.child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(!output.status.success());
    assert_damage_log(&output, &path, 26);
    assert!(
        read_frame(&mut candidate.wire).await.unwrap().is_none(),
        "candidate sent a frame after registering not ready"
    );
    assert_eq!(snapshot(&path), before);
    assert_ne!(incumbent.health(9).await["status"], "failing");
    incumbent.stop(BUDGET).await;
}
