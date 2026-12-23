//! Thalamus's recording of a reverse harness move (a Claude Code head moved
//! back to a fresh OpenCode 2 session), pinned byte for byte at
//! `test-vectors/harness-move-reverse-1203/`. Only the `wire/` files were
//! copied; `SHA256SUMS` is Thalamus's manifest for the whole recording.
//!
//! Prefrontal sends only `harness_move.abort` during a harness switch. Nothing
//! in prefrontal sends `harness_move.translate` or reads its reply: the operator
//! passes the new session id to `commit`. So the translate request and reply
//! are pinned by checksum only. The abort samples go through the real abort
//! path: `switch_harness` with a real `ManagerRuntime`, whose subc connection
//! reaches a loopback daemon that answers with the recorded bytes. The plan
//! mismatch refusals are runner refusals of the destination host start; they
//! go through the host start error classification and the switch's commit.

use super::*;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::TcpStream;

/// The Claude Code session the recorded move started from, as named in the
/// recording's move list; the recorded abort names it by its session ref.
const RECORDED_SOURCE_SESSION: &str = "3568747a-6af9-4b78-bd3e-c6db7c89a5ac";

fn sample(name: &str) -> Vec<u8> {
    std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/harness-move-reverse-1203")
            .join(name),
    )
    .unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn sample_json(name: &str) -> Value {
    serde_json::from_slice(&sample(name)).unwrap()
}

#[test]
fn reverse_move_wire_samples_match_thalamus_checksums() {
    let manifest = sample("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "308ef714454764d4c18dfaac094e6957082e4c40541db15b6c189607a407db31"
    );
    let mut listed = Vec::new();
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        // The manifest also covers the recording's README, move list and app
        // reads, which belong to other readers and were not copied here.
        let Some(name) = name.strip_prefix("./").filter(|n| n.starts_with("wire/")) else {
            continue;
        };
        assert_eq!(
            format!("{:x}", Sha256::digest(sample(name))),
            expected,
            "{name}"
        );
        listed.push(name.to_owned());
    }
    let mut present: Vec<String> = std::fs::read_dir(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/harness-move-reverse-1203/wire"),
    )
    .unwrap()
    .map(|entry| format!("wire/{}", entry.unwrap().file_name().to_string_lossy()))
    .collect();
    present.sort();
    assert_eq!(listed, present);
    assert_eq!(listed.len(), 8);
}

/// A loopback subc daemon standing in for Thalamus's management surface: it
/// opens every route it is asked for and answers each routed request with
/// the frame type and bytes the test scripted.
struct Thalamus {
    connection_file: PathBuf,
    state: Arc<Mutex<ThalamusState>>,
    dir: prefrontal_test_support::ScratchDir,
}

#[derive(Default)]
struct ThalamusState {
    reply: Option<(FrameType, Vec<u8>)>,
    opens: Vec<Value>,
    requests: Vec<Value>,
}

impl Thalamus {
    async fn start(label: &str) -> Self {
        let dir = prefrontal_test_support::ScratchDir::new(label);
        let connection_file = dir.join("subc-connection.json");
        let key = [0x5au8; 32];
        let daemon_id = [0x2cu8; 16];
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        std::fs::write(
            &connection_file,
            serde_json::to_vec(&json!({
                "schema": 1,
                "endpoints": [{ "host": "127.0.0.1", "port": port }],
                "key": key.to_vec(),
                "daemon_id": daemon_id.to_vec(),
                "pid": std::process::id(),
                "daemon_ver": "0.46.0",
            }))
            .unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&connection_file, std::fs::Permissions::from_mode(0o600))
                .unwrap();
        }
        let state = Arc::new(Mutex::new(ThalamusState::default()));
        let accept = Arc::clone(&state);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, key, daemon_id, Arc::clone(&accept)));
            }
        });
        Self {
            connection_file,
            state,
            dir,
        }
    }

    fn answer(&self, ty: FrameType, bytes: Vec<u8>) {
        self.state.lock().unwrap().reply = Some((ty, bytes));
    }

    /// A manager runtime whose subc connection file names this daemon. Its own
    /// store is never read by the abort path.
    fn runtime(&self) -> ManagerRuntime {
        let path = self.dir.join("runtime.db");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "harness-move-reverse-runtime",
            path.to_string_lossy().to_string(),
        );
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        ManagerRuntime::new_for_tests(
            store,
            self.connection_file.clone(),
            path,
            self.dir.path().to_path_buf(),
        )
    }
}

async fn serve(
    mut stream: TcpStream,
    key: [u8; 32],
    daemon_id: [u8; 16],
    state: Arc<Mutex<ThalamusState>>,
) {
    if authenticate_server(
        &mut stream,
        &key,
        &daemon_id,
        "test",
        Duration::from_secs(5),
    )
    .await
    .is_err()
    {
        return;
    }
    let mut next_channel: u16 = 1;
    while let Ok(Some(frame)) = read_frame(&mut stream).await {
        if let Some(refusal) = crate::flow_relay::test_support::advisory_probe_refusal(&frame) {
            if write_frame(&mut stream, &refusal).await.is_err() {
                return;
            }
            continue;
        }
        let header = frame.header;
        let body: Value = serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
        let (ty, channel, epoch, bytes) = match header.ty {
            FrameType::Ping if header.channel == 0 => (FrameType::Pong, 0, 0, Vec::new()),
            FrameType::Request if header.channel == 0 && body["op"] == "route.open" => {
                state.lock().unwrap().opens.push(body);
                let channel = next_channel;
                next_channel += 1;
                let reply = json!({"op":"route.open","route_channel":channel,"route_epoch":1});
                (
                    FrameType::Response,
                    0,
                    0,
                    serde_json::to_vec(&reply).unwrap(),
                )
            }
            FrameType::Request if header.channel != 0 => {
                let mut state = state.lock().unwrap();
                state.requests.push(body);
                let (ty, bytes) = state.reply.clone().expect("a scripted reply");
                (ty, header.channel, header.epoch, bytes)
            }
            _ => continue,
        };
        let reply = Frame::build_with_version(
            header.ver,
            ty,
            Flags::new(false, Priority::Interactive, false),
            channel,
            epoch,
            header.corr,
            bytes,
        )
        .unwrap();
        if write_frame(&mut stream, &reply).await.is_err() {
            return;
        }
    }
}

fn phase(rig: &Rig, id: &str) -> SwitchPhase {
    rig.store.runner_head_switch(id).unwrap().unwrap().phase
}

#[tokio::test]
async fn reverse_move_abort_samples_through_the_real_abort_reader() {
    let request = sample_json("wire/abort-request.json");
    assert_eq!(request["method"], ABORT_OP);
    // The recorded ref is the one prefrontal derives for the recorded source.
    assert_eq!(
        request["params"]["session_ref"],
        crate::session_ref::hosted(RUNNER, "claude-code", RECORDED_SOURCE_SESSION)
    );
    for (file, ty) in [
        ("wire/abort-removed.json", FrameType::Response),
        ("wire/abort-noop.json", FrameType::Response),
        ("wire/refused-committed.json", FrameType::Error),
    ] {
        let rig = Rig::new("claude-code");
        let id = Fake::new(&rig).prepare("opencode2").await;
        let thalamus = Thalamus::start("harness-move-reverse-abort").await;
        thalamus.answer(ty, sample(file));
        let runtime = thalamus.runtime();
        let answer = tokio::time::timeout(
            Duration::from_secs(30),
            switch_harness(
                &rig.store,
                &runtime,
                json!({"action":"abort","switch_id":id}),
                true,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{file}: the abort didn't finish"));

        // Prefrontal's abort request has the recorded shape, naming its own source session.
        let mut expected = request.clone();
        expected["params"]["session_ref"] =
            crate::session_ref::hosted(RUNNER, "claude-code", OLD).into();
        let state = thalamus.state.lock().unwrap();
        assert_eq!(state.requests, vec![expected], "{file}");
        assert_eq!(state.opens.len(), 1, "{file}");
        assert!(state.opens[0].to_string().contains(RUNNER), "{file}");
        drop(state);
        assert_eq!(
            rig.store
                .runner_head_binding(AGENT)
                .unwrap()
                .unwrap()
                .native_session,
            OLD,
            "{file}"
        );

        if ty == FrameType::Response {
            // Whether or not Thalamus had a pending import to remove, the
            // abort is accepted and the switch ends aborted.
            assert_eq!(answer.unwrap(), json!({}), "{file}");
            assert_eq!(phase(&rig, &id), SwitchPhase::Aborted, "{file}");
        } else {
            // The host already consumed the import, so the switch can only go
            // forward: the operator is told to commit, not to abort again.
            let error = answer.unwrap_err();
            assert_eq!(error.code, "runner_head_switch_committed", "{file}");
            assert!(error.message.contains("Commit to finish it"), "{file}");
            assert_eq!(phase(&rig, &id), SwitchPhase::Open, "{file}");
            assert!(rig.held(), "{file}");
        }
    }
}

#[tokio::test]
async fn reverse_move_plan_mismatch_refusals_fail_the_host_start_and_restore_scope() {
    for (file, field) in [
        ("wire/refused-model-mismatch.json", "model"),
        (
            "wire/refused-preset-mismatch.json",
            "plan.compaction_item.preset",
        ),
    ] {
        let recorded = sample_json(file);
        let failure = crate::runner_head_runtime::classify_start_call_error(
            crate::runner_head::OP_HOST_START,
            subc_client_rs::CallError::Module(serde_json::from_value(recorded.clone()).unwrap()),
        );
        // The reader keeps Thalamus's refusal whole and counts it as a refused
        // host start, so nothing started on the destination.
        assert!(failure.host_start_refused, "{file}");
        assert_eq!(failure.error.code, "harness_move_plan_mismatch", "{file}");
        assert_eq!(failure.error.message, recorded["message"], "{file}");
        assert_eq!(
            failure.error.detail,
            Some(json!({ "field": field })),
            "{file}"
        );

        let rig = Rig::new("claude-code");
        let runner = Fake {
            start_failure: Mutex::new(Some(failure)),
            ..Fake::new(&rig)
        };
        let id = runner.prepare("opencode2").await;
        // The switch answers with its own host start refusal; Thalamus's code
        // and the differing field are not passed on to the operator.
        let error = runner.commit(&id).await.unwrap_err();
        assert_eq!(error.code, "runner_head_switch_host_start_failed", "{file}");
        assert_eq!(error.detail, None, "{file}");
        let scope = rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
        assert_eq!(
            scope.bound_session,
            Some(format!("claude-code:{OLD}")),
            "{file}"
        );
        assert_eq!(phase(&rig, &id), SwitchPhase::Open, "{file}");
        runner.abort(&id).await.unwrap();
        runner.assert_calls(&[
            ("compose", NEW),
            ("host_start", NEW),
            ("abort_translation", OLD),
        ]);
    }
}
