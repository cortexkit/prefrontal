//! The worker sandbox-escape operations on the real management route, with the
//! shell provider bound under a worker's own scope. The replies recorded here
//! are the published samples in `test-vectors/worker-escape-v1/`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use prefrontal_base::worker_escape as escape;
use prefrontal_core::manager::{store::ManagerTaskStore, RecordTaskInput};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_client_rs::{RouteBindRequest, RouteHandle};
use subc_protocol::scope::{ScopeKind, ScopeStamp};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

use super::{bind_identity_tests::initialized_handler_at, served_operations};

const HEAD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const VECTORS_ENV: &str = "UPDATE_WORKER_ESCAPE_VECTORS";

async fn bind(
    harness: &mut ModuleHarness,
    handle: u16,
    module: &str,
    scope_ref: &str,
    kind: ScopeKind,
) -> RouteHandle {
    harness
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(handle, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("module", "worker-escape-provider"),
            )
            .with_principal(Principal::Reserved {
                module_id: module.into(),
            })
            .with_scope(ScopeStamp::new(
                Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                scope_ref.to_owned(),
                1,
                kind,
            )),
        )
        .await
}

async fn call(harness: &mut ModuleHarness, route: RouteHandle, body: &Value) -> (FrameType, Value) {
    let corr = harness
        .send_request(route, serde_json::to_vec(body).unwrap())
        .await;
    let reply = harness.read_reply(route, corr).await;
    (
        reply.header.ty,
        serde_json::from_slice(&reply.body).unwrap(),
    )
}

/// Request ids are random; samples name them by order of first appearance.
struct Ids(Vec<String>);

impl Ids {
    fn stable(&mut self, value: &Value) -> Value {
        let text = value.to_string();
        let mut out = text.clone();
        for found in text.match_indices("esc_").map(|(at, _)| &text[at..at + 20]) {
            if !self.0.iter().any(|id| id == found) {
                self.0.push(found.to_owned());
            }
        }
        for (n, id) in self.0.iter().enumerate() {
            out = out.replace(id, &format!("esc_{:016x}", n + 1));
        }
        serde_json::from_str(&out).unwrap()
    }
}

#[tokio::test]
async fn worker_escape_ops_serve_the_worker_scope_and_match_the_samples() {
    let (handler, root) = initialized_handler_at();
    let store = std::sync::Arc::clone(&handler.state().unwrap().store);
    store
        .work_status_test_insert_head_scope(HEAD, 1, "head-a", "opencode:head-session")
        .unwrap();
    store
        .register_inbox_test_head("head-a", "opencode", "head-session")
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_escape".into(),
                description: Some("Publish the release".into()),
                parent_session_id: Some("head-session".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            0,
        )
        .unwrap();
    let conn = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
    conn.execute(
        "UPDATE session_scope SET scope_epoch=1,harness='broca',bound_session='broca:worker-session',parent_ref=?1
         WHERE task_id='bg_escape'",
        [HEAD],
    )
    .unwrap();
    let worker: String = conn
        .query_row(
            "SELECT scope_ref FROM session_scope WHERE task_id='bg_escape'",
            [],
            |row| row.get(0),
        )
        .unwrap();

    let operations = served_operations();
    for op in [escape::REQUEST_OP, escape::WAIT_OP, escape::CANCEL_OP] {
        assert_eq!(
            operations.iter().filter(|served| served.name == op).count(),
            1,
            "{op}"
        );
    }

    let mut harness = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    let route = bind(&mut harness, 1, "aft", &worker, ScopeKind::Worker).await;
    let head_route = bind(&mut harness, 2, "aft", HEAD, ScopeKind::Head).await;
    let runner_route = bind(&mut harness, 3, "broca", &worker, ScopeKind::Worker).await;

    let request = |key: &str, shell: &str| {
        json!({"method": escape::REQUEST_OP, "params": {
            "request_key": key,
            "command": "cargo publish -p prefrontal-core",
            "folder": "/work/prefrontal",
            "reason": "Publishing needs the registry token outside the sandbox.",
            "shell": shell,
            "tool_call_id": format!("call-{key}"),
        }})
    };
    let wait =
        |id: &str| json!({"method": escape::WAIT_OP, "params": {"request_id": id, "budget_ms": 0}});
    let answer = |id: &str, prompt: &str| {
        let reply =
            escape::head::answer(&store, Some("head-a"), id, prompt, super::now_ms() as i64)
                .unwrap();
        assert!(!reply.starts_with("Error:"), "{reply}");
    };

    for (route, method) in [
        (head_route, escape::REQUEST_OP),
        (runner_route, escape::REQUEST_OP),
    ] {
        let (frame, error) = call(&mut harness, route, &request("refused", "bash")).await;
        assert_eq!(frame, FrameType::Error, "{method}: {error}");
        assert_eq!(error["code"], escape::NOT_PERMITTED);
    }

    let mut samples: Vec<(String, Value, (FrameType, Value))> = Vec::new();
    let pending = request("pending", "bash");
    let reply = call(&mut harness, route, &pending).await;
    assert_eq!(reply.1["state"], "pending", "{}", reply.1);
    let pending_id = reply.1["request_id"].as_str().unwrap().to_owned();
    samples.push(("request-pending".into(), pending.clone(), reply));
    assert_eq!(
        call(&mut harness, route, &pending).await.1["request_id"],
        json!(pending_id)
    );
    let body = wait(&pending_id);
    let waited = call(&mut harness, route, &body).await;
    samples.push(("wait-pending".into(), body, waited));
    let cancel = |id: &Value| json!({"method": escape::CANCEL_OP, "params": {"request_id": id}});
    let cancel_key =
        |key: &str| json!({"method": escape::CANCEL_OP, "params": {"request_key": key}});
    for (name, key, prompt) in [
        ("ran", "ran", "run: Published prefrontal-core 0.4.0."),
        (
            "declined",
            "declined",
            "decline: Publish from the release checklist instead.",
        ),
        ("forward", "forward", "forward"),
    ] {
        let reply = call(&mut harness, route, &request(key, "bash")).await.1;
        let id = reply["request_id"].as_str().unwrap().to_owned();
        answer(&id, prompt);
        let body = wait(&id);
        let waited = call(&mut harness, route, &body).await;
        samples.push((format!("wait-{name}"), body, waited));
        // Cancelling after the answer keeps it and replies it.
        let body = cancel(&json!(id));
        let cancelled = call(&mut harness, route, &body).await;
        samples.push((format!("cancel-after-{name}"), body, cancelled));
    }

    let reply = call(&mut harness, route, &request("cancel", "powershell"))
        .await
        .1;
    let body = cancel(&reply["request_id"]);
    let first = call(&mut harness, route, &body).await;
    samples.push(("cancel-pending".into(), body.clone(), first));
    let again = call(&mut harness, route, &body).await;
    samples.push(("cancel-again".into(), body, again));
    let body = cancel(&json!("esc_00000000000000ff"));
    let unknown = call(&mut harness, route, &body).await;
    samples.push(("cancel-unknown".into(), body, unknown));

    let body = json!({"method": escape::CANCEL_OP, "params": {
        "request_id": pending_id, "request_key": "pending",
    }});
    let both_fields = call(&mut harness, route, &body).await;
    samples.push(("cancel-key-both-fields".into(), body, both_fields));
    for (name, key) in [
        ("cancel-key-pending", "pending"),
        ("cancel-key-unseen", "withdrawn"),
        ("cancel-key-after-declined", "declined"),
    ] {
        let body = cancel_key(key);
        let reply = call(&mut harness, route, &body).await;
        samples.push((name.into(), body, reply));
    }
    let body = request("withdrawn", "bash");
    let withdrawn = call(&mut harness, route, &body).await;
    samples.push(("request-withdrawn".into(), body, withdrawn));

    let body = request("invalid-shell", "zsh");
    let invalid = call(&mut harness, route, &body).await;
    samples.push(("invalid-shell".into(), body, invalid));

    // The head's chat ends while a request is pending: the request resolves to
    // forward, and a new request forwards at once.
    let reply = call(&mut harness, route, &request("head-gone", "bash"))
        .await
        .1;
    let head_gone = reply["request_id"].as_str().unwrap().to_owned();
    conn.execute(
        "UPDATE session_scope SET removed_at=7 WHERE scope_ref=?1",
        [HEAD],
    )
    .unwrap();
    let body = wait(&head_gone);
    let gone = call(&mut harness, route, &body).await;
    samples.push(("wait-head-gone".into(), body, gone));
    let body = request("after-head-gone", "bash");
    let forwarded = call(&mut harness, route, &body).await;
    samples.push(("request-forward".into(), body, forwarded));

    let mut ids = Ids(Vec::new());
    let mut vectors = BTreeMap::new();
    for (name, body, (frame, reply)) in samples {
        let expected_frame = if matches!(
            name.as_str(),
            "invalid-shell" | "cancel-key-both-fields" | "request-withdrawn"
        ) {
            FrameType::Error
        } else {
            FrameType::Response
        };
        assert_eq!(frame, expected_frame, "{name}: {reply}");
        let request = ids.stable(&body);
        let reply = ids.stable(&reply);
        vectors.insert(
            format!("{name}.json"),
            json!({
                "request": request,
                "route": {"principal": "reserved:aft", "scope_kind": "worker", "surface": "management"},
                "frame": if frame == FrameType::Error { "error" } else { "response" },
                "reply": reply,
            }),
        );
    }
    let expected: BTreeMap<&str, Value> = [
        (
            "request-pending",
            json!({"request_id": "esc_0000000000000001", "state": "pending"}),
        ),
        ("wait-pending", json!({"state": "pending"})),
        (
            "wait-ran",
            json!({"decision": "ran", "output": "Published prefrontal-core 0.4.0."}),
        ),
        (
            "cancel-after-ran",
            json!({"cancelled": false, "decision": "ran", "output": "Published prefrontal-core 0.4.0."}),
        ),
        (
            "wait-declined",
            json!({"decision": "declined", "note": "Publish from the release checklist instead."}),
        ),
        (
            "cancel-after-declined",
            json!({"cancelled": false, "decision": "declined", "note": "Publish from the release checklist instead."}),
        ),
        ("wait-forward", json!({"decision": "forward"})),
        (
            "cancel-after-forward",
            json!({"cancelled": false, "decision": "forward"}),
        ),
        ("cancel-pending", json!({"cancelled": true})),
        ("cancel-again", json!({"cancelled": true})),
        ("cancel-unknown", json!({"cancelled": true})),
        ("cancel-key-pending", json!({"cancelled": true})),
        ("cancel-key-unseen", json!({"cancelled": true})),
        (
            "cancel-key-after-declined",
            json!({"cancelled": false, "decision": "declined", "note": "Publish from the release checklist instead."}),
        ),
        ("wait-head-gone", json!({"decision": "forward"})),
        ("request-forward", json!({"decision": "forward"})),
    ]
    .into_iter()
    .collect();
    for (name, reply) in expected {
        assert_eq!(vectors[&format!("{name}.json")]["reply"], reply, "{name}");
    }
    assert_eq!(vectors.len(), 19);
    for (name, code) in [
        ("invalid-shell.json", escape::INVALID_PARAMS),
        ("cancel-key-both-fields.json", escape::INVALID_PARAMS),
        ("request-withdrawn.json", escape::REQUEST_WITHDRAWN),
    ] {
        let invalid = &vectors[name]["reply"];
        assert_eq!(invalid["code"], code, "{invalid}");
    }
    check_vectors(vectors);
}

fn check_vectors(vectors: BTreeMap<String, Value>) {
    let update = std::env::var_os(VECTORS_ENV);
    let root = match update.as_deref() {
        Some(path) if path != "1" => {
            let root = PathBuf::from(path);
            std::fs::create_dir_all(&root).unwrap();
            root
        }
        _ => Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/worker-escape-v1"),
    };
    if update.is_some() {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in vectors {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
        if update.is_some() {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(std::fs::read(root.join(&name)).unwrap(), bytes, "{name}");
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update.is_some() {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
