use super::operator_disk_ops::dispatch_operator_file;
use super::*;
use base64::Engine;
use prefrontal_core_module::operator_file::{
    OP_DIR_LIST as DIR_LIST, OP_READ as READ, OP_STATUS as STATUS,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    time::{Duration, UNIX_EPOCH},
};

#[path = "operator_dir_list_vectors_tests.rs"]
mod dir_list;
#[path = "operator_file_range_tests.rs"]
mod operator_file_range_tests;

fn phone_route() -> RouteContext {
    RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from("/not-the-file-project"),
        classified_project_id: None,
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: "fed-phone:operator-file-fixture".into(),
        session: "ckios-operator-file-fixture".into(),
        surface: RouteSurface::Management,
        fed_operator: true,
        principal: Some("reserved:callosum".into()),
        carrier: None,
        scope: None,
    }
}

fn served(route: Option<&RouteContext>, method: &str, params: Value) -> Value {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    match runtime.block_on(dispatch_operator_file(method, params, route)) {
        Ok(value) => match result_outcome(value) {
            HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
            _ => panic!("operator result was not serializable"),
        },
        Err(error) => match error_outcome(error.code, error.message) {
            HandlerOutcome::Error { code, message } => {
                json!({"error": {"code": code, "message": message}})
            }
            _ => panic!("operator refusal was not an error"),
        },
    }
}

#[test]
fn operator_file_phone_admission_and_manifest() {
    use subc_protocol::manifest::ManagementOperationKind;
    let route = phone_route();
    let scratch = prefrontal_test_support::ScratchDir::new("operator-file-admission");
    let path = scratch.path().join("outside-project.txt");
    fs::write(&path, b"abc").unwrap();
    for method in [READ, STATUS, DIR_LIST] {
        let operations = served_operations();
        let rows = operations
            .iter()
            .filter(|op| op.name == method)
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, ManagementOperationKind::Query);
        assert!(prefrontal_core_module::operator_file::handles(method));
        let params = match method {
            READ => json!({"path": path}),
            DIR_LIST => json!({"path": scratch.path()}),
            _ => json!({"paths": [path]}),
        };
        assert!(served(Some(&route), method, params.clone())
            .get("result")
            .is_some());
        let mut paired_desktop = phone_route();
        paired_desktop.harness = "fed-app:operator-file-fixture".into();
        let mut local_desktop = phone_route();
        local_desktop.harness = "desktop-fixture".into();
        local_desktop.fed_operator = false;
        local_desktop.daemon_stamped_desktop = true;
        for desktop in [&paired_desktop, &local_desktop] {
            assert!(served(Some(desktop), method, params.clone())
                .get("result")
                .is_some());
        }
        for harness in [
            "fed-sim",
            "fed-sim:test",
            "fed-phone:",
            "head",
            "opencode",
            "worker",
            "module:callosum",
        ] {
            let mut refused = phone_route();
            refused.harness = harness.into();
            assert_eq!(
                served(Some(&refused), method, params.clone())["error"]["code"],
                "caller_not_phone",
                "{harness}"
            );
        }
        let mut refused = phone_route();
        refused.fed_operator = false;
        assert_eq!(
            served(Some(&refused), method, params.clone())["error"]["code"],
            "caller_not_phone"
        );
        assert_eq!(
            served(None, method, params)["error"]["code"],
            "caller_not_phone"
        );
    }
    assert!(!prefrontal_core_module::operator_file::handles(
        "operator.file_write"
    ));
}

#[test]
fn operator_file_vectors_match_phone_route_dispatch() {
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/operator-file-read-v1");
    let update = std::env::var_os("UPDATE_OPERATOR_FILE_READ_VECTORS").is_some();
    if update {
        fs::create_dir_all(&root).unwrap();
    }
    let scratch = prefrontal_test_support::ScratchDir::new("operator-file-vectors");
    let file = scratch.path().join("small.txt");
    fs::write(&file, b"abc").unwrap();
    prefrontal_test_support::set_fixture_modified(
        &file,
        UNIX_EPOCH + Duration::from_millis(1_700_000_000_000),
    )
    .unwrap();
    let paged = (0..32 * 1024 + 13)
        .map(|n| (n % 251) as u8)
        .collect::<Vec<_>>();
    fs::write(scratch.path().join("paged.bin"), &paged).unwrap();
    fs::write(scratch.path().join("private.pem"), b"synthetic secret").unwrap();
    fs::File::create(scratch.path().join("large.bin"))
        .unwrap()
        .set_len(64 * 1024 * 1024 + 1)
        .unwrap();
    let route = phone_route();
    let mut vectors = BTreeMap::new();
    let request_root = prefrontal_process::strip_windows_verbatim_prefix(scratch.path());
    let encoded_root = serde_json::to_string(request_root.as_ref()).unwrap();
    let escaped_root = &encoded_root[1..encoded_root.len() - 1];
    let mut capture = |name: &str, method: &str, template: Value, caller: Option<&RouteContext>| {
        // Only request paths are portable templates. Replies below are the exact
        // bytes serialized by the serving helpers, without path/hash rewriting.
        let params: Value = serde_json::from_str(
            &serde_json::to_string(&template)
                .unwrap()
                .replace("$FIXTURE_ROOT", escaped_root),
        )
        .unwrap();
        let envelope = served(caller, method, params);
        let reply = serde_json::to_string(&envelope).unwrap();
        let route = caller.map(|r| {
            json!({
                "harness": r.harness, "operator": r.fed_operator,
                "principal": r.principal, "session": r.session,
            })
        });
        let vector = json!({"request": {"method": method, "params": template, "route": route}, "reply": reply});
        vectors.insert(
            name.to_owned(),
            format!("{}\n", serde_json::to_string_pretty(&vector).unwrap()).into_bytes(),
        );
        envelope
    };
    let status = capture(
        "status-mixed",
        STATUS,
        json!({"paths": ["$FIXTURE_ROOT/small.txt", "$FIXTURE_ROOT/missing", "$FIXTURE_ROOT", "relative.txt"]}),
        Some(&route),
    );
    assert_eq!(
        status["result"]["entries"],
        json!([
            {"status": "exists", "size": 3, "mtimeMs": 1_700_000_000_000u64},
            {"status": "missing"}, {"status": "not_a_regular_file"},
            {"error": {"code": "path_not_absolute", "message": "path must be absolute"}},
        ])
    );
    let small = capture(
        "read-small",
        READ,
        json!({
            "path": "$FIXTURE_ROOT/small.txt", "harness": "ck-app",
            "session": "ckios-vector", "sessionId": "ckios-vector", "callerDirectory": "/phone/ambient",
        }),
        Some(&route),
    );
    assert_eq!(small["result"]["bytesB64"], "YWJj");
    assert_eq!(
        small["result"]["sha256"],
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    let first = capture(
        "read-paged-1",
        READ,
        json!({"path": "$FIXTURE_ROOT/paged.bin", "maxBytes": 1024 * 1024}),
        Some(&route),
    );
    let next = first["result"]["nextOffset"].as_u64().unwrap();
    assert_eq!(next, 32 * 1024);
    assert_eq!(first["result"]["eof"], false);
    let second = capture(
        "read-paged-2",
        READ,
        json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": next}),
        Some(&route),
    );
    assert_eq!(second["result"]["eof"], true);
    assert_eq!(second["result"]["nextOffset"], paged.len());
    let decode = |v: &Value| {
        base64::engine::general_purpose::STANDARD
            .decode(v["result"]["bytesB64"].as_str().unwrap())
            .unwrap()
    };
    let mut joined = decode(&first);
    joined.extend(decode(&second));
    assert_eq!(joined, paged);
    assert_eq!(
        first["result"]["sha256"],
        format!("{:x}", Sha256::digest(&paged))
    );
    assert_eq!(second["result"]["sha256"], first["result"]["sha256"]);
    let unchanged = capture(
        "read-unchanged",
        READ,
        json!({"path": "$FIXTURE_ROOT/small.txt", "ifUnchangedSha256": small["result"]["sha256"]}),
        Some(&route),
    );
    assert_eq!(
        unchanged["result"],
        json!({"unchanged": true, "size": 3, "sha256": small["result"]["sha256"]})
    );
    let changed = capture(
        "read-changed",
        READ,
        json!({"path": "$FIXTURE_ROOT/small.txt", "ifUnchangedSha256": "0000000000000000000000000000000000000000000000000000000000000000"}),
        Some(&route),
    );
    assert_eq!(changed, small);
    for (name, params, code) in [
        (
            "file-missing",
            json!({"path": "$FIXTURE_ROOT/missing"}),
            "file_missing",
        ),
        (
            "not-a-regular-file",
            json!({"path": "$FIXTURE_ROOT"}),
            "not_a_regular_file",
        ),
        (
            "path-not-absolute",
            json!({"path": "relative.txt"}),
            "path_not_absolute",
        ),
        (
            "range-invalid",
            json!({"path": "$FIXTURE_ROOT/small.txt", "offset": 4}),
            "range_invalid",
        ),
        (
            "file-too-large",
            json!({"path": "$FIXTURE_ROOT/large.bin"}),
            "file_too_large",
        ),
        (
            "path-denied",
            json!({"path": "$FIXTURE_ROOT/private.pem"}),
            "path_denied",
        ),
        (
            "unknown-field",
            json!({"path": "$FIXTURE_ROOT/small.txt", "surprise": true}),
            "invalid_params",
        ),
    ] {
        let reply = capture(&format!("refusal-{name}"), READ, params, Some(&route));
        assert_eq!(reply["error"]["code"], code);
    }
    let mut head = phone_route();
    head.harness = "opencode".into();
    head.fed_operator = false;
    let refused = capture(
        "refusal-caller-not-phone",
        READ,
        json!({"path": "$FIXTURE_ROOT/small.txt"}),
        Some(&head),
    );
    assert_eq!(refused["error"]["code"], "caller_not_phone");
    let mut sim = phone_route();
    sim.harness = "fed-sim:operator-file-fixture".into();
    let refused = capture(
        "sim-refused",
        READ,
        json!({"path": "$FIXTURE_ROOT/small.txt"}),
        Some(&sim),
    );
    assert_eq!(refused["error"]["code"], "caller_not_phone");
    for (name, bytes) in vectors {
        let path = root.join(format!("{name}.json"));
        if update {
            fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(
            fs::read(&path).unwrap(),
            bytes,
            "operator file vector {name} drifted"
        );
    }
    // SHA256SUMS is shared with the operator.file_read_range samples. In update
    // mode the range-vector recorder writes it once every new file exists; the
    // existing JSON files above are unchanged either way.
    if !update {
        assert_eq!(
            fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
            operator_file_set_sums(&root),
            "operator file SHA256SUMS drifted"
        );
    }
}

/// `SHA256SUMS` over every JSON and binary sample in `operator-file-read-v1`,
/// sorted by file name.
pub(crate) fn operator_file_set_sums(root: &Path) -> String {
    let mut names: Vec<String> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".json") || name.ends_with(".bin"))
        .collect();
    names.sort();
    let mut sums = String::new();
    for name in names {
        let bytes = fs::read(root.join(&name)).unwrap();
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    sums
}

#[test]
fn operator_file_dispatch_queues_both_queries_on_blocking_pool() {
    use std::future::Future;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let scratch = prefrontal_test_support::ScratchDir::new("operator-file-blocking");
    let path = scratch.path().join("small.txt");
    fs::write(&path, b"abc").unwrap();
    let route = phone_route();
    runtime.block_on(async {
        for method in [READ, STATUS] {
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let occupied = tokio::task::spawn_blocking(move || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            entered_rx.await.unwrap();
            let params = if method == READ {
                json!({"path": path})
            } else {
                json!({"paths": [path]})
            };
            let mut result = Box::pin(dispatch_operator_file(method, params, Some(&route)));
            // With the only blocking worker occupied, dispatch must queue rather
            // than perform file I/O synchronously on this current-thread runtime.
            let pending = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(result.as_mut().poll(cx).is_pending())
            })
            .await;
            release_tx.send(()).unwrap();
            assert!(pending, "{method} bypassed the blocking pool");
            assert!(result.await.is_ok());
            occupied.await.unwrap();
        }
    });
}
