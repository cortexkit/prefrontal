use crate::{
    operator_app_authority, operator_disk_ops, runner_head_maintenance, RouteBindRequest,
    RouteContext, RouteHandle, RouteSurface, RouteTarget,
};
use prefrontal_core_module::operator_file::{self as base_file, OP_READ, OP_READ_RANGE};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::{BindIdentity, Frame, FrameType, Principal};

fn sha_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn principal_label(principal: Option<&Principal>) -> Option<String> {
    match principal {
        Some(Principal::Reserved { module_id }) => Some(format!("reserved:{module_id}")),
        Some(Principal::Direct) => Some("direct".into()),
        _ => None,
    }
}

fn route_context(harness: &str, operator: bool, carrier: Option<Principal>) -> RouteContext {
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
        harness: harness.into(),
        session: "ckios-range-test".into(),
        surface: RouteSurface::Management,
        fed_operator: operator,
        principal: principal_label(carrier.as_ref()),
        carrier,
        scope: None,
    }
}

async fn run_legacy(
    route: Option<&RouteContext>,
    params: Value,
) -> Result<Value, prefrontal_base::op_error::ManagerOpError> {
    operator_disk_ops::dispatch_operator_file(OP_READ, params, route).await
}

async fn run_range(
    route: Option<&RouteContext>,
    params: Value,
) -> Result<Vec<u8>, prefrontal_base::operator_file::FileRangeError> {
    operator_disk_ops::dispatch_operator_file_range(params, route).await
}

#[tokio::test]
async fn operator_file_read_range_is_served_titled_and_admits_the_same_callers() {
    use subc_protocol::manifest::ManagementOperationKind;

    assert!(base_file::handles(OP_READ_RANGE));
    assert!(operator_disk_ops::handles(OP_READ_RANGE));
    let operations = crate::served_operations();
    let rows: Vec<_> = operations
        .iter()
        .filter(|op| op.name == OP_READ_RANGE)
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].kind, ManagementOperationKind::Query);

    let hello: Value =
        serde_json::from_str(&crate::printed_manifest_json(crate::DEFAULT_MODULE_ID).unwrap())
            .unwrap();
    assert_eq!(
        hello["manifest"]["operation_titles"][OP_READ_RANGE],
        "Read part of a file on this computer"
    );
    assert_eq!(
        hello["manifest"]["operation_groups"]["files"]["operations"],
        json!([
            "artifact.get",
            "artifact.list_for_user",
            "artifact.list_for_user_watch",
            "artifact.read",
            "artifact.read_range",
            "artifact.stat",
            "page.bundle",
            "operator.file_read",
            "operator.file_read_range",
            "operator.file_status",
            "operator.dir_list",
        ])
    );
    let declared: Vec<_> = hello["manifest"]["provider_declarations"]["callosum"]
        ["phone_operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|op| op["name"] == OP_READ_RANGE)
        .collect();
    assert_eq!(declared.len(), 1);
    assert_eq!(declared[0]["audience"], json!(["app", "phone"]));

    let scratch = prefrontal_test_support::ScratchDir::new("operator-file-range-admission");
    let file = scratch.path().join("outside-project.pdf");
    fs::write(&file, b"%PDF-1.4\n\0\xff\n").unwrap();
    let sha = sha_hex(b"%PDF-1.4\n\0\xff\n");
    let legacy_params = json!({"path": file});
    let range_params = json!({"path": file, "offset": 0, "length": 64, "sha256": sha});

    let mut routes = vec![
        route_context(
            "fed-phone:fp",
            true,
            Some(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        ),
        route_context(
            "fed-app:fp",
            true,
            Some(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        ),
        route_context(
            "fed-sim",
            true,
            Some(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        ),
        route_context("fed-sim:test", true, None),
        route_context("fed-phone:", true, None),
        route_context(
            "fed-computer:fp",
            true,
            Some(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        ),
        route_context("head", false, None),
        route_context("opencode", false, Some(Principal::Direct)),
        route_context(
            "worker",
            false,
            Some(Principal::Reserved {
                module_id: "broca".into(),
            }),
        ),
        route_context("module:callosum", false, None),
        route_context(
            "fed-phone:fp",
            false,
            Some(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        ),
    ];
    let mut local_desktop = route_context("desktop-fixture", false, Some(Principal::Direct));
    local_desktop.daemon_stamped_desktop = true;
    routes.push(local_desktop);

    for route in routes.iter().map(Some).chain(std::iter::once(None)) {
        let label = route.map(|r| r.harness.as_str()).unwrap_or("<none>");
        let legacy = run_legacy(route, legacy_params.clone()).await;
        let ranged = run_range(route, range_params.clone()).await;
        assert_eq!(
            ranged.is_ok(),
            legacy.is_ok(),
            "admission mismatch on {label}: {ranged:?} vs {legacy:?}"
        );
        if let Err(error) = ranged {
            assert_eq!(
                error.code,
                legacy.unwrap_err().code,
                "refusal code mismatch on {label}"
            );
        }
        let admitted =
            operator_app_authority::admit_local_app_request(OP_READ_RANGE, &range_params, route);
        let legacy_admitted =
            operator_app_authority::admit_local_app_request(OP_READ, &legacy_params, route);
        assert_eq!(admitted.is_ok(), legacy_admitted.is_ok(), "{label}");
        if route.is_some_and(runner_head_maintenance::terminal_route) {
            assert!(admitted.is_err(), "unstamped local route admitted: {label}");
        }
    }
}

#[test]
fn operator_file_read_range_dispatch_queues_on_blocking_pool() {
    use std::future::Future;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let scratch = prefrontal_test_support::ScratchDir::new("operator-file-range-blocking");
    let path = scratch.path().join("small.txt");
    fs::write(&path, b"abc").unwrap();
    let route = route_context("fed-phone:fp", true, None);
    let sha = sha_hex(b"abc");
    runtime.block_on(async {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let occupied = tokio::task::spawn_blocking(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        entered_rx.await.unwrap();
        let params = json!({"path": path, "offset": 0, "length": 3, "sha256": sha});
        let mut result = Box::pin(run_range(Some(&route), params));
        let pending = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(result.as_mut().poll(cx).is_pending())
        })
        .await;
        release_tx.send(()).unwrap();
        assert!(pending, "range read bypassed the blocking pool");
        assert_eq!(result.await.unwrap(), b"abc");
        occupied.await.unwrap();
    });
}

struct WireRig {
    module: ModuleHarness,
    phone: RouteHandle,
    app: RouteHandle,
    direct: RouteHandle,
    root: PathBuf,
}

impl WireRig {
    async fn new() -> Self {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let module = ModuleHarness::start(move |_| handler.clone(), std::iter::empty()).await;
        let mut rig = Self {
            module,
            phone: RouteHandle::detached(1, 1),
            app: RouteHandle::detached(2, 1),
            direct: RouteHandle::detached(3, 1),
            root,
        };
        rig.phone = rig
            .bind(
                1,
                "fed-phone:file-range-fixture",
                Principal::Reserved {
                    module_id: "callosum".into(),
                },
            )
            .await;
        rig.app = rig
            .bind(
                2,
                "fed-app:file-range-fixture",
                Principal::Reserved {
                    module_id: "callosum".into(),
                },
            )
            .await;
        rig.direct = rig.bind(3, "opencode", Principal::Direct).await;
        rig
    }

    async fn bind(&mut self, channel: u16, harness: &str, principal: Principal) -> RouteHandle {
        self.module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    BindIdentity::new(harness, format!("file-range-{channel}")),
                )
                .with_principal(principal),
            )
            .await
    }

    async fn call(&mut self, route: RouteHandle, method: &str, params: Value) -> Frame {
        let request = json!({"method": method, "params": params});
        let corr = self
            .module
            .send_request(route, serde_json::to_vec(&request).unwrap())
            .await;
        tokio::time::timeout(Duration::from_secs(30), self.module.read_reply(route, corr))
            .await
            .expect("operator file reply must terminate")
    }

    async fn range(&mut self, route: RouteHandle, params: Value) -> Frame {
        self.call(route, OP_READ_RANGE, params).await
    }

    async fn shutdown(mut self) {
        self.module.shutdown().await;
        let _ = fs::remove_dir_all(self.root);
    }
}

fn binary_ok(frame: &Frame, expected: &[u8]) {
    assert_eq!(frame.header.ty, FrameType::Response, "{:?}", frame.body);
    assert!(
        frame.header.flags.is_binary(),
        "raw range must carry FLAG_BINARY"
    );
    assert_eq!(frame.body.as_slice(), expected);
}

fn error_body(frame: &Frame, code: &str) -> Value {
    assert_eq!(frame.header.ty, FrameType::Error, "{:?}", frame.body);
    assert!(
        !frame.header.flags.is_binary(),
        "errors must not carry FLAG_BINARY"
    );
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body["code"], code, "{body}");
    body
}

#[tokio::test]
async fn operator_file_read_range_serves_raw_bytes_and_every_refusal_over_wire() {
    let mut rig = WireRig::new().await;
    let scratch = prefrontal_test_support::ScratchDir::new("operator-file-range-wire");
    let file = scratch.path().join("movie.bin");
    let content: Vec<u8> = (0..1024 * 1024 + 37).map(|i| (i % 256) as u8).collect();
    fs::write(&file, &content).unwrap();
    let size = content.len() as u64;
    let sha = sha_hex(&content);

    // App starts with operator.file_read to get size and whole-file digest.
    let legacy = rig
        .call(rig.phone, OP_READ, json!({"path": file, "maxBytes": 16}))
        .await;
    assert_eq!(legacy.header.ty, FrameType::Response);
    assert!(!legacy.header.flags.is_binary());
    let legacy_result: Value = serde_json::from_slice(&legacy.body).unwrap();
    assert_eq!(legacy_result["result"]["sha256"], sha);
    assert_eq!(legacy_result["result"]["size"], size);

    // Ambient keys are accepted alongside the four required fields.
    let first = rig
        .range(
            rig.phone,
            json!({
                "path": file, "offset": 0, "length": 1048576, "sha256": sha,
                "harness": "ambient", "session": "ambient", "sessionId": "ambient",
                "callerDirectory": "/ambient",
            }),
        )
        .await;
    binary_ok(&first, &content[..1024 * 1024]);

    let last = rig
        .range(
            rig.phone,
            json!({"path": file, "offset": 1024 * 1024, "length": 1048576, "sha256": sha}),
        )
        .await;
    binary_ok(&last, &content[1024 * 1024..]);
    let mut joined = first.body.clone();
    joined.extend_from_slice(&last.body);
    assert_eq!(joined, content);

    let end = rig
        .range(
            rig.phone,
            json!({"path": file, "offset": size, "length": 1048576, "sha256": sha}),
        )
        .await;
    binary_ok(&end, &[]);

    // Paired desktop app reads the same raw pieces.
    let app_piece = rig
        .range(
            rig.app,
            json!({"path": file, "offset": 4096, "length": 100, "sha256": sha}),
        )
        .await;
    binary_ok(&app_piece, &content[4096..4196]);

    // Legacy operator.file_read stays JSON and unflagged after binary replies.
    let legacy_after = rig
        .call(
            rig.phone,
            OP_READ,
            json!({"path": file, "offset": 10, "maxBytes": 4}),
        )
        .await;
    assert_eq!(legacy_after.header.ty, FrameType::Response);
    assert!(!legacy_after.header.flags.is_binary());

    for (params, code) in [
        (
            json!({"path": file, "offset": 0, "length": 1048577, "sha256": sha}),
            "range_too_large",
        ),
        (
            json!({"path": file, "offset": 0, "sha256": sha}),
            "range_invalid",
        ),
        (
            json!({"path": file, "offset": 0, "length": 0, "sha256": sha}),
            "range_invalid",
        ),
        (
            json!({"path": file, "offset": 0, "length": -3, "sha256": sha}),
            "range_invalid",
        ),
        (
            json!({"path": file, "offset": size + 1, "length": 1, "sha256": sha}),
            "range_invalid",
        ),
        (
            json!({"path": file, "offset": -1, "length": 1, "sha256": sha}),
            "range_invalid",
        ),
        (
            json!({"path": file, "length": 1, "sha256": sha}),
            "range_invalid",
        ),
        (
            json!({"path": file, "offset": 0, "length": 1}),
            "invalid_params",
        ),
        (
            json!({"path": file, "offset": 0, "length": 1, "sha256": sha, "extra": 1}),
            "invalid_params",
        ),
    ] {
        let frame = rig.range(rig.phone, params).await;
        error_body(&frame, code);
    }
    let too_large = rig
        .range(
            rig.phone,
            json!({"path": file, "offset": 0, "length": 1048577, "sha256": sha}),
        )
        .await;
    assert_eq!(
        error_body(&too_large, "range_too_large")["detail"],
        json!({"maxLength": 1048576})
    );

    // Same refusal codes and messages as operator.file_read for path, missing
    // file, folder and over-64 MiB files.
    let pem = scratch.path().join("secret.pem");
    fs::write(&pem, b"secret").unwrap();
    let large = scratch.path().join("large.bin");
    fs::File::create(&large)
        .unwrap()
        .set_len(64 * 1024 * 1024 + 1)
        .unwrap();
    for bad_path in [
        json!("relative.bin"),
        json!(pem),
        json!(scratch.path().join("missing.bin")),
        json!(scratch.path()),
        json!(large),
    ] {
        let legacy = rig
            .call(rig.phone, OP_READ, json!({"path": bad_path}))
            .await;
        let legacy_value: Value = serde_json::from_slice(&legacy.body).unwrap();
        let code = legacy_value["code"].as_str().unwrap().to_owned();
        let legacy_err = error_body(&legacy, &code);
        let ranged = rig
            .range(
                rig.phone,
                json!({"path": bad_path, "offset": 0, "length": 16, "sha256": sha}),
            )
            .await;
        let ranged_err = error_body(&ranged, &code);
        assert_eq!(ranged_err["code"], legacy_err["code"]);
        assert_eq!(ranged_err["message"], legacy_err["message"]);
    }

    // Local terminal callers without an operator carrier get the same refusal
    // on both ops.
    let legacy = rig.call(rig.direct, OP_READ, json!({"path": file})).await;
    let ranged = rig
        .range(
            rig.direct,
            json!({"path": file, "offset": 0, "length": 16, "sha256": sha}),
        )
        .await;
    assert_eq!(legacy.header.ty, FrameType::Error);
    assert_eq!(ranged.header.ty, FrameType::Error);
    assert!(!ranged.header.flags.is_binary());
    let l: Value = serde_json::from_slice(&legacy.body).unwrap();
    let r: Value = serde_json::from_slice(&ranged.body).unwrap();
    assert_eq!(r["code"], l["code"]);
    assert_eq!(r["code"], "operator_carrier_required");

    // Changed file between two pieces -> file_changed with current size and sha256.
    let changed = b"replacement file with a different size".to_vec();
    fs::write(&file, &changed).unwrap();
    let frame = rig
        .range(
            rig.phone,
            json!({"path": file, "offset": 5, "length": 10, "sha256": sha}),
        )
        .await;
    let err = error_body(&frame, "file_changed");
    assert_eq!(
        err["message"],
        "The file has changed since you started reading it. Start again with operator.file_read."
    );
    assert_eq!(
        err["detail"],
        json!({"size": changed.len(), "sha256": sha_hex(&changed)})
    );

    rig.shutdown().await;
}

async fn capture_range_vector(
    module: &mut ModuleHarness,
    route: RouteHandle,
    route_info: Value,
    root_dir: &Path,
    name: &str,
    template: Value,
    files: &mut BTreeMap<String, Vec<u8>>,
) -> Vec<u8> {
    let request_root = prefrontal_process::strip_windows_verbatim_prefix(root_dir);
    let encoded_root = serde_json::to_string(&request_root).unwrap();
    let escaped_root = &encoded_root[1..encoded_root.len() - 1];
    let params: Value = serde_json::from_str(
        &serde_json::to_string(&template)
            .unwrap()
            .replace("$FIXTURE_ROOT", escaped_root),
    )
    .unwrap();
    let request = json!({"method": OP_READ_RANGE, "params": params});
    let corr = module
        .send_request(route, serde_json::to_vec(&request).unwrap())
        .await;
    let frame = tokio::time::timeout(Duration::from_secs(30), module.read_reply(route, corr))
        .await
        .expect("range vector reply must terminate");
    assert_eq!(
        frame.header.flags.is_binary(),
        frame.header.ty == FrameType::Response,
        "unexpected frame flags for {name}: {:?}",
        frame.header.flags
    );
    let mut value = json!({
        "request": {"method": OP_READ_RANGE, "params": template, "route": route_info},
        "frame": {
            "type": if frame.header.ty == FrameType::Error { "error" } else { "response" },
            "flags": frame.header.flags.0,
            "binary": frame.header.flags.is_binary(),
        },
    });
    if frame.header.flags.is_binary() {
        let file_name = format!("{name}.bin");
        value["body"] = json!({
            "file": file_name,
            "size": frame.body.len(),
            "sha256": format!("{:x}", Sha256::digest(&frame.body)),
        });
        files.insert(file_name, frame.body.clone());
    } else {
        value["reply"] = serde_json::from_slice::<Value>(&frame.body).unwrap();
    }
    files.insert(
        format!("{name}.json"),
        format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes(),
    );
    frame.body
}

#[tokio::test]
async fn operator_file_read_range_vectors_match_phone_route_dispatch() {
    let source_root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/operator-file-read-v1");
    let update = std::env::var_os("UPDATE_OPERATOR_FILE_READ_VECTORS").is_some();
    let root = if update {
        std::env::var_os("OPERATOR_FILE_RANGE_VECTORS_OUTPUT")
            .map(PathBuf::from)
            .unwrap_or_else(|| source_root.clone())
    } else {
        source_root.clone()
    };
    if update {
        fs::create_dir_all(&root).unwrap();
        if root != source_root {
            // Populate an alternate output directory with the unchanged samples
            // so SHA256SUMS there covers the complete set.
            for entry in fs::read_dir(&source_root).unwrap() {
                let path = entry.unwrap().path();
                if path.extension().is_some_and(|ext| ext == "json") {
                    fs::copy(&path, root.join(path.file_name().unwrap())).unwrap();
                }
            }
        }
    }
    let scratch = prefrontal_test_support::ScratchDir::new("operator-file-range-vectors");
    let paged: Vec<u8> = (0..32 * 1024 + 13).map(|n| (n % 251) as u8).collect();
    let paged_sha = sha_hex(&paged);
    fs::write(scratch.path().join("paged.bin"), &paged).unwrap();
    fs::write(scratch.path().join("private.pem"), b"synthetic secret").unwrap();
    fs::File::create(scratch.path().join("large.bin"))
        .unwrap()
        .set_len(64 * 1024 * 1024 + 1)
        .unwrap();

    let (handler, handler_root) = crate::bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(move |_| handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(7, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new(
                    "fed-phone:operator-file-fixture",
                    "ckios-operator-file-fixture",
                ),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;
    // A phone's label without a device: other kinds never reach this operation.
    let unnamed_phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(8, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:", "ckios-operator-file-fixture"),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;
    let phone_info = json!({
        "harness": "fed-phone:operator-file-fixture", "operator": true,
        "principal": "reserved:callosum", "session": "ckios-operator-file-fixture",
    });
    let unnamed_phone_info = json!({
        "harness": "fed-phone:", "operator": true,
        "principal": "reserved:callosum", "session": "ckios-operator-file-fixture",
    });

    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    macro_rules! capture {
        ($name:expr, $template:expr) => {
            capture_range_vector(
                &mut module,
                phone,
                phone_info.clone(),
                scratch.path(),
                $name,
                $template,
                &mut files,
            )
            .await
        };
    }

    let first = capture!(
        "range-first-piece",
        json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 0, "length": 16384, "sha256": paged_sha})
    );
    assert_eq!(first.as_slice(), &paged[..16384]);
    let second = capture!(
        "range-second-piece",
        json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 16384, "length": 16384, "sha256": paged_sha})
    );
    assert_eq!(second.as_slice(), &paged[16384..32768]);
    let last = capture!(
        "range-last-short-piece",
        json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 32768, "length": 16384, "sha256": paged_sha})
    );
    assert_eq!(last.as_slice(), &paged[32768..]);
    let mut joined = first;
    joined.extend_from_slice(&second);
    joined.extend_from_slice(&last);
    assert_eq!(joined, paged, "pieces must reassemble the whole file");

    let end = capture!(
        "range-end-of-file",
        json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 32781, "length": 1048576, "sha256": paged_sha})
    );
    assert!(end.is_empty());

    for (name, params, code) in [
        (
            "range-refusal-range-too-large",
            json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 0, "length": 1048577, "sha256": paged_sha}),
            "range_too_large",
        ),
        (
            "range-refusal-range-invalid",
            json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 32782, "length": 16, "sha256": paged_sha}),
            "range_invalid",
        ),
        (
            "range-refusal-zero-length",
            json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 0, "length": 0, "sha256": paged_sha}),
            "range_invalid",
        ),
        (
            "range-refusal-file-changed",
            json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 0, "length": 16, "sha256": "0000000000000000000000000000000000000000000000000000000000000000"}),
            "file_changed",
        ),
        (
            "range-refusal-file-missing",
            json!({"path": "$FIXTURE_ROOT/missing.bin", "offset": 0, "length": 16, "sha256": paged_sha}),
            "file_missing",
        ),
        (
            "range-refusal-not-a-regular-file",
            json!({"path": "$FIXTURE_ROOT", "offset": 0, "length": 16, "sha256": paged_sha}),
            "not_a_regular_file",
        ),
        (
            "range-refusal-path-not-absolute",
            json!({"path": "relative.bin", "offset": 0, "length": 16, "sha256": paged_sha}),
            "path_not_absolute",
        ),
        (
            "range-refusal-path-denied",
            json!({"path": "$FIXTURE_ROOT/private.pem", "offset": 0, "length": 16, "sha256": paged_sha}),
            "path_denied",
        ),
        (
            "range-refusal-file-too-large",
            json!({"path": "$FIXTURE_ROOT/large.bin", "offset": 0, "length": 16, "sha256": paged_sha}),
            "file_too_large",
        ),
        (
            "range-refusal-unknown-field",
            json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 0, "length": 16, "sha256": paged_sha, "surprise": true}),
            "invalid_params",
        ),
    ] {
        let body = capture!(name, params);
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["code"], code, "{name}: {reply}");
        if name == "range-refusal-range-too-large" {
            assert_eq!(reply["detail"], json!({"maxLength": 1048576}));
        }
        if name == "range-refusal-file-changed" {
            assert_eq!(
                reply["message"],
                "The file has changed since you started reading it. Start again with operator.file_read."
            );
            assert_eq!(
                reply["detail"],
                json!({"size": paged.len(), "sha256": paged_sha})
            );
        }
    }

    let refused_caller = capture_range_vector(
        &mut module,
        unnamed_phone,
        unnamed_phone_info,
        scratch.path(),
        "range-refusal-caller-not-phone",
        json!({"path": "$FIXTURE_ROOT/paged.bin", "offset": 0, "length": 16, "sha256": paged_sha}),
        &mut files,
    )
    .await;
    let refused_json: Value = serde_json::from_slice(&refused_caller).unwrap();
    assert_eq!(refused_json["code"], "caller_not_phone", "{refused_json}");

    module.shutdown().await;
    let _ = fs::remove_dir_all(handler_root);

    for (name, bytes) in &files {
        let path = root.join(name);
        if update {
            fs::write(&path, bytes).unwrap();
        }
        assert_eq!(
            fs::read(&path).unwrap(),
            *bytes,
            "operator file range vector {name} drifted"
        );
    }
    let sums = crate::operator_file_vectors::operator_file_set_sums(&root);
    let sums_path = root.join("SHA256SUMS");
    if update {
        fs::write(&sums_path, &sums).unwrap();
    }
    assert_eq!(
        fs::read_to_string(sums_path).unwrap(),
        sums,
        "operator file SHA256SUMS drifted"
    );
}
