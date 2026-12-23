use super::*;

const VIDEO: &str = "art_0000000000000010";
const GROWING: &str = "art_0000000000000011";
const LINK: &str = "art_0000000000000012";
const MISSING: &str = "art_0000000000000013";
const VIDEO_BYTES: &[u8] = b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00isommp42";

fn video_fixture(rig: &Rig) {
    let state = rig.handler.state().unwrap();
    let owner = ArtifactCaller {
        agent_id: "video-owner".into(),
        project_id: Some("video-project".into()),
    };
    let conn = rusqlite::Connection::open(rig.root.join("store.sqlite")).unwrap();
    for (id, params) in [
        (
            VIDEO,
            json!({
                "kind": "file", "title": "sample.mp4", "mime": "video/mp4",
                "bytes_b64": base64::engine::general_purpose::STANDARD.encode(VIDEO_BYTES),
            }),
        ),
        (
            GROWING,
            json!({"kind": "file", "title": "growing.mp4", "mime": "video/mp4"}),
        ),
        (
            LINK,
            json!({"kind": "link", "title": "link", "mime": "text/uri-list", "url": "https://example.test/video"}),
        ),
    ] {
        let artifact =
            artifacts_v2::dispatch(artifacts_v2::OP_CREATE, params, &state.store, &owner).unwrap();
        assert_eq!(
            conn.execute(
                "UPDATE artifact SET artifact_id = ?1 WHERE artifact_id = ?2",
                rusqlite::params![id, artifact["artifact_id"].as_str().unwrap()]
            )
            .unwrap(),
            1
        );
    }
}

async fn bind_caller(
    rig: &mut Rig,
    channel: u16,
    session: &str,
    principal: Principal,
) -> RouteHandle {
    rig.module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("occipital", session),
            )
            .with_principal(principal),
        )
        .await
}

async fn bind_occipital(rig: &mut Rig) -> RouteHandle {
    bind_caller(
        rig,
        18,
        "chat-view-video",
        Principal::Reserved {
            module_id: "occipital".into(),
        },
    )
    .await
}

#[tokio::test]
async fn occipital_read_vectors() {
    let mut rig = Rig::with_read_gate(false).await;
    video_fixture(&rig);
    let route = bind_occipital(&mut rig).await;
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/artifact-occipital-read-v1");
    let update = std::env::var_os("UPDATE_ARTIFACT_RANGE_VECTORS").is_some();
    for (name, method, params) in [
        ("stat-sealed", "artifact.stat", json!({"artifactId": VIDEO})),
        (
            "read-range",
            "artifact.read_range",
            json!({"artifactId": VIDEO, "offset": 4, "length": 8}),
        ),
        (
            "not-sealed",
            "artifact.read_range",
            json!({"artifactId": GROWING, "offset": 0, "length": 8}),
        ),
        (
            "not-byte-backed",
            "artifact.stat",
            json!({"artifactId": LINK}),
        ),
        ("unknown", "artifact.stat", json!({"artifactId": MISSING})),
        (
            "range-too-large",
            "artifact.read_range",
            json!({"artifactId": VIDEO, "offset": 0, "length": 1048577}),
        ),
    ] {
        let request = json!({"method": method, "params": params});
        let reply = rig.call(route, request.clone()).await;
        match name {
            "stat-sealed" => assert_eq!(
                stat(&reply),
                json!({
                    "artifactId": VIDEO, "size": VIDEO_BYTES.len(), "sealed": true,
                    "sha256": format!("{:x}", Sha256::digest(VIDEO_BYTES)),
                    "mime": "video/mp4", "title": "sample.mp4",
                })
            ),
            "read-range" => bytes(&reply, b"ftypisom"),
            "not-sealed" => {
                error(&reply, "artifact_not_sealed");
            }
            "not-byte-backed" => {
                error(&reply, "artifact_not_byte_backed");
            }
            "unknown" => {
                error(&reply, "artifact_unknown");
            }
            "range-too-large" => assert_eq!(
                error(&reply, "range_too_large")["detail"],
                json!({"maxLength": 1048576})
            ),
            _ => unreachable!(),
        }
        record_range_vector(&root, update, name, request, &reply);
    }
    rig.module.shutdown().await;
}

#[tokio::test]
async fn occipital_read_grant_is_attested_and_artifact_id_only() {
    let mut rig = Rig::with_read_gate(false).await;
    let route = bind_occipital(&mut rig).await;
    let spoof = bind_caller(&mut rig, 19, "reserved:occipital", Principal::Direct).await;
    let other_module = bind_caller(
        &mut rig,
        20,
        "reserved:occipital",
        Principal::Reserved {
            module_id: "cingulate".into(),
        },
    )
    .await;
    rig.inline_ask(
        "ask_occipital_inline",
        AskRecipientKind::User,
        "range-owner-session",
    );
    for method in ["artifact.stat", "artifact.read_range"] {
        for (caller, mut params) in [
            (route, json!({"requestID": "ask_range_sealed", "index": 0})),
            (
                route,
                json!({"requestID": "ask_range_sealed", "artifactId": SEALED}),
            ),
            (
                route,
                json!({"requestID": "ask_occipital_inline", "index": 0}),
            ),
            (
                spoof,
                json!({"artifactId": SEALED, "callerSession": "reserved:occipital"}),
            ),
            (other_module, json!({"artifactId": SEALED})),
        ] {
            if method == "artifact.read_range" {
                params["offset"] = json!(0);
                params["length"] = json!(4);
            }
            error(
                &rig.call(caller, json!({"method": method, "params": params}))
                    .await,
                "artifact_identity_required",
            );
        }
    }
    for (method, params) in [
        (
            "artifact.read",
            json!({"artifact_id": SEALED, "offset": 0, "length": 4}),
        ),
        (
            "ask.attachment_content",
            json!({"requestID": "ask_range_sealed", "index": 0}),
        ),
    ] {
        error(
            &rig.call(route, json!({"method": method, "params": params}))
                .await,
            "artifact_identity_required",
        );
    }
    // Occipital's read grant does not make its unscoped route a head's writer.
    error(
        &rig.call(
            route,
            json!({"method": "artifact.seal", "params": {"artifact_id": SEALED}}),
        )
        .await,
        "artifact_head_scope_required",
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn occipital_seal_requirement_does_not_change_phone_or_operator_reads() {
    let mut rig = Rig::with_read_gate(false).await;
    let desktop = rig
        .module
        .bind_route(operator_app_authority::desktop_bind_request(
            21, "ckdesk", "desktop",
        ))
        .await;
    let state = rig.handler.state().unwrap();
    let growing = &state
        .store
        .ask_artifact_pointers("ask_range_unsealed")
        .unwrap()[0]
        .artifact_id;
    for route in [rig.phone, desktop] {
        for address in [
            json!({"artifactId": growing}),
            json!({"requestID": "ask_range_unsealed", "index": 0}),
        ] {
            let reply = rig
                .call(route, json!({"method": "artifact.stat", "params": address}))
                .await;
            let metadata = stat(&reply);
            assert_eq!(metadata["size"], UNSEALED_BYTES.len());
            assert_eq!(metadata["sealed"], false);
            assert!(metadata.get("sha256").is_none());
            let mut params = address;
            params["offset"] = json!(0);
            params["length"] = json!(32);
            bytes(
                &rig.call(
                    route,
                    json!({"method": "artifact.read_range", "params": params}),
                )
                .await,
                UNSEALED_BYTES,
            );
        }
    }
    rig.module.shutdown().await;
}
