//! Ask attachment samples, captured through management route admission and dispatch.
use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[tokio::test]
async fn ask_page_bundle_vectors_match_real_serving_handler() {
    let (handler, head_route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head = match state
        .store
        .resolve_live_agent_id_by_session_id(&head_route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("fixture head did not resolve: {other:?}"),
    };
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1001, "fed-phone:pages").await;
    let mut replacements = vec![
        (head.clone(), "<asking-agent>".to_string()),
        (head_route.session.clone(), "<asking-session>".to_string()),
    ];
    let mut vectors = BTreeMap::new();
    let entry = b"<!doctype html><p>Ask report</p>";
    let linked = b"<!doctype html><LINK REL=stylesheet HREF='./Assets/Style.css?v=1'><img src='Logo%20Mark.png'><a href='notes.html'>notes</a>";
    let missing = b"<!doctype html><script src='missing.js'></script><img src='https://example.com/logo.png'>";
    let logo = b"\x89PNG logo";
    let artifact = prefrontal_core_module::artifacts_v2::store_core_file(
        &state.store,
        &head,
        "artifact.html",
        "text/html",
        entry,
    )
    .unwrap();
    replacements.push((artifact.clone(), "<attachment-artifact>".into()));
    let link = state
        .store
        .create_artifact(&prefrontal_core_store::CreateArtifact {
            owner_agent_id: head.clone(),
            project_id: None,
            title: "linked.html".into(),
            mime: "text/html".into(),
            kind: prefrontal_core_store::ArtifactKind::Link,
            sealed: true,
            digest: None,
            byte_count: None,
            url: Some("https://example.com/page".into()),
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1000,
            sealed_at: None,
        })
        .unwrap()
        .artifact_id;
    replacements.push((link.clone(), "<link-artifact>".into()));
    // The size on record decides, so the refusal needs no page of that size.
    let huge = state
        .store
        .create_artifact(&prefrontal_core_store::CreateArtifact {
            owner_agent_id: head.clone(),
            project_id: None,
            title: "large.html".into(),
            mime: "text/html".into(),
            kind: prefrontal_core_store::ArtifactKind::File,
            sealed: true,
            digest: Some("0".repeat(64)),
            byte_count: prefrontal_base::page_bundle::limits()["entry_max_bytes"]
                .as_i64()
                .map(|limit| limit + 1),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1000,
            sealed_at: Some(1000),
        })
        .unwrap()
        .artifact_id;
    replacements.push((huge.clone(), "<large-artifact>".into()));
    for (name, asker, parts, artifacts, selector, expected) in [
        (
            "refused-entry-not-byte-backed",
            head_route.session.as_str(),
            vec![],
            vec![link.clone()],
            link.as_str(),
            Some("artifact_not_byte_backed"),
        ),
        (
            "omitted-link-attachment",
            head_route.session.as_str(),
            vec![ReportPart {
                title: "report.html",
                mime: "text/html",
                bytes: b"<!doctype html><a href='linked.html'>link</a>",
            }],
            vec![link.clone()],
            "0",
            None,
        ),
        (
            "entry-only",
            head_route.session.as_str(),
            vec![ReportPart {
                title: "report.html",
                mime: "text/html",
                bytes: entry,
            }],
            vec![],
            "0",
            None,
        ),
        (
            "artifact-entry",
            &head_route.session,
            vec![],
            vec![artifact.clone()],
            artifact.as_str(),
            None,
        ),
        (
            "sibling-attachments",
            &head_route.session,
            vec![
                ReportPart {
                    title: "report.html",
                    mime: "text/html",
                    bytes: linked,
                },
                ReportPart {
                    title: "Style.css",
                    mime: "text/css",
                    bytes: b"@import 'Theme.css'; p {background:url('../Logo%20Mark.png')}",
                },
                ReportPart {
                    title: "Theme.css",
                    mime: "text/css",
                    bytes: STYLE,
                },
                ReportPart {
                    title: "Logo Mark.png",
                    mime: "image/png",
                    bytes: logo,
                },
                ReportPart {
                    title: "notes.html",
                    mime: "text/html",
                    bytes: entry,
                },
            ],
            vec![],
            "0",
            None,
        ),
        (
            "omitted-reference",
            &head_route.session,
            vec![ReportPart {
                title: "report.html",
                mime: "text/html",
                bytes: missing,
            }],
            vec![],
            "0",
            None,
        ),
        (
            "refused-index-out-of-range",
            &head_route.session,
            vec![ReportPart {
                title: "report.html",
                mime: "text/html",
                bytes: entry,
            }],
            vec![],
            "7",
            Some("artifact_not_on_ask"),
        ),
        (
            "refused-foreign-artifact",
            &head_route.session,
            vec![],
            vec![],
            artifact.as_str(),
            Some("artifact_not_on_ask"),
        ),
        (
            "refused-entry-not-html",
            &head_route.session,
            vec![ReportPart {
                title: "style.css",
                mime: "text/css",
                bytes: STYLE,
            }],
            vec![],
            "0",
            Some("entry_not_html"),
        ),
        (
            "refused-entry-too-large",
            &head_route.session,
            vec![],
            vec![huge.clone()],
            huge.as_str(),
            Some("entry_too_large"),
        ),
        (
            "refused-session-unknown",
            "ses-unknown",
            vec![ReportPart {
                title: "report.html",
                mime: "text/html",
                bytes: entry,
            }],
            vec![],
            "0",
            Some("session_unknown"),
        ),
    ] {
        let ask = record_ask(&state.store, asker, &parts, &artifacts);
        state
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET asked_at=1000 WHERE request_id=?1",
                    [&ask],
                )
            })
            .unwrap();
        replacements.push((ask.clone(), format!("<ask:{name}>")));
        let params = json!({"ask":ask, "artifact":selector});
        let get = wire(&mut module, phone, "ask.get", &json!({"requestID":ask})).await;
        assert_eq!(get["result"]["requestID"], ask, "{get}");
        if name == "artifact-entry" {
            assert_eq!(get["result"]["attachments"][0]["artifactId"], artifact);
        } else if !parts.is_empty() {
            assert_eq!(get["result"]["attachments"][0]["index"], 0);
        }
        let reply = request(&mut module, phone, &params).await;
        let mut sample = json!({"tag":"page-bundle-vectors-v1.1", "request":{"method":page_bundle::OP,"params":params}, "reply":reply});
        sample["ask_get_excerpt"] = json!({"requestID":get["result"]["requestID"],"attachments":get["result"]["attachments"]});
        if let Some(code) = expected {
            assert_eq!(reply["code"], code, "{name}: {reply}");
        } else {
            assert_eq!(reply["result"]["reused"], false, "{name}: {reply}");
            let mut sealed = manifest(&state.store, &reply);
            let entry_path = sealed["entry"].as_str().unwrap().to_string();
            assert_eq!(
                sealed["files"][&entry_path]["sha256"],
                format!(
                    "{:x}",
                    Sha256::digest(if name == "artifact-entry" {
                        entry.as_slice()
                    } else {
                        parts[0].bytes
                    })
                )
            );
            assert_eq!(sealed["agent"], head);
            assert_eq!(sealed["session"]["session"], head_route.session);
            assert_eq!(sealed["network"], "unknown");
            sealed["created_at_ms"] = json!("<served-at>");
            replacements.push((
                reply["result"]["bundle"].as_str().unwrap().into(),
                format!("<bundle:{name}>"),
            ));
            for (path, file) in sealed["files"].as_object().unwrap() {
                let bytes = prefrontal_core_module::artifacts_v2::read_core_file(
                    &state.store,
                    file["artifact"].as_str().unwrap(),
                )
                .unwrap();
                assert_eq!(file["sha256"], format!("{:x}", Sha256::digest(&bytes)));
                replacements.push((
                    file["artifact"].as_str().unwrap().into(),
                    format!("<file:{name}:{path}>"),
                ));
            }
            if name == "sibling-attachments" {
                assert_eq!(sealed["files"].as_object().unwrap().len(), 5);
                for path in [
                    "Assets/Style.css",
                    "Assets/Theme.css",
                    "Logo Mark.png",
                    "notes.html",
                ] {
                    assert!(sealed["files"].get(path).is_some(), "{sealed}");
                }
            }
            sample["manifest"] = sealed;
            let again = request(&mut module, phone, &params).await;
            assert_eq!(again["result"]["reused"], true);
            assert_eq!(again["result"]["bundle"], reply["result"]["bundle"]);
        }
        vectors.insert(format!("{name}.json"), sample);
    }
    finish_vectors(&mut module, phone, vectors, replacements).await;
    module.shutdown().await;
}

async fn finish_vectors(
    module: &mut ModuleHarness,
    phone: RouteHandle,
    mut vectors: BTreeMap<String, Value>,
    mut replacements: Vec<(String, String)>,
) {
    for (name, params, code) in [
        (
            "refused-ask-not-found",
            json!({"ask":"ask-never-filed","artifact":"0"}),
            "ask_not_found",
        ),
        (
            "refused-invalid-request",
            json!({"ask":"ask-never-filed","artifact":"0","agent":"forged"}),
            "invalid_request",
        ),
    ] {
        let reply = request(module, phone, &params).await;
        assert_eq!(reply["code"], code, "{reply}");
        vectors.insert(format!("{name}.json"), json!({"tag":"page-bundle-vectors-v1.1", "request":{"method":page_bundle::OP,"params":params}, "reply":reply}));
    }
    let untrusted = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1002, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("fed-phone:spoof", "ckios-page-bundle"),
            )
            .with_principal(subc_protocol::Principal::Direct),
        )
        .await;
    let params = json!({"ask":"ask-never-filed","artifact":"0"});
    let reply = request(module, untrusted, &params).await;
    assert_eq!(reply["code"], "operator_carrier_required");
    vectors.insert("refused-non-operator.json".into(), json!({"tag":"page-bundle-vectors-v1.1", "request":{"method":page_bundle::OP,"params":params}, "reply":reply}));
    replacements.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
    let mut files = BTreeMap::new();
    for (name, value) in vectors {
        let mut text = serde_json::to_string_pretty(&value).unwrap();
        for (value, marker) in &replacements {
            text = text.replace(value, marker);
        }
        files.insert(name, format!("{text}\n"));
    }
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())))
        .collect::<String>();
    files.insert("SHA256SUMS".into(), sums);
    if std::env::var_os("PRINT_ASK_PAGE_BUNDLE_VECTORS").is_some() {
        println!(
            "ASK_PAGE_BUNDLE_VECTORS={}",
            base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&files).unwrap())
        );
        return;
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/page-bundle-ask-v1.1");
    for (name, bytes) in files {
        if std::env::var_os("UPDATE_ASK_PAGE_BUNDLE_VECTORS").is_some() {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(&name)).unwrap_or_default(),
            bytes,
            "served sample drifted: {name}"
        );
    }
}
