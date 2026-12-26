use std::sync::Arc;

use prefrontal_base::test_support::runner::ScriptedBroca;
use prefrontal_core::consult::CreateConsultInput;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ProjectIdentitySnapshot};
use prefrontal_test_support::ScratchDir;

use super::{tests::image, *};

#[tokio::test]
async fn picture_delivery_resumes_open_bytes_and_replaces_only_gone_staging() {
    for (state, received, expected_id) in [("open", 4, "old"), ("gone", 0, "replacement")] {
        let scratch = ScratchDir::new("resume-campaign-picture");
        let store = open_migrated_for_tests(&dev_descriptor(
            "pictures",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let attempt = prepared_seat(&store, scratch.path());
        let data = b"\x89PNG\r\n\x1a\n";
        let picture = image("picture.dat", data);
        let runner = ScriptedBroca::new(Arc::new({
            let sha256 = picture.sha256.clone();
            move |_, request| {
                let sha256 = sha256.clone();
                Box::pin(async move {
                    let params = &request["params"];
                    Ok(match request["method"].as_str().unwrap() {
                        "session.upload_status" => {
                            assert_eq!(params["upload_id"], "old");
                            json!({"state":state,"received":received})
                        }
                        "session.upload_begin" if state == "gone" => {
                            json!({"upload_id":"replacement"})
                        }
                        "session.upload_append" => {
                            assert_eq!(params["upload_id"], expected_id);
                            assert_eq!(params["offset"], received);
                            assert_eq!(
                                STANDARD.decode(params["data"].as_str().unwrap()).unwrap(),
                                data[received..]
                            );
                            json!({"received":data.len()})
                        }
                        "session.upload_commit" => {
                            assert_eq!(params["upload_id"], expected_id);
                            json!({"state":"committed","bytes":data.len(),"mime":"image/png","sha256":sha256})
                        }
                        method => panic!("unexpected resume operation {method}"),
                    })
                })
            }
        }));
        let scope = prefrontal_base::outbound_scope::core_scope_selector(
            "seat-scope",
            1,
            &Default::default(),
            "broca",
        )
        .unwrap();
        let consumer = runner.consumer();
        let seat = PictureSession {
            consumer: &consumer,
            root: scratch.path(),
            session: &attempt.session_id,
            scope: &scope,
        };
        let mut progress = PictureDelivery {
            revision: 0,
            scope: RecordedScope::capture(&scope),
            plan: json!({}),
            retention_policy: json!({}),
            opened: true,
            abandoned: false,
            uploads: BTreeMap::from([(picture.path.clone(), Upload::Begun("old".into()))]),
        };
        progress.save(&store, &attempt).unwrap();
        let progress = drive_picture_delivery(&store, &attempt, &seat, &[picture], progress)
            .await
            .unwrap();
        assert!(
            matches!(&progress.uploads["picture.dat"], Upload::Committed(id) if id == expected_id)
        );
    }
}

fn prepared_seat(store: &AlfonsoCoreStore, root: &Path) -> LlmAttemptRecord {
    let root = root.to_string_lossy().into_owned();
    store
        .create_consult_with_project_identity(
            &CreateConsultInput {
                consult_id: "ct-pictures".into(),
                caller_kind: "athena".into(),
                caller_session: None,
                caller_directory: root.clone(),
                prompt_json: json!({"prompt":"Compare these pictures."}).to_string(),
                panel_context: None,
                resolved_scope_json: json!({"root":root}).to_string(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "provider".into(),
                evidence_head_sha: String::new(),
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                spec_draft_snapshot: None,
            },
            &ProjectIdentitySnapshot::new(root, "pictures-project", false, None).unwrap(),
            1,
        )
        .unwrap();
    let body = r#"{"prompt":"Compare these pictures."}"#;
    store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: "ct-pictures-seat".into(),
                consult_id: "ct-pictures".into(),
                phase: ConsultPhase::Classify,
                round: -1,
                subject_key: String::new(),
                attempt_n: 1,
                input_evidence_watermark: 1,
                payload_digest: payload_digest(body).unwrap(),
                send_payload_json: body.into(),
                registry_context_json: None,
                session_id: "consult-pictures".into(),
                send_id: "consult-pictures-first".into(),
                next_action_at: 2,
            },
            2,
        )
        .unwrap();
    store
        .get_llm_attempt_lean("ct-pictures-seat")
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn picture_delivery_rechecks_after_restart_and_keeps_paths_for_runner_refusals() {
    for refusal in [
        None,
        Some("upload_size_mismatch"),
        Some("media_unsupported"),
        Some("unknown_session"),
    ] {
        let scratch = ScratchDir::new("campaign-picture-delivery");
        let descriptor = dev_descriptor(
            "pictures",
            scratch.path().join("store.sqlite").to_string_lossy(),
        );
        let store = open_migrated_for_tests(&descriptor).unwrap();
        let attempt = prepared_seat(&store, scratch.path());
        let png = image("png.dat", b"\x89PNG\r\n\x1a\n");
        let jpeg = image("jpeg.dat", b"\xff\xd8\xff");
        let runner = ScriptedBroca::new(Arc::new({
            let png = png.clone();
            let jpeg = jpeg.clone();
            move |_, request| {
                let png = png.clone();
                let jpeg = jpeg.clone();
                Box::pin(async move {
                    let params = &request["params"];
                    let file = if params["upload_id"] == "jpeg" {
                        &jpeg
                    } else {
                        &png
                    };
                    Ok(match request["method"].as_str().unwrap() {
                        "session.adopt" => {
                            assert_eq!(params["send_id"], "pictures:consult-pictures-first");
                            assert!(params.get("prompt").is_none());
                            json!({"applied_plan_digest":prefrontal_base::fetch_plan::plan::plan_identity(&params["plan"]).unwrap(),"owner_bound":true})
                        }
                        "session.upload_begin" => {
                            if params["mime"] == "image/png" {
                                if let Some(code @ ("upload_size_mismatch" | "unknown_session")) =
                                    refusal
                                {
                                    return Err(
                                        json!({"code":code,"message":"upload refused","detail":{}}),
                                    );
                                }
                                assert_eq!(params["sha256"], png.sha256);
                                json!({"upload_id":"png"})
                            } else {
                                assert_eq!(params["sha256"], jpeg.sha256);
                                json!({"upload_id":"jpeg"})
                            }
                        }
                        "session.upload_append" => {
                            assert_eq!(params["offset"], 0);
                            assert_eq!(params["data"], file.base64_bytes);
                            json!({"received":file.bytes})
                        }
                        "session.upload_commit" => {
                            if params["upload_id"] == "png" && refusal == Some("media_unsupported")
                            {
                                return Err(
                                    json!({"code":"media_unsupported","message":"upload refused","detail":{}}),
                                );
                            }
                            let mime = frozen_picture_mime(file).unwrap();
                            json!({"state":"committed","bytes":file.bytes,"sha256":file.sha256,"mime":mime})
                        }
                        "session.upload_status" => {
                            json!({"state":"committed","received":file.bytes})
                        }
                        method => panic!("unexpected picture request {method}"),
                    })
                })
            }
        }));
        let scope = prefrontal_base::outbound_scope::core_scope_selector(
            "seat-scope",
            1,
            &Default::default(),
            "broca",
        )
        .unwrap();
        let consumer = runner.consumer();
        let mut seat = PictureSession {
            consumer: &consumer,
            root: scratch.path(),
            session: &attempt.session_id,
            scope: &scope,
        };
        let plan = json!({"composition":{"providers":[]}});
        let pictures = [png, jpeg];
        let progress = PictureDelivery {
            revision: 0,
            scope: RecordedScope::capture(&scope),
            plan: plan.clone(),
            retention_policy: json!({"keep":"forever","archive_after_days":0,"backup":false,"request_dumps":false}),
            opened: false,
            abandoned: false,
            uploads: BTreeMap::new(),
        };
        drive_picture_delivery(&store, &attempt, &seat, &pictures, progress)
            .await
            .unwrap();

        let restarted = runner.consumer();
        seat.consumer = &restarted;
        let after = store
            .get_llm_attempt_lean(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        let progress =
            serde_json::from_value(repository_session::context(&after)["pictureDelivery"].clone())
                .unwrap();
        let progress = drive_picture_delivery(&store, &after, &seat, &pictures, progress)
            .await
            .unwrap();
        let send: Value = serde_json::from_str(&render_pictures(
            json!({"prompt":"Compare these pictures.","plan":plan}),
            &pictures,
            Some(&progress),
        ))
        .unwrap();
        let expected = match refusal {
            None => json!([upload_content("png"), upload_content("jpeg")]),
            Some("unknown_session") => Value::Null,
            Some(_) => json!([upload_content("jpeg")]),
        };
        assert_eq!(send["content"], expected, "{refusal:?}");
        assert_eq!(
            send["prompt"]
                .as_str()
                .unwrap()
                .contains("\"png.dat\" (8 bytes): not attached to this review. Don't report it as missing; judge it only from what the text evidence and the specification say about it."),
            refusal.is_some()
        );
        let calls = runner.scoped_calls.lock().unwrap();
        let count = |method: &str| {
            calls
                .iter()
                .filter(|(_, req, _)| req["method"] == method)
                .count()
        };
        assert_eq!(count("session.adopt"), 1);
        assert_eq!(
            count("session.upload_begin"),
            if refusal == Some("unknown_session") {
                1
            } else {
                2
            }
        );
        assert_eq!(
            count("session.upload_status"),
            expected.as_array().map_or(0, Vec::len)
        );
        if refusal.is_none() {
            assert!(store
                .record_attempt_pending_broca_request(
                    &attempt.session_id,
                    &attempt.send_id,
                    &send.to_string()
                )
                .unwrap());
            assert!(store
                .retry_prepared_picture_send_without_uploads(&attempt, 3)
                .unwrap());
            assert!(store
                .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
                .unwrap()
                .is_none());
            assert!(!store
                .retry_prepared_picture_send_without_uploads(&attempt, 3)
                .unwrap());
            let retry = store
                .get_llm_attempt_lean(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            assert_eq!(retry.send_id, attempt.send_id);
            let progress: PictureDelivery = serde_json::from_value(
                repository_session::context(&retry)["pictureDelivery"].clone(),
            )
            .unwrap();
            let fallback: Value = serde_json::from_str(&render_pictures(
                json!({"prompt":"Compare these pictures.","plan":plan}),
                &pictures,
                Some(&progress),
            ))
            .unwrap();
            assert!(fallback.get("content").is_none());
            assert!(
                fallback.get("plan").is_none(),
                "the refused send did not close the adopted chat"
            );
        }
    }
}

/// Routing prefers a model that sees pictures only when the evidence holds one that a
/// runner can show, so this has to read the pictures that text packages leave out.
#[test]
fn a_campaign_has_pictures_to_show_once_a_stored_one_is_within_the_watermark() {
    use crate::consult::evidence_images::has_pictures_to_show;
    use crate::consult::service_items::{FrozenEvidenceInclude, PreparedEvidenceSnapshot};

    let scratch = ScratchDir::new("campaign-has-pictures");
    let store = open_migrated_for_tests(&dev_descriptor(
        "pictures",
        scratch.path().join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let attempt = prepared_seat(&store, scratch.path());
    let include = |path: &str, data: &[u8]| FrozenEvidenceInclude {
        record: serde_json::from_value(json!({
            "path": path, "sha256": image(path, data).sha256, "bytes": data.len(), "image": true,
        }))
        .unwrap(),
        bytes: data.to_vec(),
    };
    let includes = vec![
        include("a.gif", b"GIF89a"),
        include("b.png", b"\x89PNG\r\n\x1a\n"),
    ];
    let mut consult = store.get_consult(&attempt.consult_id).unwrap().unwrap();
    consult.kind = ConsultKind::Spec;
    consult.evidence_includes_json = json!(includes
        .iter()
        .map(|include| &include.record)
        .collect::<Vec<_>>())
    .to_string();
    crate::consult::runtime::seed_frozen_include_evidence(
        &store,
        &consult.consult_id,
        &PreparedEvidenceSnapshot {
            head_sha: String::new(),
            revision: None,
            includes,
            named_paths: Vec::new(),
            draft_evidence_paths: None,
            comparison: None,
            package_ceiling_estimates: BTreeMap::new(),
        },
    )
    .unwrap();
    assert!(
        !has_pictures_to_show(&store, &consult, 1).unwrap(),
        "no runner shows a GIF"
    );
    assert!(has_pictures_to_show(&store, &consult, 2).unwrap());
    consult.kind = ConsultKind::Verdict;
    assert!(!has_pictures_to_show(&store, &consult, 2).unwrap());
}
