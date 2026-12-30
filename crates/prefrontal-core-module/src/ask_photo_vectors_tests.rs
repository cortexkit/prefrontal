use super::*;
use prefrontal_core::ask::store::AskStore;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Cursor;

fn picture(width: u32, height: u32, format: image::ImageFormat) -> Vec<u8> {
    let mut bytes = Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(width, height)
        .write_to(&mut bytes, format)
        .unwrap();
    bytes.into_inner()
}

fn rotated_jpeg() -> Vec<u8> {
    let jpeg = picture(12, 7, image::ImageFormat::Jpeg);
    // APP1 with a single TIFF orientation entry: EXIF value 6 is 90° clockwise.
    let exif = b"\xff\xe1\x00\x22Exif\0\0II\x2a\0\x08\0\0\0\x01\0\x12\x01\x03\0\x01\0\0\0\x06\0\0\0\0\0\0\0";
    [&jpeg[..2], exif.as_slice(), &jpeg[2..]].concat()
}

fn assert_dimensions(pointer: &Value, width: u32, height: u32) {
    assert_eq!(pointer["width"], width, "{pointer}");
    assert_eq!(pointer["height"], height, "{pointer}");
}

fn assert_no_dimensions(pointer: &Value) {
    assert!(pointer.get("width").is_none(), "{pointer}");
    assert!(pointer.get("height").is_none(), "{pointer}");
}

pub(super) async fn upload(
    module: &mut ModuleHarness,
    phone: RouteHandle,
    mime: &str,
    bytes: &[u8],
    commit: bool,
) -> String {
    let begun = wire(
        module,
        phone,
        "attachment.begin",
        &json!({"sha256":format!("{:x}",Sha256::digest(bytes)),"size":bytes.len(),"mime":mime}),
    )
    .await;
    let id = begun["result"]["attachment_id"]
        .as_str()
        .unwrap()
        .to_string();
    if commit {
        let appended = wire(module,phone,"attachment.append", &json!({"attachment_id":id,"offset":0,"bytes_b64":base64::engine::general_purpose::STANDARD.encode(bytes)})).await;
        assert!(appended.get("result").is_some(), "{appended}");
        let committed = wire(
            module,
            phone,
            "attachment.commit",
            &json!({"attachment_id":id}),
        )
        .await;
        assert_eq!(committed["result"]["committed"], true, "{committed}");
    }
    id
}

fn count(store: &prefrontal_core_store::AlfonsoCoreStore, table: &str) -> i64 {
    store
        .with_board_write_for_test(|conn| {
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
        })
        .unwrap()
}

#[tokio::test]
async fn ask_answer_photos_reads_match_the_answer_gate() {
    use prefrontal_core_store::policy_domain::ParkPolicyAskInput;
    use prefrontal_core_store::reviews::{CreateReviewInput, ReviewParty};
    use prefrontal_core_store::AskListScope;

    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1065, "fed-phone:answer-capabilities").await;
    let agent = match state
        .store
        .resolve_live_agent_id_by_session_id(&route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("head did not resolve: {other:?}"),
    };
    let plain = record_ask(&state.store, &route.session, &[], &[]);
    let review = record_ask(&state.store, &route.session, &[], &[]);
    state
        .store
        .review_create(&CreateReviewInput {
            review_id: Some("rv_answer_photos".into()),
            agent_id: agent.clone(),
            opened_by: ReviewParty::agent(&agent),
            subject_kind: "file".into(),
            subject: json!({"kind":"file","path":"/fixture/review.txt"}),
            file_computer: Some("test-machine".into()),
            file_path: Some("/fixture/review.txt".into()),
            attachment_source: None,
            version: "fixture".into(),
            snapshot: None,
            notes: vec![],
            send: None,
            ask_request_id: Some(review.clone()),
            notify_agent: false,
            now: 1000,
        })
        .unwrap()
        .unwrap();
    let policy = state
        .store
        .park_policy_ask(&ParkPolicyAskInput {
            domain: "approval".into(),
            gate_id: "answer-capabilities".into(),
            subject_agent_id: agent,
            subject_session_id: route.session.clone(),
            project_root: "/fixture".into(),
            action_summary: "Allow the action?".into(),
            asked_at_ms: 1000,
        })
        .unwrap()
        .request_id;

    let expected = [(&plain, true), (&review, true), (&policy, false)];
    for (id, _) in expected {
        state
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET task_id=request_id, parent_session_id=?1 WHERE request_id=?2",
                    [&route.session, id],
                )
            })
            .unwrap();
    }
    for (id, supported) in expected {
        let read = wire(&mut module, phone, "ask.get", &json!({"requestID":id})).await;
        assert_eq!(read["result"]["answerPhotos"], supported, "{read}");
        assert_eq!(
            read["result"]["answerPhotos"],
            state.store.ask_supports_answer_photos(id).unwrap(),
            "read and answer gate disagree for {id}"
        );
    }
    for params in [json!({}), json!({"askerSessionID":route.session})] {
        let read = wire(&mut module, phone, "ask.list_pending_for_user", &params).await;
        let rows = read["result"].as_array().unwrap();
        for (id, supported) in expected {
            let row = rows.iter().find(|row| row["requestID"] == *id).unwrap();
            assert_eq!(row["answerPhotos"], supported, "{read}");
        }
    }
    let assert_list = |method, params| {
        let read = crate::dispatch::dispatch(method, params, &state.store, None).unwrap();
        for (id, supported) in expected {
            let row = read
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["requestID"] == *id)
                .unwrap();
            assert_eq!(row["answerPhotos"], supported, "{method}: {read}");
        }
    };
    assert_list(
        "ask.list_pending_for_user",
        json!({"callerSession":route.session,"callerIsHead":true}),
    );
    for (id, _) in expected {
        // Active-for-task intentionally selects only blocking parent asks, not user asks.
        assert!(crate::dispatch::dispatch(
            "ask.get_active_for_task",
            json!({"taskID":id}),
            &state.store,
            None
        )
        .unwrap()
        .is_null());
    }
    for (id, _) in expected {
        state
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET answer='yes',answered_at=2000 WHERE request_id=?1",
                    [id],
                )
            })
            .unwrap();
    }
    assert_list(
        "ask.list_pending_for_user",
        json!({"callerSession":route.session,"callerIsHead":true,"state":"answered"}),
    );
    for (id, _) in expected {
        state
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET answer=NULL,answered_at=NULL WHERE request_id=?1",
                    [id],
                )
            })
            .unwrap();
    }
    state
        .store
        .with_snapshot(|snapshot| {
            for (id, supported) in expected {
                let ask = snapshot.ask(id).unwrap().unwrap();
                let row = snapshot.ask_wire_projection(&ask).unwrap();
                assert_eq!(row["answerPhotos"], supported);
            }
        })
        .unwrap();
    for scope in [
        AskListScope::User {
            session: &route.session,
        },
        AskListScope::Session {
            session: &route.session,
            is_head: true,
        },
    ] {
        let rows = state.store.list_ask_summaries(scope, "open").unwrap();
        for (id, supported) in expected {
            let row = rows.iter().find(|row| row["requestID"] == *id).unwrap();
            assert_eq!(row["answerPhotos"], supported);
        }
    }
    let owner = prefrontal_core::rooms::types::RoomIdentity {
        harness: "opencode".into(),
        session_id: route.session.clone(),
    };
    state
        .store
        .board_owner_post(
            &owner,
            &serde_json::from_value(
                json!({"lane":"status","text":"Ready for answers","sendId":"answer-capabilities"}),
            )
            .unwrap(),
        )
        .unwrap();
    let assert_boards = |expected: &[(&String, bool)]| {
        let agent = state
            .store
            .find_live_agent_id_by_residence_session(&owner.harness, &owner.session_id)
            .unwrap()
            .unwrap();
        let (_, board) = state
            .store
            .board_agent_state_with_change_seq(&agent, crate::now_ms() as i64)
            .unwrap();
        let detail = state
            .store
            .board_agent_show_detail(
                &owner,
                &prefrontal_core::rooms::types::BoardDetailInput {
                    block_ids: expected.iter().map(|(id, _)| format!("ask-{id}")).collect(),
                },
                crate::now_ms() as i64,
            )
            .unwrap();
        for (id, supported) in expected {
            let block_id = format!("ask-{id}");
            let block = board
                .blocks
                .iter()
                .find(|block| block.block_id == block_id)
                .unwrap();
            assert_eq!(block.props["answerPhotos"], *supported);
            let block = detail
                .blocks
                .iter()
                .find(|entry| entry.block.block_id == block_id)
                .unwrap();
            assert_eq!(block.block.props["answerPhotos"], *supported);
        }
    };
    assert_boards(&expected);
    // Membership changes alone must invalidate the cached board's capability.
    // A review row no longer changes it: review verdicts carry photos.
    for (table, column, special) in [
        ("review", "ask_request_id", &review),
        ("policy_parked_ask", "ask_id", &policy),
    ] {
        let moved_is_policy = special == &policy;
        state
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    &format!("UPDATE {table} SET {column}=?1 WHERE {column}=?2"),
                    [&plain, special],
                )
            })
            .unwrap();
        assert_boards(&[
            (&plain, !moved_is_policy),
            (&review, true),
            (&policy, moved_is_policy),
        ]);
        state
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    &format!("UPDATE {table} SET {column}=?1 WHERE {column}=?2"),
                    [special, &plain],
                )
            })
            .unwrap();
        assert_boards(&expected);
    }
    for (id, supported) in expected {
        // An accepted answer adopts its upload, so each answer sends its own.
        let photo = upload(&mut module, phone, "image/png", b"capability photo", true).await;
        let reply = wire(
            &mut module,
            phone,
            "ask.persist_answer",
            &json!({"requestID":id,"answer":"Here is the photo.",
                "attachments":[{"attachment_id":photo,"filename":"answer.png"}]}),
        )
        .await;
        if supported {
            assert_eq!(reply["result"]["ok"], true, "{reply}");
        } else {
            assert_eq!(
                reply["code"], "attachments_not_supported_for_ask",
                "{reply}"
            );
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn ask_attachments_vectors_real_handler_atomic_retry_and_refusals() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1061, "fed-phone:ask-photos").await;
    let id = record_ask(&state.store, &route.session, &[], &[]);
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE ask_requests SET asked_at=1000 WHERE request_id=?1",
                [&id],
            )
        })
        .unwrap();
    let mut replacements = vec![
        (id.clone(), "<ask>".to_string()),
        (route.session.clone(), "<asking-session>".into()),
    ];
    let mut samples = BTreeMap::new();
    let incomplete = upload(&mut module, phone, "image/png", b"incomplete", false).await;
    let expired = upload(&mut module, phone, "image/jpeg", b"expired", true).await;
    state.store.mark_attachment_expired(&expired, 1).unwrap();
    let pdf = upload(&mut module, phone, "application/pdf", b"%PDF-photo", true).await;
    let plain = upload(&mut module, phone, "text/plain", b"plain", true).await;
    let first = upload(
        &mut module,
        phone,
        "image/png",
        &picture(8, 5, image::ImageFormat::Png),
        true,
    )
    .await;
    let second = upload(&mut module, phone, "image/jpeg", &rotated_jpeg(), true).await;
    let clarification = upload(
        &mut module,
        phone,
        "image/png",
        &picture(9, 4, image::ImageFormat::Png),
        true,
    )
    .await;
    let review_photo = upload(
        &mut module,
        phone,
        "image/png",
        &picture(6, 3, image::ImageFormat::Png),
        true,
    )
    .await;
    for (value, marker) in [
        (&incomplete, "<incomplete>"),
        (&expired, "<expired>"),
        (&pdf, "<pdf>"),
        (&plain, "<plain>"),
        (&first, "<photo-1>"),
        (&second, "<photo-2>"),
        (&clarification, "<clarification-photo>"),
        (&review_photo, "<review-photo>"),
    ] {
        replacements.push((value.clone(), marker.into()));
    }
    for (name, attachments, code) in [
        (
            "refused-unknown",
            json!([{"attachment_id":"att_ffffffffffffffff","filename":"unknown.png"}]),
            "attachment_unknown",
        ),
        (
            "refused-incomplete",
            json!([{"attachment_id":incomplete,"filename":"incomplete.png"}]),
            "attachment_incomplete",
        ),
        (
            "refused-expired",
            json!([{"attachment_id":expired,"filename":"expired.jpg"}]),
            "attachment_expired",
        ),
        (
            "refused-pdf",
            json!([{"attachment_id":pdf,"filename":"photo.pdf"}]),
            "attachment_not_image",
        ),
        (
            "refused-other-mime",
            json!([{"attachment_id":plain,"filename":"plain.txt"}]),
            "attachment_not_image",
        ),
        (
            "refused-too-many",
            json!((0..5)
                .map(|_| json!({"attachment_id":first,"filename":"one.png"}))
                .collect::<Vec<_>>()),
            "invalid_request",
        ),
    ] {
        let params = json!({"requestID":id,"answer":"Here are the photos.","answeredAt":2000,"attachments":attachments});
        let before = (
            count(&state.store, "artifact"),
            count(&state.store, "inbox_item"),
            count(&state.store, "ask_photo_response"),
        );
        let reply = wire(&mut module, phone, "ask.persist_answer", &params).await;
        assert_eq!(reply["code"], code, "{name}: {reply}");
        assert_eq!(
            before,
            (
                count(&state.store, "artifact"),
                count(&state.store, "inbox_item"),
                count(&state.store, "ask_photo_response")
            )
        );
        assert!(state.store.get(&id).unwrap().unwrap().answered_at.is_none());
        samples.insert(
            format!("{name}.json"),
            json!({"request":{"method":"ask.persist_answer","params":params},"reply":reply}),
        );
    }
    let clarify = json!({"requestID":id,"requestText":"Which part of this photo?","atMs":1500,"attachments":[{"attachment_id":clarification,"filename":"detail.png"}]});
    let reply = wire(&mut module, phone, "ask.request_clarification", &clarify).await;
    assert!(
        reply["result"]["thread"][0]["attachments"][0]["artifactId"].is_string(),
        "{reply}"
    );
    assert_dimensions(&reply["result"]["thread"][0]["attachments"][0], 9, 4);
    assert_eq!(
        wire(&mut module, phone, "ask.request_clarification", &clarify).await,
        reply
    );
    samples.insert(
        "clarification-one-photo.json".into(),
        json!({"request":{"method":"ask.request_clarification","params":clarify},"reply":reply}),
    );
    let answer = json!({"requestID":id,"answer":"Here are the photos.","answeredAt":2000,"attachments":[{"attachment_id":first,"filename":"first.png"},{"attachment_id":second,"filename":"second.jpg"}]});
    let before = count(&state.store, "artifact");
    state.store.with_board_write_for_test(|conn|conn.execute_batch("CREATE TRIGGER refuse_photo_notice BEFORE INSERT ON inbox_item WHEN NEW.family='user_answer' BEGIN SELECT RAISE(ABORT,'injected notice failure'); END;")).unwrap();
    let failed = wire(&mut module, phone, "ask.persist_answer", &answer).await;
    assert!(failed.get("code").is_some(), "{failed}");
    assert_eq!(count(&state.store, "artifact"), before);
    assert!(state.store.get(&id).unwrap().unwrap().answered_at.is_none());
    assert!(state.store.attachment_upload(&first).unwrap().is_some());
    state
        .store
        .with_board_write_for_test(|conn| conn.execute_batch("DROP TRIGGER refuse_photo_notice"))
        .unwrap();
    let reply = wire(&mut module, phone, "ask.persist_answer", &answer).await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    assert_eq!(
        reply["result"]["request"]["answerAttachments"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_dimensions(&reply["result"]["request"]["answerAttachments"][0], 8, 5);
    assert_dimensions(&reply["result"]["request"]["answerAttachments"][1], 7, 12);
    let artifact_count = count(&state.store, "artifact");
    assert_eq!(
        wire(&mut module, phone, "ask.persist_answer", &answer).await,
        reply
    );
    assert_eq!(count(&state.store, "artifact"), artifact_count);
    samples.insert(
        "answer-two-photos.json".into(),
        json!({"request":{"method":"ask.persist_answer","params":answer},"reply":reply}),
    );
    let params = json!({"requestID":id});
    let read = wire(&mut module, phone, "ask.get", &params).await;
    assert_eq!(
        read["result"]["thread"][0]["attachments"][0]["title"],
        "detail.png"
    );
    assert_dimensions(&read["result"]["thread"][0]["attachments"][0], 9, 4);
    assert_dimensions(&read["result"]["answerAttachments"][0], 8, 5);
    assert_dimensions(&read["result"]["answerAttachments"][1], 7, 12);
    for (index, part) in read["result"]["attachments"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        replacements.push((
            part["artifactId"].as_str().unwrap().into(),
            format!("<artifact-{}>", index + 1),
        ));
    }
    samples.insert(
        "ask-read-both.json".into(),
        json!({"request":{"method":"ask.get","params":params},"reply":read}),
    );
    let head = match state
        .store
        .resolve_live_agent_id_by_session_id(&route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("head did not resolve: {other:?}"),
    };
    use prefrontal_core_store::policy_domain::ParkPolicyAskInput;
    let parked = state
        .store
        .park_policy_ask(&ParkPolicyAskInput {
            domain: "approval".into(),
            gate_id: "photo-vector".into(),
            subject_agent_id: head.clone(),
            subject_session_id: route.session.clone(),
            project_root: "/fixture".into(),
            action_summary: "Allow the policy action?".into(),
            asked_at_ms: 1000,
        })
        .unwrap();
    let policy = parked.request_id;
    replacements.push((policy.clone(), "<policy-ask>".into()));
    use prefrontal_core_store::reviews::{CreateReviewInput, ReviewParty};
    let review = "ask_rv_photo_vector";
    crate::file_review_request(
        &state.store,
        &route.route_origin_path,
        None,
        prefrontal_core_module::reviews::tool::PreparedRequest {
            review: CreateReviewInput {
                review_id: Some("rv_photo_vector".into()),
                agent_id: head.clone(),
                opened_by: ReviewParty::agent(&head),
                subject_kind: "file".into(),
                subject: json!({"kind":"file","path":"/fixture/review.txt"}),
                file_computer: Some("test-machine".into()),
                file_path: Some("/fixture/review.txt".into()),
                attachment_source: None,
                version: "fixture".into(),
                snapshot: None,
                notes: vec![],
                send: None,
                ask_request_id: Some(review.into()),
                notify_agent: false,
                now: 1000,
            },
            ask_params: json!({
                "requestID":review,
                "recipientKind":"user",
                "askerSessionID":route.session,
                "question":"Is the reviewed file ready to approve?",
                "options":[{"label":"approve"},{"label":"revise"}],
                "defaultDecision":"revise",
                "__ask_head_agent_id":head,
                "askedAt":1000,
            }),
        },
    )
    .unwrap();
    replacements.push((review.into(), "<review-ask>".into()));
    for (name, request_id, supported) in [
        ("read-review-ask", review, true),
        ("read-parked-policy-ask", policy.as_str(), false),
    ] {
        let params = json!({"requestID":request_id});
        let read = wire(&mut module, phone, "ask.get", &params).await;
        assert_eq!(read["result"]["answerPhotos"], supported, "{name}: {read}");
        samples.insert(
            format!("{name}.json"),
            json!({"request":{"method":"ask.get","params":params},"reply":read}),
        );
    }
    let params = json!({"requestID":policy,"answer":"allow","attachments":[{"attachment_id":first,"filename":"first.png"}]});
    let reply = wire(&mut module, phone, "ask.persist_answer", &params).await;
    assert_eq!(
        reply["code"], "attachments_not_supported_for_ask",
        "{reply}"
    );
    samples.insert(
        "refused-policy.json".into(),
        json!({"request":{"method":"ask.persist_answer","params":params},"reply":reply}),
    );
    let verdict = json!({"requestID":review,"answer":"revise","answeredAt":3000,
        "reviewRound":{"notes":[{"clientNoteId":"c1","kind":"comment","text":"The photo shows the wrong margin."}]},
        "attachments":[{"attachment_id":review_photo,"filename":"margin.png"}]});
    let reply = wire(&mut module, phone, "ask.persist_answer", &verdict).await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    assert_eq!(reply["result"]["review"], "rv_photo_vector", "{reply}");
    assert_dimensions(&reply["result"]["request"]["answerAttachments"][0], 6, 3);
    assert_eq!(
        reply["result"]["request"]["reviews"],
        json!([{
            "id":"rv_photo_vector", "openNotes":1, "agentReplies":0, "lastRoundAtMs":1000
        }])
    );
    assert_eq!(
        reply["result"]["clientNoteIds"],
        json!({"c1":"n1"}),
        "{reply}"
    );
    let artifact = reply["result"]["request"]["answerAttachments"][0]["artifactId"]
        .as_str()
        .unwrap();
    replacements.push((artifact.into(), "<review-artifact>".into()));
    samples.insert(
        "review-verdict-photo.json".into(),
        json!({"request":{"method":"ask.persist_answer","params":verdict},"reply":reply}),
    );
    runner_samples(
        &state.store,
        &route.session,
        &id,
        &mut samples,
        &mut replacements,
    )
    .await;
    let caller = prefrontal_core_module::artifacts_v2::owner_from_session(
        &state.store,
        Some(&route.session),
    )
    .unwrap();
    let path = route.route_origin_path.join("source.txt");
    std::fs::write(&path, b"Stored attachment bytes\n").unwrap();
    let path = std::fs::canonicalize(path).unwrap();
    let bytes = std::fs::read(&path).unwrap();
    let file_params = json!({"kind":"file", "title":"source.txt", "mime":"text/plain", "bytes_b64":base64::engine::general_purpose::STANDARD.encode(bytes)});
    let from_path = prefrontal_core_module::artifacts_v2::create_from_read_path(
        file_params.clone(),
        &state.store,
        &caller,
        &path,
    )
    .unwrap();
    let from_bytes =
        prefrontal_core_module::artifacts_v2::create_artifact(file_params, &state.store, &caller)
            .unwrap();
    let link = prefrontal_core_module::artifacts_v2::create_artifact(json!({"kind":"link", "title":"reference", "mime":"text/uri-list", "url":"https://example.test/reference"}), &state.store, &caller).unwrap();
    replacements.push((
        serde_json::to_string(&path).unwrap(),
        r#""/fixture/attached/source.txt""#.into(),
    ));
    for (index, artifact) in [&from_path, &from_bytes, &link].into_iter().enumerate() {
        replacements.push((
            artifact["artifact_id"].as_str().unwrap().into(),
            format!("<source-artifact-{index}>"),
        ));
    }
    for (name, artifacts) in [
        (
            "ask-read-source-file",
            vec![from_path["artifact_id"].as_str().unwrap().to_string()],
        ),
        (
            "ask-read-bytes-and-link",
            vec![
                from_bytes["artifact_id"].as_str().unwrap().to_string(),
                link["artifact_id"].as_str().unwrap().to_string(),
            ],
        ),
    ] {
        let ask = record_ask(&state.store, &route.session, &[], &artifacts);
        state
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET asked_at=1000 WHERE request_id=?1",
                    [&ask],
                )
            })
            .unwrap();
        replacements.push((ask.clone(), format!("<{name}>")));
        let params = json!({"requestID":ask});
        let read = wire(&mut module, phone, "ask.get", &params).await;
        let pointers = read["result"]["attachments"].as_array().unwrap();
        pointers.iter().for_each(assert_no_dimensions);
        if name == "ask-read-source-file" {
            assert_eq!(pointers[0]["sourcePath"], path.to_str().unwrap());
        } else {
            assert!(pointers
                .iter()
                .all(|pointer| pointer.get("sourcePath").is_none()));
        }
        samples.insert(
            format!("{name}.json"),
            json!({"request":{"method":"ask.get","params":params},"reply":read}),
        );
    }

    let screenshot = picture(11, 6, image::ImageFormat::Png);
    let broken = &screenshot[..16];
    let mut enormous = picture(1, 1, image::ImageFormat::Png);
    // Replace the PNG header and checksum to declare 2^31 - 1 by 1 pixels.
    enormous[16..33].copy_from_slice(b"\x7f\xff\xff\xff\0\0\0\x01\x08\x02\0\0\0\x2f\x54\xa4\x8a");
    let create_file = |title: &str, bytes: &[u8]| {
        prefrontal_core_module::artifacts_v2::create_artifact(
            json!({"kind":"file", "title":title, "mime":"image/png",
                   "bytes_b64":base64::engine::general_purpose::STANDARD.encode(bytes)}),
            &state.store,
            &caller,
        )
        .unwrap()["artifact_id"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let picture_id = create_file("screen.png", &screenshot);
    let broken_id = create_file("broken.png", broken);
    let enormous_id = create_file("enormous.png", &enormous);
    let picture_ask = record_ask(
        &state.store,
        &route.session,
        &[],
        &[picture_id.clone(), broken_id.clone(), enormous_id.clone()],
    );
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE ask_requests SET asked_at=1000 WHERE request_id=?1",
                [&picture_ask],
            )
        })
        .unwrap();
    let params = json!({"requestID":picture_ask});
    let read = wire(&mut module, phone, "ask.get", &params).await;
    let attached = &read["result"]["attachments"];
    assert_eq!(attached[0]["artifactId"], picture_id);
    assert_dimensions(&attached[0], 11, 6);
    assert_eq!(attached[1]["artifactId"], broken_id);
    assert_eq!(attached[1]["byteCount"], broken.len());
    assert_no_dimensions(&attached[1]);
    assert_eq!(attached[2]["artifactId"], enormous_id);
    assert_no_dimensions(&attached[2]);
    let list = wire(&mut module, phone, "ask.list_pending_for_user", &json!({})).await;
    let listed = list["result"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["requestID"] == picture_ask)
        .unwrap();
    assert_eq!(&listed["attachments"], attached);
    replacements.extend([
        (picture_ask, "<ask-with-pictures>".into()),
        (picture_id, "<attached-picture>".into()),
        (broken_id, "<attached-broken-picture>".into()),
        (enormous_id, "<attached-oversized-picture>".into()),
    ]);
    samples.insert(
        "ask-read-pictures.json".into(),
        json!({"request":{"method":"ask.get","params":params},"reply":read}),
    );

    let ask = record_ask(&state.store, &route.session, &[], &[]);
    let artifact = from_path["artifact_id"].as_str().unwrap().to_string();
    state
        .store
        .append_ask_context_with_artifacts(
            &ask,
            "Here is the migration plan.",
            &[],
            std::slice::from_ref(&artifact),
            262_144,
            1500,
        )
        .unwrap();
    let params = json!({"requestID":ask,"requestText":"Which tables does it touch?","atMs":2000});
    let reply = wire(&mut module, phone, "ask.request_clarification", &params).await;
    let read = wire(&mut module, phone, "ask.get", &json!({"requestID":ask})).await;
    let read_thread = &read["result"]["thread"];
    assert_eq!(read_thread[0]["who"], "agent");
    assert_eq!(read_thread[0]["attachments"][0]["artifactId"], artifact);
    assert_eq!(read_thread[1]["who"], "user");
    assert_eq!(&reply["result"]["thread"], read_thread);
    replacements.push((ask, "<ask-with-agent-file>".into()));
    samples.insert(
        "clarification-after-agent-file.json".into(),
        json!({"request":{"method":"ask.request_clarification","params":params},"reply":reply}),
    );
    finish(samples, replacements);
    module.shutdown().await;
}

fn finish(samples: BTreeMap<String, Value>, mut replacements: Vec<(String, String)>) {
    replacements.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
    let root = std::env::var_os("ASK_ATTACHMENT_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/ask-attachments-v1")
        });
    let update = std::env::var_os("UPDATE_ASK_ATTACHMENT_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in samples {
        let mut bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        for (from, to) in &replacements {
            bytes = bytes.replace(from, to);
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        if update {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(&name)).unwrap_or_default(),
            bytes,
            "sample drifted: {name}"
        );
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
}

#[derive(Default)]
struct PhotoSampleSender {
    uploads: std::sync::Mutex<Vec<cortexkit_role_llm_runner::attachments::UploadBeginRequest>>,
    sent: tokio::sync::Notify,
    request: std::sync::Mutex<Option<Value>>,
}

#[async_trait::async_trait]
impl prefrontal_core_module::inbox::runner_head::RunnerHeadSender for PhotoSampleSender {
    // The recorded runner accepts uploads, so photos travel as upload parts.
    async fn supports_attachments(&self, _: &str) -> Result<bool, subc_protocol::ErrorBody> {
        Ok(true)
    }

    async fn send(&self, _: &str, request: Value) -> Result<Value, subc_protocol::ErrorBody> {
        // Record the bytes the runner receives: the production sender projects
        // the request (dropping core's internal delivery marker) before sending.
        // This runner declares no optional groups, so nothing is added.
        let mut request =
            prefrontal_core_module::runner_head::core_send_request(request, &json!({}));
        // The alternate projection and the reserved marks snapshot are journal
        // metadata; the production send path (`project_send`) removes both
        // before the runner sees the request.
        let object = request.as_object_mut().unwrap();
        object.remove("core_message_marks_alternate");
        object.remove("_core_inbox_message_marks");
        *self.request.lock().unwrap() = Some(request);
        self.sent.notify_one();
        Ok(json!({"state":"pending"}))
    }
    async fn upload(
        &self,
        _: &str,
        method: &str,
        request: Value,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        use cortexkit_role_llm_runner::{attachments::*, ops};
        Ok(match method {
            ops::SESSION_UPLOAD_BEGIN => {
                let req: UploadBeginRequest = serde_json::from_value(request).unwrap();
                req.check().unwrap();
                let mut uploads = self.uploads.lock().unwrap();
                uploads.push(req);
                serde_json::to_value(UploadBeginReply::new(format!("upload-{}", uploads.len())))
                    .unwrap()
            }
            ops::SESSION_UPLOAD_APPEND => {
                let req: UploadAppendRequest = serde_json::from_value(request).unwrap();
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(req.data)
                    .unwrap();
                check_chunk_size(bytes.len()).unwrap();
                serde_json::to_value(UploadAppendReply::new(req.offset + bytes.len() as u64))
                    .unwrap()
            }
            ops::SESSION_UPLOAD_COMMIT => {
                let req: UploadCommitRequest = serde_json::from_value(request).unwrap();
                let n = req
                    .upload_id
                    .strip_prefix("upload-")
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
                let uploads = self.uploads.lock().unwrap();
                let meta = &uploads[n - 1];
                serde_json::to_value(UploadCommitReply::new(
                    states::COMMITTED,
                    &meta.sha256,
                    &meta.mime,
                    meta.bytes,
                ))
                .unwrap()
            }
            _ => panic!("unexpected sample upload operation {method}"),
        })
    }
}

async fn runner_samples(
    store: &SharedStore,
    session: &str,
    id: &str,
    samples: &mut BTreeMap<String, Value>,
    replacements: &mut Vec<(String, String)>,
) {
    use prefrontal_core_module::inbox::{
        family_a::CoreTemplates,
        render::{render_item, RenderMode},
        runner_head::RunnerHeadAdapter,
        scheduler::InboxAdapter,
    };
    use prefrontal_core_store::{inbox::*, runner_head::RunnerHeadBinding};
    let item_id:String=store.with_board_write_for_test(|conn|conn.query_row("SELECT item_id FROM inbox_item WHERE family='user_answer' AND json_extract(source_json,'$.key')=?1",[id],|row|row.get(0))).unwrap();
    let item = store.inbox_get(&item_id).unwrap().unwrap();
    let InboxTarget::Head(agent) = &item.target else {
        panic!("ask must target a head")
    };
    replacements.push((agent.clone(), "<asking-agent>".into()));
    store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: agent.clone(),
                runner_module: "fixture-runner".into(),
                harness: "opencode".into(),
                native_session: session.into(),
                project_root: "/fixture".into(),
                model: json!({"provider":"fixture","id":"vision-model"}),
                plan: json!({"identity":"photos-plan"}),
                plan_identity: "photos-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            2001,
        )
        .unwrap();
    assert!(store
        .mark_runner_head_adopted(agent, "photos-plan", 2001)
        .unwrap());
    let epoch = store
        .inbox_target_residence(&item.target)
        .unwrap()
        .unwrap()
        .epoch;
    let ClaimReply::Claimed(claim) = store
        .inbox_claim(&InboxClaim {
            target: item.target.clone(),
            candidate_ids: vec![item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: epoch,
            observation: ActivityObservation {
                boot_id: "fixture".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: 2002,
        })
        .unwrap()
    else {
        panic!("photo notice not claimable")
    };
    let prompt = render_item(
        &item,
        None,
        RenderMode::Idle,
        &CoreTemplates::new(store.clone()),
    )
    .unwrap();
    samples.insert(
        "runner-notice-text.json".into(),
        json!({"family":"user_answer","text":prompt}),
    );
    let sender = Arc::new(PhotoSampleSender::default());
    let adapter = RunnerHeadAdapter::new(store.clone(), sender.clone());
    let request = adapter.wire_request_for_items(&claim.attempt, prompt.as_bytes(), &claim.items);
    let attempt = &claim.attempt.attempt_id;
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: attempt.clone(),
                members: vec![RenderedMember {
                    item_id,
                    kept: true,
                    render_failed: false,
                    counted_only: false
                }],
                bytes: prompt.as_bytes().to_vec(),
                bytes_hash: format!("{:x}", Sha256::digest(prompt.as_bytes())),
                wire_request: request,
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: 2003
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(store.inbox_mark_sending(attempt, 2004).unwrap());
    let attempt = store.inbox_attempt(attempt).unwrap().unwrap();
    replacements.push((attempt.send_id.clone(), "<send>".into()));
    adapter.send(&attempt);
    tokio::time::timeout(std::time::Duration::from_secs(5), sender.sent.notified())
        .await
        .unwrap();
    let request = sender.request.lock().unwrap().clone().unwrap();
    assert_eq!(
        request["content"],
        json!([{"type":"upload","upload_id":"upload-1"},{"type":"upload","upload_id":"upload-2"}])
    );
    samples.insert(
        "runner-send-content.json".into(),
        json!({"method":"session.send","params":request}),
    );
}

#[tokio::test]
async fn ask_photos_form_and_specialized_branch_refusals() {
    use prefrontal_core::ask::form::{AskForm, FormQuestion, FormRound};
    use prefrontal_core_store::policy_domain::ParkPolicyAskInput;
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1062, "fed-phone:form-photos").await;
    let id = record_ask(&state.store, &route.session, &[], &[]);
    state
        .store
        .set_ask_form_for_tests(
            &id,
            &AskForm {
                title: "Photo form".into(),
                revision: 1,
                round: 1,
                rounds: vec![FormRound {
                    round: 1,
                    answers: None,
                    questions: vec![FormQuestion(
                        json!({"id":"note","kind":"text","title":"Describe it","recommended":""}),
                    )],
                }],
            },
        )
        .unwrap();
    let photo = upload(&mut module, phone, "image/gif", b"GIF89a form", true).await;
    let before = count(&state.store, "artifact");
    let invalid = json!({"requestID":id,"answers":{"note":42},"expectedRevision":1,"attachments":[{"attachment_id":photo,"filename":"form.gif"}]});
    let refused = wire(&mut module, phone, "ask.persist_answer", &invalid).await;
    assert!(
        refused.get("code").is_some() || refused["result"]["ok"] == false,
        "{refused}"
    );
    assert_eq!(count(&state.store, "artifact"), before);
    assert!(state.store.attachment_upload(&photo).unwrap().is_some());
    let params = json!({"requestID":id,"answers":{"note":"A GIF"},"expectedRevision":1,"attachments":[{"attachment_id":photo,"filename":"form.gif"}]});
    let reply = wire(&mut module, phone, "ask.persist_answer", &params).await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    assert_eq!(
        reply["result"]["request"]["answerAttachments"][0]["title"],
        "form.gif"
    );
    assert_eq!(
        wire(&mut module, phone, "ask.persist_answer", &params).await,
        reply
    );
    let agent = match state
        .store
        .resolve_live_agent_id_by_session_id(&route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("head did not resolve: {other:?}"),
    };
    let parked = state
        .store
        .park_policy_ask(&ParkPolicyAskInput {
            domain: "approval".into(),
            gate_id: "photo-test".into(),
            subject_agent_id: agent,
            subject_session_id: route.session.clone(),
            project_root: "/fixture".into(),
            action_summary: "Allow?".into(),
            asked_at_ms: 1000,
        })
        .unwrap();
    let policy = parked.request_id;
    // Permission answers still refuse photos; review verdicts carry them.
    for params in [
        json!({"requestID":policy,"answer":"allow","attachments":[{"attachment_id":photo,"filename":"form.gif"}]}),
    ] {
        let before = (
            count(&state.store, "artifact"),
            count(&state.store, "inbox_item"),
        );
        let reply = wire(&mut module, phone, "ask.persist_answer", &params).await;
        assert_eq!(
            reply["code"], "attachments_not_supported_for_ask",
            "{reply}"
        );
        assert!(reply["message"]
            .as_str()
            .unwrap()
            .contains("can't carry photos"));
        assert_eq!(
            before,
            (
                count(&state.store, "artifact"),
                count(&state.store, "inbox_item")
            )
        );
    }
    module.shutdown().await;
}

#[tokio::test]
async fn ask_photos_storage_answer_links_and_notice_commit_in_one_transaction() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1063, "fed-phone:atomic-photos").await;
    let id = record_ask(&state.store, &route.session, &[], &[]);
    let photo = upload(&mut module, phone, "image/png", b"atomic photo", true).await;
    let params = json!({"requestID":id,"answer":"Photo answer","attachments":[{"attachment_id":photo,"filename":"atomic.png"}]});
    let before = (
        count(&state.store, "artifact"),
        count(&state.store, "ask_artifact"),
        count(&state.store, "inbox_item"),
    );
    state.store.with_board_write_for_test(|conn|conn.execute_batch("CREATE TRIGGER fail_photo_notice BEFORE INSERT ON inbox_item WHEN NEW.family IN ('user_answer','user_clarification') BEGIN SELECT RAISE(ABORT,'injected notice failure'); END;")).unwrap();
    let reply = wire(&mut module, phone, "ask.persist_answer", &params).await;
    assert!(reply.get("code").is_some(), "{reply}");
    assert_eq!(
        before,
        (
            count(&state.store, "artifact"),
            count(&state.store, "ask_artifact"),
            count(&state.store, "inbox_item")
        )
    );
    assert!(state.store.get(&id).unwrap().unwrap().answer.is_none());
    assert!(state.store.attachment_upload(&photo).unwrap().is_some());
    let clarify = wire(&mut module,phone,"ask.request_clarification",&json!({"requestID":id,"requestText":"Show this?","attachments":[{"attachment_id":photo,"filename":"atomic.png"}]})).await;
    assert!(clarify.get("code").is_some(), "{clarify}");
    assert_eq!(
        before,
        (
            count(&state.store, "artifact"),
            count(&state.store, "ask_artifact"),
            count(&state.store, "inbox_item")
        )
    );
    let ask = state.store.get(&id).unwrap().unwrap();
    assert!(state
        .store
        .ask_wire_projection(&ask)
        .unwrap()
        .get("thread")
        .is_none());
    state
        .store
        .with_board_write_for_test(|conn| conn.execute_batch("DROP TRIGGER fail_photo_notice"))
        .unwrap();
    let reply = wire(&mut module, phone, "ask.persist_answer", &params).await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    let artifact = reply["result"]["request"]["answerAttachments"][0]["artifactId"]
        .as_str()
        .unwrap();
    assert!(state.store.artifact(artifact).unwrap().unwrap().sealed);
    assert_eq!(count(&state.store, "artifact"), before.0 + 1);
    let notice_parts:Value=state.store.with_board_write_for_test(|conn|conn.query_row("SELECT source_json FROM inbox_item WHERE family='user_answer' AND json_extract(source_json,'$.key')=?1",[id],|row|row.get::<_,String>(0))).map(|value|serde_json::from_str(&value).unwrap()).unwrap();
    assert_eq!(notice_parts["file_parts"][0]["artifact_id"], artifact);
    assert_eq!(notice_parts["file_parts"][0]["attachment_id"], photo);
    module.shutdown().await;
}

#[tokio::test]
async fn ask_photos_retry_returns_first_result_without_adopting_twice() {
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1064, "fed-phone:retry-photos").await;
    let id = record_ask(&state.store, &route.session, &[], &[]);
    let photo = upload(&mut module, phone, "image/jpeg", b"retry photo", true).await;
    let params = json!({"requestID":id,"answer":"Keep this exact answer","answers":null,"attachments":[{"attachment_id":photo,"filename":"retry.jpg"}]});
    let first = wire(&mut module, phone, "ask.persist_answer", &params).await;
    assert_eq!(first["result"]["ok"], true, "{first}");
    let before = (
        count(&state.store, "artifact"),
        count(&state.store, "inbox_item"),
    );
    assert_eq!(
        wire(&mut module, phone, "ask.persist_answer", &params).await,
        first
    );
    assert_eq!(
        before,
        (
            count(&state.store, "artifact"),
            count(&state.store, "inbox_item")
        )
    );
    assert!(state.store.attachment_upload(&photo).unwrap().is_none());
    let noted = record_ask(&state.store, &route.session, &[], &[]);
    let noted_params = json!({"answer":"Keep the owner-loop outcome"});
    let (reply, reused) = state
        .store
        .write_ask_photo_response(
            &noted,
            "answer",
            "noted-response",
            &noted_params,
            &[],
            2000,
            None,
            None,
            Some("recorded outcome"),
            None,
        )
        .unwrap();
    assert!(!reused);
    assert_eq!(reply["ownerLoopOutcome"], "recorded outcome");
    let (retried, reused) = state
        .store
        .write_ask_photo_response(
            &noted,
            "answer",
            "noted-response",
            &noted_params,
            &[],
            3000,
            None,
            None,
            None,
            None,
        )
        .unwrap();
    assert!(reused);
    assert_eq!(reply, retried);
    module.shutdown().await;
}

/// File a review-request ask about a file, the way the review tool does.
fn file_review_ask(
    store: &SharedStore,
    root: &std::path::Path,
    session: &str,
    review_id: &str,
    ask_id: &str,
) {
    use prefrontal_core_store::reviews::{CreateReviewInput, ReviewParty};
    let head = match store.resolve_live_agent_id_by_session_id(session).unwrap() {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("head did not resolve: {other:?}"),
    };
    crate::file_review_request(
        store,
        root,
        None,
        prefrontal_core_module::reviews::tool::PreparedRequest {
            review: CreateReviewInput {
                review_id: Some(review_id.into()),
                agent_id: head.clone(),
                opened_by: ReviewParty::agent(&head),
                subject_kind: "file".into(),
                subject: json!({"kind":"file","path":"/fixture/review.txt"}),
                file_computer: Some("test-machine".into()),
                file_path: Some("/fixture/review.txt".into()),
                attachment_source: None,
                version: "fixture".into(),
                snapshot: None,
                notes: vec![],
                send: None,
                ask_request_id: Some(ask_id.into()),
                notify_agent: false,
                now: 1000,
            },
            ask_params: json!({
                "requestID":ask_id,
                "recipientKind":"user",
                "askerSessionID":session,
                "question":"Is the reviewed file ready to approve?",
                "options":[{"label":"approve"},{"label":"revise"}],
                "defaultDecision":"revise",
                "__ask_head_agent_id":head,
                "askedAt":1000,
            }),
        },
    )
    .unwrap();
}

#[tokio::test]
async fn review_verdict_photos_commit_with_the_round_or_not_at_all() {
    use prefrontal_core_module::inbox::{
        family_a::CoreTemplates,
        render::{render_item, RenderMode},
    };
    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1066, "fed-phone:review-verdict-photos").await;
    let ask = "ask_rv_verdict_photos";
    let review = "rv_verdict_photos";
    file_review_ask(
        &state.store,
        &route.route_origin_path,
        &route.session,
        review,
        ask,
    );
    let totals = || {
        [
            "artifact",
            "ask_artifact",
            "inbox_item",
            "review_round",
            "review_note",
            "ask_photo_response",
        ]
        .map(|table| count(&state.store, table))
    };

    // A question back on a review ask takes photos, as it did before.
    let detail = upload(
        &mut module,
        phone,
        "image/webp",
        b"RIFF review clarification",
        true,
    )
    .await;
    let clarify = wire(&mut module, phone, "ask.request_clarification", &json!({"requestID":ask,"requestText":"Which margin?","attachments":[{"attachment_id":detail,"filename":"which.webp"}]})).await;
    assert!(
        clarify["result"]["thread"][0]["attachments"][0]["artifactId"].is_string(),
        "{clarify}"
    );
    let wordless = upload(&mut module, phone, "image/webp", b"RIFF alone", true).await;
    let alone = wire(&mut module, phone, "ask.request_clarification", &json!({"requestID":ask,"requestText":"","attachments":[{"attachment_id":wordless,"filename":"alone.webp"}]})).await;
    let entry = &alone["result"]["thread"][1];
    assert_eq!(entry["text"], "", "{alone}");
    assert!(entry["attachments"][0]["artifactId"].is_string(), "{alone}");
    let empty = wire(
        &mut module,
        phone,
        "ask.request_clarification",
        &json!({"requestID":ask,"requestText":" "}),
    )
    .await;
    assert_eq!(empty["code"], "invalid_request", "{empty}");

    let photo = upload(
        &mut module,
        phone,
        "image/png",
        b"\x89PNG verdict photo",
        true,
    )
    .await;
    let start = totals();
    let unanswered = |store: &SharedStore| store.get(ask).unwrap().unwrap().answered_at.is_none();

    // An over-cap note is refused before any upload is adopted.
    let over_cap = json!({"requestID":ask,"answer":"revise",
        "reviewRound":{"notes":[{"kind":"comment","text":"x".repeat(8 * 1024 + 1)}]},
        "attachments":[{"attachment_id":photo,"filename":"margin.png"}]});
    let refused = wire(&mut module, phone, "ask.persist_answer", &over_cap).await;
    assert_eq!(refused["code"], "too_large", "{refused}");
    assert_eq!(totals(), start);
    assert!(unanswered(&state.store));
    assert!(state.store.attachment_upload(&photo).unwrap().is_some());

    // A failure while writing the round rolls back the answer and the adoption.
    let verdict = json!({"requestID":ask,"answer":"revise","answeredAt":3000,
        "reviewRound":{"notes":[{"clientNoteId":"c1","kind":"comment","text":"The margin is too wide."}]},
        "attachments":[{"attachment_id":photo,"filename":"margin.png"}]});
    state.store.with_board_write_for_test(|conn|conn.execute_batch("CREATE TRIGGER fail_verdict_round BEFORE INSERT ON review_note BEGIN SELECT RAISE(ABORT,'injected round failure'); END;")).unwrap();
    let failed = wire(&mut module, phone, "ask.persist_answer", &verdict).await;
    assert!(failed.get("code").is_some(), "{failed}");
    assert_eq!(totals(), start);
    assert!(unanswered(&state.store));
    assert!(state.store.attachment_upload(&photo).unwrap().is_some());
    state
        .store
        .with_board_write_for_test(|conn| conn.execute_batch("DROP TRIGGER fail_verdict_round"))
        .unwrap();

    // The verdict, its round and its photo commit together.
    let reply = wire(&mut module, phone, "ask.persist_answer", &verdict).await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");
    assert_eq!(reply["result"]["review"], review, "{reply}");
    assert_eq!(reply["result"]["reviewRound"], 2, "{reply}");
    assert_eq!(
        reply["result"]["clientNoteIds"],
        json!({"c1":"n1"}),
        "{reply}"
    );
    assert_eq!(reply["result"]["request"]["answer"], "revise", "{reply}");
    let pointers = reply["result"]["request"]["answerAttachments"]
        .as_array()
        .unwrap();
    assert_eq!(pointers.len(), 1, "{reply}");
    assert_eq!(pointers[0]["title"], "margin.png");
    let artifact = pointers[0]["artifactId"].as_str().unwrap().to_string();
    let [artifacts, links, notices, rounds, notes, receipts] = start;
    assert_eq!(
        totals(),
        [
            artifacts + 1,
            links + 1,
            notices + 1,
            rounds + 1,
            notes + 1,
            receipts + 1
        ]
    );
    assert!(state.store.attachment_upload(&photo).unwrap().is_none());
    let stored = state.store.review_get(review).unwrap().unwrap();
    assert_eq!(stored.answer_round, Some(2));
    assert!(stored
        .notes
        .iter()
        .any(|note| note.round == 2 && note.client_note_id.as_deref() == Some("c1")));

    // The reviewing agent's answer notice carries the photo and the verdict.
    let item_id: String = state.store.with_board_write_for_test(|conn| conn.query_row("SELECT item_id FROM inbox_item WHERE family='user_answer' AND json_extract(source_json,'$.key')=?1", [ask], |row| row.get(0))).unwrap();
    let item = state.store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(item.source["file_parts"][0]["artifact_id"], artifact);
    assert_eq!(item.source["file_parts"][0]["attachment_id"], photo);
    assert_eq!(item.source["review_answer"]["review"], review);
    let text = render_item(
        &item,
        None,
        RenderMode::Idle,
        &CoreTemplates::new(state.store.clone()),
    )
    .unwrap();
    assert!(text.contains("Verdict: revise."), "{text}");
    assert!(text.contains("The margin is too wide."), "{text}");
    assert!(
        text.contains(&format!(
            "Photo 1 of 1, attached to the user's answer on {ask}."
        )),
        "{text}"
    );

    // Resending the same verdict returns the first reply and writes nothing.
    let after = totals();
    assert_eq!(
        wire(&mut module, phone, "ask.persist_answer", &verdict).await,
        reply
    );
    assert_eq!(totals(), after);
    module.shutdown().await;
}
