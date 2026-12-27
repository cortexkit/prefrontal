use super::*;
use prefrontal_core::manager::store::ManagerTaskStore as _;
use prefrontal_core_module::artifacts_v2::{self, ArtifactCaller};

fn owner_op(v: &Vectors, method: &str, params: Value) -> Value {
    crate::management_request::store::call(
        crate::operations::Op::from_name(method).unwrap(),
        params,
        &v.state.store,
        crate::management_request::store::StoreContext {
            route_project_root: Some(&v.head_route.route_origin_path),
            principal: Some(&v.head_route.session),
            route_binding: (v.head_route.binding_snapshot()).as_ref(),
            ..Default::default()
        },
    )
    .unwrap()
}

fn file(v: &Vectors, path: &Path, title: &str) -> String {
    use base64::Engine;
    let bytes = std::fs::read(path).unwrap();
    let created = artifacts_v2::create_from_read_path(json!({"kind": "file", "title": title,
        "mime": "text/markdown", "bytes_b64": base64::engine::general_purpose::STANDARD.encode(bytes)}),
        &v.state.store, &ArtifactCaller { agent_id: v.head(), project_id: v.head_route.caller_project_from_stamp_or_unstamped_route().project_id.map(str::to_string) }, path).unwrap();
    created["artifact_id"].as_str().unwrap().to_string()
}

fn append(v: &Vectors, ask: &str) -> Value {
    owner_op(
        v,
        "ask.append_context",
        json!({"requestID": ask,
        "callerSession": v.head_route.session, "text": "The revision is attached."}),
    )
}

async fn old_note(v: &Vectors, ask: &str, artifact: &str, bytes: &[u8]) {
    let reply = v.op("review.create", json!({"sendId": format!("old-note-{artifact}"),
        "subject": {"kind": "artifact", "artifact": artifact, "sha256": format!("{:x}", Sha256::digest(bytes)), "ask": ask},
        "notes": [{"kind": "comment", "text": "A note on the original copy."}]})).await;
    assert!(reply["error"].is_null(), "{reply}");
    let review = reply["reply"]["review"]["id"].as_str().unwrap();
    let saved = v.state.store.review_get(review).unwrap().unwrap();
    assert_eq!(saved.subject["artifact"], artifact);
    assert_eq!(saved.notes.len(), 1);
}

#[tokio::test]
async fn append_refreshes_plain_file_and_keeps_old_notes() {
    let v = Vectors::new().await;
    let dir = prefrontal_core_store::ScratchDir::new("plain-ask-refresh");
    let path = dir.join("draft.md");
    std::fs::write(&path, b"old draft").unwrap();
    let old = file(&v, &path, "Design draft");
    v.associate("ask-refresh", &old, true, 1, None);
    std::fs::write(&path, b"new longer draft").unwrap();
    let reply = append(&v, "ask-refresh");
    assert_eq!(reply["thread"].as_array().unwrap().len(), 1);
    assert_eq!(reply["attachmentRefresh"][0]["refreshed"], true, "{reply}");
    assert_eq!(reply["attachmentRefresh"][0]["title"], "Design draft");
    assert_eq!(
        reply["attachmentRefresh"][0]["path"],
        path.to_str().unwrap()
    );
    assert_eq!(reply["attachmentRefresh"][0]["oldBytes"], 9);
    assert_eq!(reply["attachmentRefresh"][0]["newBytes"], 16);
    let pointers = v.state.store.ask_artifact_pointers("ask-refresh").unwrap();
    assert_ne!(pointers[0].artifact_id, old);
    assert_eq!(
        artifacts_v2::read_core_file(&v.state.store, &pointers[0].artifact_id).unwrap(),
        b"new longer draft"
    );
    let projection = v
        .state
        .store
        .ask_wire_projection(&v.state.store.get("ask-refresh").unwrap().unwrap())
        .unwrap();
    assert_eq!(
        projection["attachments"][0]["earlier"][0]["artifactId"],
        old
    );
    old_note(&v, "ask-refresh", &old, b"old draft").await;
    let unchanged = append(&v, "ask-refresh");
    assert!(unchanged.get("attachmentRefresh").is_none(), "{unchanged}");
    assert_eq!(
        v.state.store.ask_artifact_pointers("ask-refresh").unwrap()[0].artifact_id,
        pointers[0].artifact_id
    );
    let projection_after = v
        .state
        .store
        .ask_wire_projection(&v.state.store.get("ask-refresh").unwrap().unwrap())
        .unwrap();
    assert_eq!(projection_after["revision"], projection["revision"]);
}

#[tokio::test]
async fn append_unavailable_source_keeps_copy_and_message() {
    let v = Vectors::new().await;
    let dir = prefrontal_core_store::ScratchDir::new("ask-refresh-unavailable");
    let path = dir.join("draft.md");
    std::fs::write(&path, b"original").unwrap();
    let old = file(&v, &path, "Original");
    v.associate("ask-unavailable", &old, true, 1, None);
    v.state
        .store
        .save_module_config("artifacts", &json!({"max_bytes": 64}).to_string(), 1)
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    for (index, reason) in [
        "the file is missing",
        "it is larger than the artifact size limit (artifacts.max_mb)",
        "it is not a regular file",
    ]
    .into_iter()
    .enumerate()
    {
        if index == 1 {
            std::fs::write(&path, [b'x'; 65]).unwrap();
        }
        if index == 2 {
            std::fs::remove_file(&path).unwrap();
            std::fs::create_dir(&path).unwrap();
        }
        // Each attempt says something new: an identical append moments
        // after the last one is a repeat and adds no thread entry.
        let reply = owner_op(
            &v,
            "ask.append_context",
            json!({"requestID": "ask-unavailable",
            "callerSession": v.head_route.session, "text": format!("Attempt {index}.")}),
        );
        assert_eq!(reply["thread"].as_array().unwrap().len(), index + 1);
        assert_eq!(reply["attachmentRefresh"][0]["refreshed"], false, "{reply}");
        assert_eq!(reply["attachmentRefresh"][0]["reason"], reason);
        assert_eq!(
            v.state
                .store
                .ask_artifact_pointers("ask-unavailable")
                .unwrap()[0]
                .artifact_id,
            old
        );
    }
    let no_authority = crate::dispatch::dispatch(
        "ask.append_context",
        json!({
        "requestID": "ask-unavailable", "callerSession": v.head_route.session,
        "text": "Still send this clarification."}),
        &v.state.store,
        None,
    )
    .unwrap();
    assert!(no_authority["attachmentRefresh"][0]["reason"]
        .as_str()
        .unwrap()
        .starts_with("core can't read it"));
    assert_eq!(no_authority["thread"].as_array().unwrap().len(), 4);
}

#[tokio::test]
async fn review_append_rounds_subject_and_replaces_evidence_with_old_notes() {
    let v = Vectors::new().await;
    let dir = prefrontal_core_store::ScratchDir::new("review-ask-refresh");
    let path = dir.join("design.md");
    let evidence_path = dir.join("evidence.md");
    std::fs::write(&path, b"old subject").unwrap();
    std::fs::write(&evidence_path, b"old evidence").unwrap();
    let request = v
        .tool(json!({"action": "request", "text": "Ready?",
        "subject": {"kind": "file", "path": path}}))
        .await;
    let ask = request["result"]["ask"].as_str().unwrap();
    let review = request["result"]["review"].as_str().unwrap();
    let custom = file(&v, &path, "Design proposal (draft)");
    owner_op(
        &v,
        "ask.update_user_ask",
        json!({"requestID": ask,
        "askerSessionID": v.head_route.session, "artifact_ids": [custom]}),
    );
    let old_subject = v.state.store.ask_artifact_pointers(ask).unwrap()[0]
        .artifact_id
        .clone();
    let old_evidence = file(&v, &evidence_path, "Supporting evidence");
    owner_op(
        &v,
        "ask.append_context",
        json!({"requestID": ask,
        "callerSession": v.head_route.session, "text": "Evidence", "artifact_ids": [old_evidence]}),
    );
    std::fs::write(&path, b"new subject").unwrap();
    std::fs::write(&evidence_path, b"new evidence").unwrap();
    let reply = append(&v, ask);
    assert_eq!(
        reply["attachmentRefresh"].as_array().unwrap().len(),
        2,
        "{reply}"
    );
    let pointers = v.state.store.ask_artifact_pointers(ask).unwrap();
    assert_eq!(pointers.len(), 2);
    assert_eq!(pointers[0].title, "Design proposal (draft)");
    assert_eq!(pointers[1].title, "Supporting evidence");
    assert_ne!(pointers[0].artifact_id, old_subject);
    assert_ne!(pointers[1].artifact_id, old_evidence);
    let rounds = v.state.store.review_get(review).unwrap().unwrap().rounds;
    assert_eq!(rounds.len(), 2);
    assert_eq!(
        rounds[1].version,
        format!("{:x}", Sha256::digest(b"new subject"))
    );
    let projection = v
        .state
        .store
        .ask_wire_projection(&v.state.store.get(ask).unwrap().unwrap())
        .unwrap();
    assert_eq!(
        projection["attachments"][0]["earlier"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["artifactId"],
        old_subject
    );
    assert_eq!(
        projection["attachments"][1]["earlier"][0]["artifactId"],
        old_evidence
    );
    old_note(&v, ask, &old_subject, b"old subject").await;
    old_note(&v, ask, &old_evidence, b"old evidence").await;
    let unchanged = append(&v, ask);
    assert!(unchanged.get("attachmentRefresh").is_none(), "{unchanged}");
    assert_eq!(
        v.state
            .store
            .review_get(review)
            .unwrap()
            .unwrap()
            .rounds
            .len(),
        2
    );
    std::fs::write(&path, b"manual third version").unwrap();
    let manual = v
        .tool(json!({"action": "round", "review": review,
        "version": format!("{:x}", Sha256::digest(b"manual third version"))}))
        .await;
    assert_eq!(manual["result"]["round"], 3, "{manual}");
    let after = v.state.store.ask_artifact_pointers(ask).unwrap();
    assert_eq!(after[0].title, "Design proposal (draft)");
    assert_eq!(after[1].artifact_id, pointers[1].artifact_id);
}

#[tokio::test]
async fn update_refreshes_but_explicit_reattachment_is_not_refreshed_twice() {
    let v = Vectors::new().await;
    let dir = prefrontal_core_store::ScratchDir::new("ask-update-refresh");
    let path = dir.join("draft.md");
    std::fs::write(&path, b"old draft").unwrap();
    let old = file(&v, &path, "Draft");
    v.associate("ask-update", &old, true, 1, None);
    std::fs::write(&path, b"revision").unwrap();
    let reply = owner_op(
        &v,
        "ask.update_user_ask",
        json!({"requestID": "ask-update",
        "askerSessionID": v.head_route.session, "context": "Revised"}),
    );
    assert_eq!(reply["status"], "updated");
    assert_eq!(reply["attachmentRefresh"][0]["refreshed"], true, "{reply}");
    let manual = file(&v, &path, "Manual draft");
    // A caller-supplied attachment is authoritative for its own write, even
    // when the source changes after that caller read it.
    std::fs::write(&path, b"not part of the explicit attachment").unwrap();
    let reply = owner_op(
        &v,
        "ask.update_user_ask",
        json!({"requestID": "ask-update",
        "askerSessionID": v.head_route.session, "artifact_ids": [manual]}),
    );
    assert_eq!(reply["status"], "updated");
    assert!(reply.get("attachmentRefresh").is_none(), "{reply}");
    assert_eq!(
        v.state.store.ask_artifact_pointers("ask-update").unwrap()[0].artifact_id,
        manual
    );
    let refreshed_only = owner_op(
        &v,
        "ask.update_user_ask",
        json!({
        "requestID": "ask-update", "askerSessionID": v.head_route.session,
        "context": "Revised"}),
    );
    assert_eq!(refreshed_only["status"], "updated", "{refreshed_only}");
    assert_eq!(refreshed_only["attachmentRefresh"][0]["refreshed"], true);
}

#[tokio::test]
async fn replying_to_old_attachment_note_refreshes_its_source_ask() {
    let v = Vectors::new().await;
    let dir = prefrontal_core_store::ScratchDir::new("ask-note-reply-refresh");
    let path = dir.join("draft.md");
    std::fs::write(&path, b"original").unwrap();
    let old = file(&v, &path, "Draft");
    v.associate("ask-note-reply", &old, true, 1, None);
    old_note(&v, "ask-note-reply", &old, b"original").await;
    let review = v
        .state
        .store
        .review_list(
            &prefrontal_core_store::reviews::ReviewListFilter {
                agent_id: Some(v.head()),
                ..Default::default()
            },
            20,
        )
        .unwrap()
        .into_iter()
        .find(|review| review.subject_kind == "artifact")
        .unwrap();
    let saved = v
        .state
        .store
        .review_get(&review.review_id)
        .unwrap()
        .unwrap();
    std::fs::write(&path, b"revised after the note").unwrap();
    let reply = v
        .tool(json!({"action": "reply", "review": review.review_id,
        "note": saved.notes[0].note_id, "text": "Updated the draft."}))
        .await;
    assert_eq!(
        reply["result"]["attachmentRefresh"][0]["refreshed"], true,
        "{reply}"
    );
    assert_ne!(
        v.state
            .store
            .ask_artifact_pointers("ask-note-reply")
            .unwrap()[0]
            .artifact_id,
        old
    );
    let saved = v
        .state
        .store
        .review_get(&review.review_id)
        .unwrap()
        .unwrap();
    assert_eq!(saved.notes[0].replies.len(), 1);
}

#[tokio::test]
async fn inline_attachments_are_untouched_by_append() {
    let v = Vectors::new().await;
    let (id, _) = v.attachment("ask-inline", "text/markdown", b"inline draft", true);
    let reply = append(&v, "ask-inline");
    assert!(reply.get("attachmentRefresh").is_none(), "{reply}");
    assert_eq!(
        v.state.store.ask_artifact_pointers("ask-inline").unwrap()[0].artifact_id,
        id
    );
}
