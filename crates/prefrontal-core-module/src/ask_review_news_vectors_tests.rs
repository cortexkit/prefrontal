use super::*;

const ASK: &str = "ask-review-news";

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

fn document(v: &Vectors, bytes: &[u8]) -> String {
    use base64::Engine;
    use prefrontal_core_module::artifacts_v2::{self, ArtifactCaller};
    let id = artifacts_v2::create_artifact(json!({"kind":"file","title":"Design notes.md",
        "mime":"text/markdown", "bytes_b64":base64::engine::general_purpose::STANDARD.encode(bytes)}),
        &v.state.store, &ArtifactCaller {agent_id:v.head(),project_id:None}).unwrap()["artifact_id"]
        .as_str().unwrap().to_owned();
    // A Fonso attaches its file by path, and that path ties the new version to the old one.
    v.state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE artifact SET source_path='/Users/example/Work/design-notes.md' WHERE artifact_id=?1",
                [&id],
            )
        })
        .unwrap();
    id
}

async fn served(v: &Vectors) -> Value {
    let list = v.op("ask.list_pending_for_user", json!({})).await;
    let get = v.op("ask.get", json!({"requestID":ASK})).await;
    assert_eq!(list["reply"][0]["requestID"], ASK, "{list}");
    assert_eq!(get["reply"]["requestID"], ASK, "{get}");
    for member in ["reviews", "reviewNotice", "attachmentsRevisedAtMs"] {
        assert_eq!(list["reply"][0].get(member), get["reply"].get(member));
    }
    json!({"list": list, "get": get})
}

#[tokio::test]
async fn ask_review_news_vectors_record_list_and_get() {
    use cortexkit_presence::{Summary, Where};

    let mut v = Vectors::new().await;
    let original = b"Original document.";
    let artifact = document(&v, original);
    let sha = format!("{:x}", Sha256::digest(original));
    let filed = owner_op(
        &v,
        "ask.record",
        json!({
            "requestID":ASK,"askerSessionID":v.head_route.session,"recipientKind":"user",
            "question":"Is the attached design ready to build?", "askedAt":1,"artifact_ids":[artifact],
        }),
    );
    assert_eq!(filed["request"]["requestID"], ASK, "{filed}");
    v.name_path(&v.head_route.route_origin_path.clone(), "<project-root>");
    v.name(&v.head(), "<asking-agent>");
    v.name(&artifact, "<original-artifact>");
    let before = served(&v).await;
    assert!(before["get"]["reply"].get("reviews").is_none());

    let opened = v
        .op(
            "review.create",
            json!({"sendId":"review-news-open",
        "subject":{"kind":"artifact","artifact":artifact,"sha256":sha,"ask":ASK},
        "notes":[{"kind":"comment","text":"Can you add a short example?"}]}),
        )
        .await;
    let review = opened["reply"]["review"]["id"]
        .as_str()
        .expect("review created")
        .to_owned();
    v.name(&review, "<review-id>");
    let notes = served(&v).await;
    assert_eq!(
        notes["get"]["reply"]["reviews"],
        json!([{
            "id":review,"artifact":artifact,"askRevision":1,"openNotes":1,"agentReplies":0
        }])
    );
    assert!(v.state.store.next_ask_review_news().unwrap().is_none());

    for index in 1..=4 {
        let reply = v
            .tool(json!({"action":"reply","review":review,"note":"n1",
            "text":format!("Answer {index}."), "state": if index==4 {"done"} else {"open"}}))
            .await;
        assert!(reply.get("result").is_some(), "{reply}");
    }
    let replies = served(&v).await;
    let summary = &replies["get"]["reply"]["reviews"][0];
    assert_eq!(summary["agentReplies"], 4);
    assert_eq!(summary["openNotes"], 0);
    assert!(summary["lastAgentReplyAtMs"].is_i64());
    assert!(replies["get"]["reply"].get("reviewNotice").is_none());

    let at = v
        .state
        .store
        .next_ask_review_news()
        .unwrap()
        .unwrap()
        .due_ms;
    v.state
        .manager
        .status_line_holder()
        .presence
        .set_get_for_test(
            Summary {
                location: Where::Computer,
                watching: vec![],
            },
            at + 60_000,
        );
    v.state
        .manager
        .drive_ask_review_news_for_test(at - 1)
        .await
        .unwrap();
    assert!(served(&v).await["get"]["reply"]
        .get("reviewNotice")
        .is_none());
    v.state
        .manager
        .drive_ask_review_news_for_test(at)
        .await
        .unwrap();
    let notice = served(&v).await;
    assert_eq!(
        notice["get"]["reply"]["reviewNotice"],
        json!({
            "seq":1,"atMs":at,"deliver":"desktop","replied":true,"changed":false
        })
    );
    assert!(v.state.store.next_ask_review_news().unwrap().is_none());
    v.name(&at.to_string(), "\"<notice-at>\"");

    let revised = document(&v, b"Revised document, with a short example.");
    v.name(&revised, "<revised-artifact>");
    let updated = owner_op(
        &v,
        "ask.update_user_ask",
        json!({"requestID":ASK,"askerSessionID":v.head_route.session,"at":at+1,"artifact_ids":[revised]}),
    );
    assert_eq!(updated["status"], "updated", "{updated}");
    let changed = served(&v).await;
    assert_eq!(changed["get"]["reply"]["attachmentsRevisedAtMs"], at + 1);
    assert_eq!(changed["get"]["reply"]["reviews"][0]["artifact"], artifact);
    assert_eq!(
        changed["get"]["reply"]["attachments"][0]["earlier"][0]["artifactId"],
        artifact
    );
    v.name(&(at + 1).to_string(), "\"<revised-at>\"");

    let told_at = v
        .state
        .store
        .next_ask_review_news()
        .unwrap()
        .unwrap()
        .due_ms;
    v.state
        .manager
        .drive_ask_review_news_for_test(told_at)
        .await
        .unwrap();
    let changed_notice = served(&v).await;
    assert_eq!(
        changed_notice["get"]["reply"]["reviewNotice"],
        json!({
            "seq":2,"atMs":told_at,"deliver":"desktop","replied":false,"changed":true
        })
    );
    v.name(&told_at.to_string(), "\"<second-notice-at>\"");

    let root = std::env::var_os("ASK_REVIEW_NEWS_VECTOR_OUTPUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/ask-review-news-v1")
        });
    let update = std::env::var_os("UPDATE_ASK_REVIEW_NEWS_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, sample) in [
        ("after-changed-notice.json", changed_notice),
        ("after-notice.json", notice),
        ("after-replies.json", replies),
        ("before-review.json", before),
        ("changed-document.json", changed),
        ("open-notes.json", notes),
    ] {
        let captured = v.normalized(&sample);
        sums.push_str(&format!(
            "{:x}  {name}\n",
            Sha256::digest(captured.as_bytes())
        ));
        assert_sample(&root.join(name), &captured, update);
    }
    assert_sample(&root.join("SHA256SUMS"), &sums, update);
}

fn assert_sample(path: &Path, contents: &str, update: bool) {
    if update {
        std::fs::write(path, contents).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(path).unwrap_or_default(),
        contents,
        "{}",
        path.display()
    );
}
