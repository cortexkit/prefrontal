use crate::inbox::runner_head::display_name;
use crate::inbox::runner_head::RECORDED_MARKS;
use crate::inbox::{render, scheduler::InboxAdapter};
use crate::runtime_tests::others::inbox_runner_head_queue::Fixture;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core_store::inbox::InboxAttempt;
use prefrontal_core_store::inbox::InboxTarget;
use prefrontal_core_store::inbox::{BytesCommit, BytesReply, InboxContext, RenderedMember};
use serde_json::json;
use serde_json::Value;

fn fixture(groups: &[&str], name: &str) -> Fixture {
    let f = Fixture::new(true);
    f.store
        .register_inbox_test_head("author", "opencode", "chair")
        .unwrap();
    f.conn
        .execute("UPDATE agent SET name=?1 WHERE agent_id='author'", [name])
        .unwrap();
    f.sender.describe.lock().unwrap()["capabilities"] = json!(groups);
    f
}

fn peer(f: &Fixture, key: &str) -> String {
    f.conn.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id) VALUES(?1,'Author','Head','Peer words',1,'author','head')", [key]).unwrap();
    let id = f
        .store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &InboxTarget::Head("head".into()),
            &Notice::new(key, Content::text("Peer words"), Attention::Wake),
            &[],
            2,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    f.conn.execute("UPDATE inbox_item SET family='peer_message',principal='author',source_json=?2 WHERE item_id=?1", rusqlite::params![id, json!({"message_ids":[key],"urgency":"medium"}).to_string()]).unwrap();
    id
}

fn channel(f: &Fixture) {
    f.channel();
    f.conn.execute("UPDATE room_members SET agent_id='author' WHERE room_id='runner-room' AND session_id='chair'", []).unwrap();
}

fn freeze(f: &Fixture, ids: &[String]) -> InboxAttempt {
    let claimed = f.claim(ids);
    let templates = crate::inbox::family_a::CoreTemplates::new(f.store.clone());
    let prepared = render::prepare_items(
        &f.store,
        &claimed.items,
        &claimed.folds,
        render::RenderMode::Idle,
        &templates,
    )
    .unwrap();
    let parts = claimed
        .items
        .iter()
        .map(|item| prepared[&item.item_id].as_ref().unwrap())
        .collect::<Vec<_>>();
    let bytes = render::assemble_delivery(&parts, render::RenderMode::Idle, &templates, None, None);
    let mut request = f
        .adapter
        .wire_request_for_items(&claimed.attempt, &bytes, &claimed.items);
    render::mark_runner_delivery(&mut request, &parts, false);
    let id = claimed.attempt.attempt_id;
    assert_eq!(
        f.store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: id.clone(),
                members: ids
                    .iter()
                    .map(|item| RenderedMember {
                        item_id: item.clone(),
                        kept: true,
                        render_failed: false,
                        counted_only: false,
                    })
                    .collect(),
                bytes,
                bytes_hash: "marks".into(),
                wire_request: request,
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: 4,
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(f.store.inbox_mark_sending(&id, 5).unwrap());
    f.store.inbox_attempt(&id).unwrap().unwrap()
}

fn body(f: &Fixture, case: &str) -> Value {
    let request = f.sender.sends.lock().unwrap().last().unwrap().clone();
    let bytes = crate::message_marks::wire_body("session.send", request).unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(body["params"].get(RECORDED_MARKS).is_none());
    assert!(body["params"].get(crate::message_marks::AUTHOR).is_none());
    println!("INBOX_SEND {case} {}", String::from_utf8(bytes).unwrap());
    body
}

#[tokio::test]
async fn notice_with_speaks_for_single_peer_and_room_are_notices_with_registry_names() {
    for room in [false, true] {
        let f = fixture(&["message_marks", "notice_with_speaks_for"], "Author");
        let ids = if room {
            channel(&f);
            f.channel_post("post", "@Head Room words", true, 2);
            f.store
                .inbox_pending_items(&InboxTarget::Head("head".into()))
                .unwrap()
                .into_iter()
                .map(|item| item.item_id)
                .collect()
        } else {
            vec![peer(&f, "peer")]
        };
        let attempt = freeze(&f, &ids);
        f.adapter.deliver(attempt).await;
        let sent = body(&f, if room { "room" } else { "peer" });
        assert_eq!(sent["params"]["notice"], true);
        assert_eq!(
            sent["params"]["speaks_for"],
            json!({"agent_id":"author","name":"Author"})
        );
    }
}

#[tokio::test]
async fn notice_with_speaks_for_legacy_bytes_and_bundle_are_unchanged() {
    for groups in [
        vec![],
        vec!["message_marks"],
        vec!["notice_with_speaks_for"],
    ] {
        let f = fixture(&groups, "Author");
        let attempt = freeze(&f, &[peer(&f, "peer")]);
        let mut expected = json!({"send_id":attempt.send_id,
            "prompt":String::from_utf8(attempt.bytes.clone().unwrap()).unwrap(),
            "model":{"provider":"test","model":"test"}});
        if groups.contains(&"message_marks") {
            expected["speaks_for"] = json!({"agent_id":"author"});
        }
        f.adapter.deliver(attempt).await;
        let sent = body(&f, "legacy-peer");
        assert_eq!(sent["params"], expected);
        assert!(sent["params"].get("notice").is_none());
        assert_eq!(
            sent["params"].get("speaks_for"),
            groups
                .contains(&"message_marks")
                .then(|| json!({"agent_id":"author"}))
                .as_ref()
        );
    }
    let f = fixture(&["message_marks", "notice_with_speaks_for"], "Author");
    let attempt = freeze(&f, &[peer(&f, "one"), peer(&f, "two")]);
    f.adapter.deliver(attempt).await;
    let sent = body(&f, "bundle");
    assert_eq!(sent["params"]["notice"], true);
    assert!(sent["params"].get("speaks_for").is_none());
}

#[test]
fn notice_with_speaks_for_name_is_printable_ascii_and_bounded() {
    for (name, valid) in [
        ("A".into(), true),
        ("A".repeat(64), true),
        ("".into(), false),
        ("A".repeat(65), false),
        ("Üfuk".into(), false),
        ("line\nbreak".into(), false),
        ("delete\u{7f}".into(), false),
    ] {
        assert_eq!(display_name(&name), valid.then_some(name.as_str()));
    }
}

#[tokio::test]
async fn notice_with_speaks_for_non_ascii_registry_name_is_omitted() {
    let f = fixture(&["message_marks", "notice_with_speaks_for"], "Üfuk");
    f.adapter.deliver(freeze(&f, &[peer(&f, "peer")])).await;
    let sent = body(&f, "non-ascii-name");
    assert_eq!(sent["params"]["notice"], true);
    assert_eq!(sent["params"]["speaks_for"], json!({"agent_id":"author"}));
}

#[tokio::test]
async fn notice_with_speaks_for_retry_uses_recorded_marks_after_rename_and_describe_change() {
    for paired in [false, true] {
        let groups = if paired {
            vec!["message_marks", "notice_with_speaks_for"]
        } else {
            vec!["message_marks"]
        };
        let f = fixture(&groups, "Original");
        let attempt = freeze(&f, &[peer(&f, "peer")]);
        f.adapter.deliver(attempt.clone()).await;
        let first = body(&f, "retry-first");
        f.conn
            .execute(
                "UPDATE agent SET name='Renamed' WHERE agent_id='author'",
                [],
            )
            .unwrap();
        f.sender.describe.lock().unwrap()["capabilities"] = if paired {
            json!([])
        } else {
            json!(["message_marks", "notice_with_speaks_for"])
        };
        // A media update can be based on a request loaded before attribution
        // was frozen. It must not discard the recorded retry identity.
        assert!(f
            .store
            .inbox_save_runner_request(
                &attempt.attempt_id,
                &attempt.send_id,
                attempt.wire_request.as_ref().unwrap()
            )
            .unwrap());
        f.adapter.deliver(attempt).await;
        let retry = body(&f, "retry-repeat");
        assert_eq!(retry, first);
        assert_eq!(
            retry["params"]["speaks_for"],
            if paired {
                json!({"agent_id":"author","name":"Original"})
            } else {
                json!({"agent_id":"author"})
            }
        );
    }
}

#[tokio::test]
async fn notice_with_speaks_for_keeps_person_words_unchanged() {
    for paired in [false, true] {
        for family in [
            "user_message",
            "user_answer",
            "user_clarification",
            "review",
        ] {
            let groups = if paired {
                vec![
                    "message_marks",
                    "notice_keep",
                    "steer",
                    "notice_with_speaks_for",
                ]
            } else {
                vec!["message_marks", "notice_keep", "steer"]
            };
            let f = fixture(&groups, "Author");
            let id = f.notice("Person words");
            f.conn.execute("UPDATE inbox_item SET family=?2,principal=CASE WHEN ?2='user_message' THEN 'user' ELSE principal END WHERE item_id=?1", [&id, family]).unwrap();
            let attempt = freeze(&f, &[id]);
            let expected = json!({"send_id":attempt.send_id,
            "prompt":String::from_utf8(attempt.bytes.clone().unwrap()).unwrap(),
            "model":{"provider":"test","model":"test"},
            "notice":true,"keep":true,"delivery":"steer"});
            f.adapter.deliver(attempt).await;
            assert_eq!(body(&f, "person")["params"], expected);
        }
    }
}

#[tokio::test]
async fn notice_with_speaks_for_legacy_room_bytes_are_unchanged() {
    let f = fixture(&["message_marks"], "Author");
    channel(&f);
    f.channel_post("post", "@Head Room words", true, 2);
    let ids = f
        .store
        .inbox_pending_items(&InboxTarget::Head("head".into()))
        .unwrap()
        .into_iter()
        .map(|item| item.item_id)
        .collect::<Vec<_>>();
    let attempt = freeze(&f, &ids);
    let expected = json!({"send_id":attempt.send_id,
        "prompt":String::from_utf8(attempt.bytes.clone().unwrap()).unwrap(),
        "model":{"provider":"test","model":"test"},
        "speaks_for":{"agent_id":"author"}});
    f.adapter.deliver(attempt).await;
    assert_eq!(body(&f, "legacy-room")["params"], expected);
}

#[tokio::test]
async fn notice_with_speaks_for_pre_upgrade_journal_replays_legacy_marks() {
    let f = fixture(&["message_marks", "notice_with_speaks_for"], "Author");
    let mut attempt = freeze(&f, &[peer(&f, "peer")]);
    let request = attempt.wire_request.as_mut().unwrap();
    request.as_object_mut().unwrap().remove(RECORDED_MARKS);
    assert!(f
        .store
        .inbox_save_runner_request(&attempt.attempt_id, &attempt.send_id, request)
        .unwrap());
    let expected = json!({"send_id":attempt.send_id,
        "prompt":String::from_utf8(attempt.bytes.clone().unwrap()).unwrap(),
        "model":{"provider":"test","model":"test"},
        "speaks_for":{"agent_id":"author"}});
    f.adapter.deliver(attempt).await;
    assert_eq!(body(&f, "pre-upgrade-journal")["params"], expected);
}
