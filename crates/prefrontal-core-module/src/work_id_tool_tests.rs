//! End-to-end wire checks for the unknown work-id notice on Fonso tool replies.

use prefrontal_core::ask::store::AskStore as _;
use prefrontal_core::ask::types::RecordAskInput;
use serde_json::{json, Value};

use super::*;

fn wid(prefix: &str, n: u64) -> String {
    format!("{prefix}_{n:016x}")
}

fn one_line(id: &str) -> String {
    format!("This computer has no {id}. If you wrote it from memory, look it up and correct it.")
}

fn many_line(ids: &[String]) -> String {
    format!(
        "This computer has no {}. If you wrote them from memory, look them up and correct them.",
        ids.join(", ")
    )
}

async fn send_tool(
    module: &mut ModuleHarness,
    route: RouteHandle,
    name: &str,
    args: Value,
    key: &str,
) -> Value {
    let (ty, body) = call_keyed(module, route, name, args, key).await;
    assert_eq!(ty, FrameType::Response, "{name}: {body}");
    body
}

fn last_line(reply: &Value) -> &str {
    reply_text(reply).lines().last().unwrap_or("")
}

fn assert_no_notice(reply: &Value) {
    assert!(
        !reply.to_string().contains("This computer has no"),
        "unexpected notice in reply: {reply}"
    );
}

fn db(f: &Fixture) -> rusqlite::Connection {
    rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap()
}

fn seed_work_item(f: &Fixture, id: &str) {
    db(f)
        .execute(
            "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
         VALUES(?1,'task','Seeded item','open',1,1)",
            [id],
        )
        .unwrap();
}

fn seed_task(f: &Fixture, id: &str) {
    db(f)
        .execute(
            "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated)
         VALUES(?1,'completed',1,1)",
            [id],
        )
        .unwrap();
}

fn seed_ask(f: &Fixture, id: &str) {
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": id,
        "recipientKind": "user",
        "askerSessionID": f.head.session,
        "question": "Seeded question?"
    }))
    .unwrap();
    f.state.store.record(&input).unwrap();
}

#[tokio::test]
async fn peer_send_names_missing_id_after_sending_without_changing_body() {
    let f = Fixture::new(&["peer_send"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1301).await;

    let missing = wid("wi", 0xaaaa);
    let body = format!("Please review {missing} when you get a chance");
    let sent = send_tool(
        &mut module,
        route,
        "peer_send",
        json!({"agent": "Caller", "message": body}),
        "wid-peer-1",
    )
    .await;
    assert_eq!(sent["isError"], false, "{sent}");
    assert_eq!(last_line(&sent), one_line(&missing), "{sent}");
    let delivered = inbox_message(&f, &body)
        .await
        .expect("peer message was sent");
    assert!(!delivered.to_string().contains("This computer has no"));
    module.shutdown().await;
}

#[tokio::test]
async fn peer_send_skips_known_ids_shapes_and_names_at_most_five_missing() {
    let f = Fixture::new(&["peer_send"]).await;
    let known_wi = wid("wi", 0x1001);
    let known_bg = wid("bg", 0x1002);
    let known_ask = wid("ask", 0x1003);
    let deleted_bg = wid("bg", 0x1004);
    let linked_wi = wid("wi", 0x1005);
    seed_work_item(&f, &known_wi);
    seed_work_item(&f, &linked_wi);
    seed_task(&f, &known_bg);
    seed_ask(&f, &known_ask);

    // An old worker whose manager_task row is gone but whose execution row survives.
    seed_task(&f, &deleted_bg);
    db(&f)
        .execute(
            "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
             VALUES('wex_wid_deleted_1',?1,?2,1)",
            rusqlite::params![linked_wi, deleted_bg],
        )
        .unwrap();
    db(&f)
        .execute(
            "DELETE FROM manager_task WHERE background_task_id=?1",
            [&deleted_bg],
        )
        .unwrap();

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1302).await;

    let short_wi = format!("wi_{:015x}", 1);
    let long_wi = format!("wi_{:017x}", 1);
    let non_hex_bg = format!("bg_{}g", "0".repeat(15));
    let longer_word_wi = format!("x{}", wid("wi", 0x7771));
    let prefixed_ask = format!("my_{}", wid("ask", 0x7772));
    let upper_hex_wi = format!("wi_{}", "ABCDEF0123456789");
    let known_text = format!(
        "All exist: {known_wi}, {known_bg}, {known_ask}, old worker {deleted_bg}. \
         Near misses: {short_wi}, {long_wi}, {non_hex_bg}, {longer_word_wi}, {prefixed_ask}, {upper_hex_wi}."
    );
    let known_reply = send_tool(
        &mut module,
        route,
        "peer_send",
        json!({"agent": "Caller", "message": known_text}),
        "wid-peer-known",
    )
    .await;
    assert_eq!(known_reply["isError"], false, "{known_reply}");
    assert_no_notice(&known_reply);

    // Code blocks and links count; known ids and the deleted worker's bg_ id are skipped.
    let m: Vec<String> = (0..7).map(|n| wid("ask", 0x2000 + n)).collect();
    let m0 = &m[0];
    let m1 = &m[1];
    let body = format!(
        "{known_wi} {deleted_bg} `{m0}` [ref](https://example.test/{m1}) {} and again {m0}",
        m[2..].join(" ")
    );
    let sent = send_tool(
        &mut module,
        route,
        "peer_send",
        json!({"agent": "Caller", "message": body}),
        "wid-peer-many",
    )
    .await;
    assert_eq!(sent["isError"], false, "{sent}");
    assert_eq!(last_line(&sent), many_line(&m[..5]), "{sent}");
    assert!(inbox_message(&f, &body).await.is_some());
    module.shutdown().await;
}

#[tokio::test]
async fn room_post_warns_but_other_room_actions_and_room_post_op_do_not() {
    let f = Fixture::new(&["room"]).await;
    crate::room_hub_test_support::attach(&f.state.store);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1303).await;

    let created = call_keyed(
        &mut module,
        route,
        "room",
        json!({"action": "create", "title": "Wid channel", "invitees": []}),
        "wid-room-create",
    )
    .await;
    ok_text("create", &created);
    echo_room(&f);
    let room = "rm_wid-room-create";

    let missing_wi = wid("wi", 0x3001);
    let missing_bg = wid("bg", 0x3002);
    let posted_text = format!("Room note about {missing_wi} and {missing_bg}");
    let posted = send_tool(
        &mut module,
        route,
        "room",
        json!({"action": "post", "room_id": room, "text": posted_text}),
        "wid-room-post",
    )
    .await;
    assert_eq!(posted["isError"], false, "{posted}");
    assert_eq!(
        last_line(&posted),
        many_line(&[missing_wi.clone(), missing_bg.clone()]),
        "{posted}"
    );
    echo_room(&f);
    let post_count: i64 = db(&f)
        .query_row(
            "SELECT count(*) FROM room_events WHERE kind='post'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(post_count >= 1, "room post was not recorded");

    // Only room(action="post") is checked, not other room actions.
    let other_missing = wid("wi", 0x3003);
    let create_with_id = send_tool(
        &mut module,
        route,
        "room",
        json!({"action": "create", "title": format!("Room {other_missing}"), "invitees": []}),
        "wid-room-create-2",
    )
    .await;
    assert_eq!(create_with_id["isError"], false, "{create_with_id}");
    assert_no_notice(&create_with_id);

    // A room post over the wire op (how the person and plugins post) gets no notice.
    let wire_post = crate::dispatch_room(
        crate::operations::Op::RoomsPost,
        json!({
            "harness": f.head.harness,
            "sessionId": f.head.session,
            "callerDirectory": f.head.route_origin_path,
            "roomId": room,
            "text": format!("wire post naming {other_missing}"),
            "sendId": "wid-wire-post-1",
        }),
        &f.state.store,
        Some(&f.head.route_origin_path),
        None,
    )
    .unwrap();
    assert!(!wire_post.value.to_string().contains("This computer has no"));
    module.shutdown().await;
}

#[tokio::test]
async fn ask_create_update_append_warn_and_other_actions_stay_clean() {
    let f = Fixture::new(&["ask"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1304).await;

    let m_wi = wid("wi", 0x4001);
    let created = send_tool(
        &mut module,
        route,
        "ask",
        json!({"action": "create", "question": format!("Retry {m_wi}?"), "options": ["Yes", "No"]}),
        "wid-ask-create",
    )
    .await;
    assert_eq!(created["isError"], false, "{created}");
    assert_eq!(last_line(&created), one_line(&m_wi), "{created}");

    // Default action is create when omitted.
    let m_default = wid("bg", 0x4002);
    let default_create = send_tool(
        &mut module,
        route,
        "ask",
        json!({"question": format!("Default create for {m_default}?"), "options": ["Yes", "No"]}),
        "wid-ask-default-create",
    )
    .await;
    assert_eq!(default_create["isError"], false, "{default_create}");
    assert_eq!(last_line(&default_create), one_line(&m_default));

    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID": f.head.session, "state": "open"}),
    )
    .await
    .unwrap();
    let ask_id = asks[0]["requestID"].as_str().unwrap().to_owned();
    assert!(ask_id.starts_with("ask_"), "{ask_id}");

    let m_bg = wid("bg", 0x4003);
    let updated = send_tool(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ask_id, "context": format!("See {m_bg} for details")}),
        "wid-ask-update",
    )
    .await;
    assert_eq!(updated["isError"], false, "{updated}");
    assert_eq!(last_line(&updated), one_line(&m_bg), "{updated}");

    let m_ask = wid("ask", 0x4004);
    let appended = send_tool(
        &mut module,
        route,
        "ask",
        json!({"action": "append", "id": ask_id, "text": format!("Also {m_ask}, not {ask_id}")}),
        "wid-ask-append",
    )
    .await;
    assert_eq!(appended["isError"], false, "{appended}");
    assert_eq!(last_line(&appended), one_line(&m_ask), "{appended}");

    let read = send_tool(
        &mut module,
        route,
        "ask",
        json!({"action": "read", "id": ask_id, "query": format!("{m_wi} {m_bg}")}),
        "wid-ask-read",
    )
    .await;
    assert_eq!(read["isError"], false, "{read}");
    assert_no_notice(&read);

    let dismissed = send_tool(
        &mut module,
        route,
        "ask",
        json!({"action": "dismiss", "id": ask_id, "resolution": format!("Done {m_wi}")}),
        "wid-ask-dismiss",
    )
    .await;
    assert_eq!(dismissed["isError"], false, "{dismissed}");
    assert_no_notice(&dismissed);
    module.shutdown().await;
}

#[tokio::test]
async fn say_warns_on_missing_ids_but_skips_refused_and_user_quote() {
    let f = Fixture::new(&["say"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1305).await;

    let m_bg = wid("bg", 0x5001);
    let said = send_tool(
        &mut module,
        route,
        "say",
        json!({"text": format!("Progress on {m_bg}")}),
        "wid-say-1",
    )
    .await;
    assert_eq!(said["isError"], false, "{said}");
    assert_eq!(last_line(&said), one_line(&m_bg), "{said}");
    assert_eq!(
        said["content"][0]["text"].as_str().unwrap().lines().next(),
        Some("sent")
    );

    let clean = send_tool(
        &mut module,
        route,
        "say",
        json!({"text": "Nothing wrong here"}),
        "wid-say-clean",
    )
    .await;
    assert_eq!(clean["isError"], false, "{clean}");
    assert_eq!(clean["content"][0]["text"], json!("sent"));

    // `quote` holds the person's own words and must not be checked.
    let m_wi = wid("wi", 0x5002);
    let quoted = send_tool(
        &mut module,
        route,
        "say",
        json!({"text": "Reply without tag", "quote": format!("person wrote {m_wi}")}),
        "wid-say-quote",
    )
    .await;
    assert_eq!(quoted["isError"], false, "{quoted}");
    assert_no_notice(&quoted);

    // Refused `say` calls are errors and get no notice appended.
    let refused = send_tool(
        &mut module,
        route,
        "say",
        json!({"text": format!("{m_bg}"), "unexpected_field": true}),
        "wid-say-refused",
    )
    .await;
    assert_eq!(refused["isError"], true, "{refused}");
    assert_no_notice(&refused);
    module.shutdown().await;
}

#[tokio::test]
async fn refused_sends_and_failed_checks_never_add_a_notice() {
    let f = Fixture::new(&["peer_send", "room", "ask"]).await;
    crate::room_hub_test_support::attach(&f.state.store);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1306).await;
    let missing_wi = wid("wi", 0x6001);
    let missing_bg = wid("bg", 0x6002);

    // peer_send renders refusals as `refused(...)` with isError false; the message
    // was not sent, so no notice may be added.
    let refused_body = format!("For {missing_wi} nowhere");
    let refused_peer = send_tool(
        &mut module,
        route,
        "peer_send",
        json!({"agent": "NoSuchPeerAgent", "message": refused_body}),
        "wid-peer-refused",
    )
    .await;
    assert_no_notice(&refused_peer);
    assert!(
        inbox_message(&f, &refused_body).await.is_none(),
        "refused peer message was not sent"
    );

    let refused_room = send_tool(
        &mut module,
        route,
        "room",
        json!({"action": "post", "room_id": "rm_no_such_wid_room", "text": format!("Post {missing_bg}")}),
        "wid-room-refused",
    )
    .await;
    assert_no_notice(&refused_room);

    let missing_ask_target = wid("ask", 0x6fff);
    let refused_ask = send_tool(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": missing_ask_target, "question": format!("Update {missing_wi}")}),
        "wid-ask-refused",
    )
    .await;
    assert_no_notice(&refused_ask);

    // Peer wire op is a separate surface from the peer_send tool and gets no notice.
    let wire_send = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::PeerEnqueueMessage,
        json!({
            "agent": "Caller",
            "sendID": "wid-wire-peer-send",
            "fromName": "Caller",
            "fromSessionID": f.head.session,
            "fromHarness": f.head.harness,
            "body": format!("wire peer body {missing_wi}"),
            "urgency": "medium",
            "toDirectory": f.head.route_origin_path,
            "createdAt": now_ms() as i64,
        }),
    )
    .await
    .unwrap();
    assert!(!wire_send.to_string().contains("This computer has no"));

    // A failed id check leaves a successful send's reply completely unchanged.
    db(&f)
        .execute_batch("ALTER TABLE work_items RENAME TO work_items_unreadable")
        .unwrap();
    let body = format!("Both {missing_wi} and {missing_bg} named");
    let sent = send_tool(
        &mut module,
        route,
        "peer_send",
        json!({"agent": "Caller", "message": body}),
        "wid-peer-broken-check",
    )
    .await;
    assert_eq!(sent["isError"], false, "{sent}");
    assert_no_notice(&sent);
    assert!(inbox_message(&f, &body).await.is_some());
    db(&f)
        .execute_batch("ALTER TABLE work_items_unreadable RENAME TO work_items")
        .unwrap();
    module.shutdown().await;
}
