fn chat_question(rt: &ManagerRuntime, id: &str, at: i64, fields: Value) -> prefrontal_core::ask::types::AskRequest {
    let mut input = json!({"requestID":id,"recipientKind":"user","askerSessionID":"phone-target",
        "question":"Which layout?","askedAt":at});
    input.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
    rt.store.record(&serde_json::from_value(input).unwrap()).unwrap()
}

fn chat_question_notices(rt: &ManagerRuntime) -> Vec<prefrontal_core_store::inbox::InboxItem> {
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let mut stmt = conn.prepare("SELECT item_id FROM inbox_item WHERE family='chat_open_questions' ORDER BY insert_seq").unwrap();
    let notices = stmt.query_map([], |row| row.get::<_, String>(0)).unwrap()
        .map(|id| rt.store.inbox_get(&id.unwrap()).unwrap().unwrap()).collect();
    notices
}

fn record_legacy_chat(rt: &ManagerRuntime, key: &str, text: &str, now: i64) {
    let payload = json!({"parts":[{"type":"text","text":text}]});
    rt.store.inbox_record_user_message(key, "phone-target", &payload.to_string(), now).unwrap();
}

#[tokio::test]
async fn explicit_ask_answer_after_legacy_chat_delivers_once_and_stays_final() {
    use prefrontal_core::ask::types::PersistAnswerResult;

    let rt = enqueue_operation_runtime("phone-target");
    let now = now_ms();
    let ask = chat_question(&rt, "chat-override", now - 1, json!({}));
    record_legacy_chat(&rt, "chat-first", "Use Wide", now);
    let chat = rt.store.get(&ask.request_id).unwrap().unwrap();
    assert!(chat.answer.is_none());
    assert!(chat.consumed_at.is_none());
    assert_eq!(group_b_count(&rt, "user_answer"), 0);
    record_legacy_chat(&rt, "chat-second", "Use Compact", now);
    assert_eq!(
        rt.store.get(&ask.request_id).unwrap().unwrap().answer,
        chat.answer
    );

    let reply = rt
        .store
        .persist_answer_by_at_revision(&ask.request_id, "Compact", now + 1, None, Some(1))
        .unwrap();
    assert!(matches!(
        reply,
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    let item = group_b_notice(&rt, "user_answer", &ask.request_id);
    assert_eq!(group_b_text(&rt, &item),
        "<system-reminder>\nInbox wake notice from user via user_answer (user_answer)\nThe user answered your parked question chat-override.\nQuestion: Which layout?\nAnswer: Compact\nThis ask is now closed; no dismiss is needed. Continue accordingly.\n</system-reminder>");
    assert_eq!(group_b_count(&rt, "user_answer"), 1);
    land_group_b_notice(&rt, "user_answer", &ask.request_id, now + 2);
    assert_eq!(
        rt.store.inbox_get(&item.item_id).unwrap().unwrap().state,
        cortexkit_role_agent_inbox::read::ItemState::Landed
    );
    let answered = rt.store.get(&ask.request_id).unwrap().unwrap();
    assert_eq!(answered.answer.as_deref(), Some("Compact"));
    assert_eq!(answered.consumed_at, Some(now + 2));

    let refused = rt
        .store
        .persist_answer(&ask.request_id, "Wide", now + 3)
        .unwrap();
    assert!(matches!(refused, PersistAnswerResult::Conflict(_)));
    let retry = rt
        .store
        .persist_answer(&ask.request_id, "Compact", now + 3)
        .unwrap();
    assert!(matches!(
        retry,
        PersistAnswerResult::Ok {
            already_answered: true,
            ..
        }
    ));
    record_legacy_chat(&rt, "chat-after-answer", "Wide", now + 3);
    let after_chat = rt.store.get(&ask.request_id).unwrap().unwrap();
    assert_eq!(after_chat.answer, answered.answer);
    assert_eq!(after_chat.answered_at, answered.answered_at);
    assert_eq!(after_chat.consumed_at, answered.consumed_at);
    rt.work.deliver_answered_user_asks(now + 3).await;
    assert!(rt
        .store
        .inbox_record_ask_answer(&ask.request_id, now + 3)
        .unwrap()
        .is_none());
    assert_eq!(group_b_count(&rt, "user_answer"), 1);
}

#[tokio::test]
async fn chat_reply_replaying_a_legacy_message_does_not_answer_another_question() {
    let rt = enqueue_operation_runtime("phone-target");
    let payload = json!({"_inbox_user_text":"Wide"}).to_string();
    rt.store.inbox_record_user_message("legacy-chat", "phone-target", &payload, now_ms()).unwrap();
    let ask = chat_question(&rt, "after-legacy-chat", now_ms(), json!({}));
    rt.store.inbox_record_user_message("legacy-chat", "phone-target", &payload, now_ms()).unwrap();
    assert!(rt.store.get(&ask.request_id).unwrap().unwrap().answered_at.is_none());
    assert!(chat_question_notices(&rt).is_empty());
}

fn opencode_user_turn(id: &str, ordinal: i64, created_at_ms: i64, text: &str) -> Value {
    json!({
        "messageId": id,
        "ordinal": ordinal,
        "role": "user",
        "createdAtMs": created_at_ms,
        "text": text,
        "parts": [{"type":"text", "text":text}],
    })
}

fn enqueue_pending_phone_message(rt: &ManagerRuntime, id: &str, text: &str) -> i64 {
    use prefrontal_core::effects::types::RecordIntentInput;

    // Seed an accepted send that predates inbox delivery and still has its direct effect.
    let now = now_ms();
    let effect_id = format!("phone-effect-{id}");
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "INSERT INTO phone_message(session, client_message_id, content_digest, effect_id, outcome_json, created_at)
             VALUES('phone-target', ?1, 'digest', ?2, '{}', ?3)",
            rusqlite::params![id, effect_id, now],
        )
        .unwrap();
    rt.store.record_intent(&RecordIntentInput{effect_id,task_id:None,effect_type:"prompt_session".into(),
        target_session:Some("phone-target".into()),owner_provider:"provider".into(),intent_epoch:0,transport:Some("remote".into()),
        payload_json:json!({"parts":[{"type":"text","text":text}]}).to_string(),reconcile_deadline:Some(now+60_000)},now).unwrap();
    now
}

#[tokio::test]
async fn broca_notice_keep_phone_links_the_typed_turn_not_the_notice() {
    use crate::runtime_tests::runner::llm_runner_consumer_broca_notice_keep::captured_read_consumer;

    let rt = enqueue_operation_runtime("phone-target");
    let core = captured_read_consumer(true);
    let page = core
        .read_page(std::path::Path::new("/work/repo"), "phone-target", None, 100)
        .await
        .unwrap();
    let mut transcript = crate::manager_runtime::runner_transcript_page(page);
    let text = transcript["messages"][1]["text"].as_str().unwrap().to_owned();
    let notice_mid = transcript["messages"][1]["messageId"].as_str().unwrap().to_owned();
    let at = enqueue_pending_phone_message(&rt, "uuid-typed", &text);
    transcript["messages"][1]["createdAtMs"] = json!(at + 1);
    transcript["messages"].as_array_mut().unwrap().push(opencode_user_turn(
        "typed-turn", 4, at + 2, &text,
    ));

    rt.link_and_decorate_phone_message_turns("phone-target", &mut transcript).unwrap();

    assert!(transcript["messages"][1].get("clientMessageId").is_none());
    assert_eq!(transcript["messages"][3]["clientMessageId"], "uuid-typed");
    let links = rt.store.phone_message_turn_ids("phone-target").unwrap();
    assert!(!links.contains_key(&notice_mid));
    assert_eq!(links["typed-turn"], "uuid-typed");
}

#[tokio::test]
async fn opencode_transcript_page_links_and_echoes_phone_id_on_first_read() {
    let rt = enqueue_operation_runtime("phone-target");
    enqueue_pending_phone_message(&rt, "uuid-opencode", "hello");
    let mut page = json!({"messages":[opencode_user_turn(
        "opencode-phone-turn",
        1,
        now_ms() + 1_000,
        "hello",
    )]});

    rt.link_and_decorate_phone_message_turns("phone-target", &mut page)
        .unwrap();

    assert_eq!(page["messages"][0]["clientMessageId"], "uuid-opencode", "{page}");
    assert_eq!(
        rt.store.phone_message_turn_ids("phone-target").unwrap()
            ["opencode-phone-turn"],
        "uuid-opencode"
    );
}

#[tokio::test]
async fn opencode_transcript_links_identical_phone_messages_one_to_one_in_order() {
    let rt = enqueue_operation_runtime("phone-target");
    enqueue_pending_phone_message(&rt, "uuid-first", "same text");
    enqueue_pending_phone_message(&rt, "uuid-second", "same text");
    let first_turn_at = now_ms() + 1_000;
    let mut page = json!({"messages":[
        opencode_user_turn("opencode-second", 2, first_turn_at + 1, "same text"),
        opencode_user_turn("opencode-first", 1, first_turn_at, "same text"),
    ]});

    rt.link_and_decorate_phone_message_turns("phone-target", &mut page)
        .unwrap();

    assert_eq!(page["messages"][0]["clientMessageId"], "uuid-second", "{page}");
    assert_eq!(page["messages"][1]["clientMessageId"], "uuid-first", "{page}");
    assert_eq!(
        rt.store.phone_message_turn_ids("phone-target").unwrap(),
        [
            ("opencode-first".to_owned(), "uuid-first".to_owned()),
            ("opencode-second".to_owned(), "uuid-second".to_owned()),
        ]
        .into()
    );
}

#[tokio::test]
async fn opencode_linking_ignores_different_desktop_text_and_old_turns() {
    let rt = enqueue_operation_runtime("phone-target");
    enqueue_pending_phone_message(&rt, "uuid-desktop", "phone text");
    enqueue_pending_phone_message(&rt, "uuid-old", "old text");
    let mut page = json!({"messages":[
        opencode_user_turn("desktop-turn", 1, now_ms() + 1_000, "desktop typed different text"),
        opencode_user_turn("old-turn", 2, 1, "old text"),
    ]});

    rt.link_and_decorate_phone_message_turns("phone-target", &mut page)
        .unwrap();

    assert!(page["messages"][0].get("clientMessageId").is_none(), "{page}");
    assert!(page["messages"][1].get("clientMessageId").is_none(), "{page}");
    assert!(rt.store.phone_message_turn_ids("phone-target").unwrap().is_empty());
}

#[tokio::test]
async fn opencode_read_before_delivery_turn_leaves_phone_message_pending_until_later_read() {
    let rt = enqueue_operation_runtime("phone-target");
    enqueue_pending_phone_message(&rt, "uuid-later", "arrives later");
    let mut early_page = json!({"messages":[]});

    rt.link_and_decorate_phone_message_turns("phone-target", &mut early_page)
        .unwrap();
    assert!(rt.store.phone_message_turn_ids("phone-target").unwrap().is_empty());

    let mut later_page = json!({"messages":[opencode_user_turn(
        "opencode-later-turn",
        1,
        now_ms() + 1_000,
        "arrives later",
    )]});
    rt.link_and_decorate_phone_message_turns("phone-target", &mut later_page)
        .unwrap();
    assert_eq!(later_page["messages"][0]["clientMessageId"], "uuid-later", "{later_page}");
}

use prefrontal_base::test_support::{host_frame_lists, steer_frame_claude_code};

#[tokio::test]
async fn steer_frame_claude_code_phone_linker_links_person_words() {
    let rt = enqueue_operation_runtime("phone-target");
    for sample in steer_frame_claude_code::steer_frames() {
        let mid = sample.entry["mid"].as_str().unwrap();
        let app_id = sample.entry["client_message_id"].as_str().unwrap();
        // Linking only reaches phone messages younger than a day, so the
        // recorded entry is moved to now rather than kept at its capture time.
        let at = crate::clock::now_ms();
        let mut entry = sample.entry.clone();
        entry["written_at"] = json!(at);
        enqueue_pending_phone_message(&rt, app_id, &sample.words);
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE phone_message SET created_at=?1 WHERE session='phone-target' AND client_message_id=?2",
                rusqlite::params![at, app_id],
            )
            .unwrap();
        let transcript = |entry| {
            let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
                "messages": [entry], "history_version": 1, "incarnation": "steer-frames"
            })).unwrap();
            crate::manager_runtime::runner_transcript_page(page)
        };
        let mut unmarked = transcript(sample.without_host_frame());
        assert!(ManagerRuntime::phone_message_transcript_turns(&unmarked).is_empty());
        rt.link_and_decorate_phone_message_turns("phone-target", &mut unmarked).unwrap();
        assert!(unmarked["messages"][0].get("clientMessageId").is_none());
        assert!(!rt.store.phone_message_turn_ids("phone-target").unwrap().contains_key(mid));

        let ids = [(mid.to_owned(), app_id.to_owned())].into();
        ManagerRuntime::decorate_phone_message_turns(&mut unmarked, &ids);
        assert!(unmarked["messages"][0].get("clientMessageId").is_none());

        let mut framed = transcript(entry);
        let turns = ManagerRuntime::phone_message_transcript_turns(&framed);
        let [turn] = turns.as_slice() else {
            panic!("steer-{}: expected one phone-message turn, got {}", sample.number, turns.len());
        };
        assert_eq!(turn.text, sample.words, "steer-{}", sample.number);
        rt.link_and_decorate_phone_message_turns("phone-target", &mut framed).unwrap();
        assert_eq!(framed["messages"][0]["clientMessageId"], app_id, "steer-{}", sample.number);
        assert_eq!(rt.store.phone_message_turn_ids("phone-target").unwrap()[mid], app_id);
    }
}

#[tokio::test]
async fn host_frame_list_phone_linker_links_each_verified_part() {
    for case in host_frame_lists::host_frame_lists() {
        // Linking only reaches phone messages younger than a day; see the
        // steer-frame test above.
        let at = crate::clock::now_ms();
        let mut entry = case.entry.clone();
        entry["written_at"] = json!(at);
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
            "messages": [&entry], "history_version": 1, "incarnation": "host-frame-list"
        }));
        let Some(expected) = case.words else {
            assert!(page.is_err(), "{}", case.name);
            continue;
        };
        let rt = enqueue_operation_runtime("phone-target");
        for (id, text) in [("blue", "Try the blue dial. "), ("brass", "Leave the brass latch open."), ("tool", "The dial is unlocked.")] {
            enqueue_pending_phone_message(&rt, id, text);
        }
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute("UPDATE phone_message SET created_at=?1 WHERE session='phone-target'", [at])
            .unwrap();
        let mut transcript = crate::manager_runtime::runner_transcript_page(page.unwrap());
        let turns = ManagerRuntime::phone_message_transcript_turns(&transcript);
        assert_eq!(turns.iter().map(|row| row.text.as_str()).collect::<Vec<_>>(), expected.iter().map(|(_, text)| *text).collect::<Vec<_>>(), "{}", case.name);
        rt.link_and_decorate_phone_message_turns("phone-target", &mut transcript).unwrap();
        let stored = rt.store.phone_message_turn_ids("phone-target").unwrap();
        assert_eq!(stored.len(), expected.len(), "{}", case.name);
        let row = &transcript["messages"][0];
        assert!(row.get("clientMessageId").is_none());
        for (part, words) in expected {
            let app_id = if words.starts_with("Try") { "blue" } else { "brass" };
            let message_id = format!("{}#host_frame:4:{part}", case.entry["mid"].as_str().unwrap());
            let linked = row["parts"].as_array().unwrap().iter().find(|p| p["messageId"] == message_id).unwrap();
            assert_eq!(linked["text"], *words);
            assert_eq!(linked["clientMessageId"], app_id);
            assert_eq!(stored[&message_id], app_id);
        }
    }
}

#[tokio::test]
async fn recorded_host_frames_phone_links_each_part_with_a_stable_id() {
    for case in host_frame_lists::recorded_host_frames() {
        let words = case.words.unwrap();
        let rt = enqueue_operation_runtime("phone-target");
        let ordinal = case.entry["ordinal"].as_u64().unwrap();
        let mid = case.entry["mid"].as_str().unwrap();
        let at = crate::clock::now_ms();
        let mut entry = case.entry.clone();
        entry["written_at"] = json!(at);
        for (part, text) in words {
            enqueue_pending_phone_message(&rt, &format!("app-part-{part}"), text);
        }
        enqueue_pending_phone_message(&rt, "app-tool", "echo: hi");
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute("UPDATE phone_message SET created_at=?1 WHERE session='phone-target'", [at])
            .unwrap();

        let expected: Vec<_> = words
            .iter()
            .map(|(part, text)| {
                (
                    format!("{mid}#host_frame:{ordinal}:{part}"),
                    format!("app-part-{part}"),
                    *text,
                )
            })
            .collect();
        for _ in 0..2 {
            let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
                "messages": [entry.clone()], "history_version": 1, "incarnation": "host-frames-v1"
            }))
            .unwrap_or_else(|err| panic!("{}: {err}", case.name));
            let mut transcript = crate::manager_runtime::runner_transcript_page(page);
            rt.link_and_decorate_phone_message_turns("phone-target", &mut transcript)
                .unwrap();
            let row = &transcript["messages"][0];
            let linked: Vec<_> = row["parts"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|part| {
                    Some((
                        part["messageId"].as_str()?,
                        part["clientMessageId"].as_str()?,
                        part["text"].as_str()?,
                    ))
                })
                .collect();
            let stored = rt.store.phone_message_turn_ids("phone-target").unwrap();
            assert!(row.get("clientMessageId").is_none(), "{}", case.name);
            assert_eq!(
                linked,
                expected.iter().map(|(mid, app, text)| (mid.as_str(), app.as_str(), *text)).collect::<Vec<_>>(),
                "{}",
                case.name
            );
            assert_eq!(
                stored,
                expected.iter().map(|(mid, app, _)| (mid.clone(), app.clone())).collect(),
                "{}",
                case.name
            );
        }
    }
}
