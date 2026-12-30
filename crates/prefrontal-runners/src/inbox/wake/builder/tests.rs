use super::*;
use crate::inbox::{family_a::CoreTemplates, render::RenderMode};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::{FoldIdentity, FoldPost};

fn sender(_: &str) -> Option<WakeAgent> {
    let mut agent = WakeAgent::new("agent_00000001");
    agent.display_name = Some("ALF".into());
    Some(agent)
}

const QUESTION: &str = "Should I share the baseline with the phone team?";
const NOTICE_TITLE: &str = "The example report is ready to read";

pub fn fixture(family: &str) -> (InboxItem, PreparedItem, Option<FoldSnapshot>) {
    let mut item = InboxItem {
        item_id: format!("inbox_{family}"),
        insert_seq: 1,
        principal: "agent_00000001".into(),
        delegated_source: family.into(),
        target: InboxTarget::Head("agent_00000002".into()),
        family: family.into(),
        source: json!({"key":"ask_123", "task_id":"task_123", "run":17,"recipient_agent_id":"agent_00000002"}),
        body_cleared: false,
        dnd_exempt: false,
        notice: Notice::new(
            format!("test:{family}"),
            Content::text("Exact model text: é 🦀 界."),
            Attention::Wake,
        ),
        state: ItemState::InFlight,
        retired_reason: None,
        landing_kind: None,
        attempt_id: Some("attempt".into()),
        legacy_effect_id: None,
        notice_state: "unnamed".into(),
        notice_attempt_id: None,
        read_at_ms: None,
        created_at_ms: 1_700_000_000_123,
        terminal_at_ms: None,
    };
    match family {
        prefrontal_core_store::mail_notice::FAMILY => {
            item.principal = prefrontal_core_store::mail_notice::SENDER.into();
            item.source = json!({"about":{"kind":"mail","assignment_id":"assignment-1","revision":"12",
                "source":"gmail","address":"billing@example.com","count":3,"checked_at_ms":1_700_000_000_000_i64,"reference":"ref-123"}});
            let mut about = item.source["about"].clone();
            about.as_object_mut().unwrap().remove("kind");
            item.notice.content = Content::text(prefrontal_core_store::mail_notice::mail_text(
                &serde_json::from_value(about).unwrap(),
            ));
        }
        "peer_message" => {
            item.source["message_ids"] = json!(["pm_123"]);
            item.notice.content = Content::template("peer_message.medium.v1", json!({"messages":[{"pmid":"pm_123","sender":"ALF","body":"The release candidate is tagged.\nThe phone team can start testing.","urgency":"medium"}]}).as_object().unwrap().clone());
        }
        "ask_wake" | "parent_question_reminder" => {
            item.notice.content = Content::text(format!(
                "Background task `task_123` asks (request `ask_123`):\n\n{QUESTION}\n\nReply with work(show)."
            ));
        }
        "worker_notice" => {
            item.source["title"] = json!(NOTICE_TITLE);
            item.notice.content = Content::text(format!(
                "Your worker on \"Render-tree JSON\" (wi_123) sent an attention notice. It needs no reply.\n{NOTICE_TITLE}\nComparison results are ready."
            ));
        }
        "worker_completion" => {
            item.notice.content = Content::template(
                "worker_completion.notice.v1",
                json!({
                    "text": "Background task task_123 finished (completed).",
                    "payload": {
                        "source_task_id": "task_123",
                        "source_work_item_id": "wi_123",
                        "source_work_item_title": "Share render-tree measurements",
                        "outcome": "finished"
                    }
                })
                .as_object()
                .unwrap()
                .clone(),
            );
        }
        _ => {}
    }
    if family == "sidekick_answer" {
        item.source["key"] = json!("sk_123");
    }
    let fold = (family == "room_post").then(|| {
        item.source["room_fold"] =
            json!({"room_id":"rm_0000000000000001","agent_id":"agent_00000002","generation":900});
        FoldSnapshot {
            omitted_from_seq: 0,
            omitted_through_seq: 0,
            omitted_to_everyone: Vec::new(),
            covered_from_seq: 0,
            covered_through_seq: 0,
            item_id: item.item_id.clone(),
            fold: FoldIdentity {
                room_id: "rm_0000000000000001".into(),
                agent_id: "agent_00000002".into(),
                generation: 900,
            },
            room_title: Some("fleet-notices".into()),
            posts: [41, 42, 43]
                .into_iter()
                .map(|seq| FoldPost {
                    seq,
                    body: match seq {
                        41 => json!({"text":"The benchmarks are running.","replyToSeq":40}),
                        42 => json!({"text":"The gardener’s list has the new seeds.\n**Please check the planting plan.**"}),
                        _ => json!("The next build is queued."),
                    },
                    author_session_id: Some("ses_Example0000000000000000001".into()),
                    author_name: (seq != 43).then(|| "AVA".into()),
                    addressed: seq == 42,
                })
                .collect(),
        }
    });
    let prepared = PreparedItem::prepare(
        &item,
        fold.as_ref(),
        RenderMode::Idle,
        &CoreTemplates::without_store(),
        Some("ALF".into()),
    )
    .unwrap();
    (item, prepared, fold)
}

fn records(family: &str) -> Vec<WakeItem> {
    let (item, prepared, fold) = fixture(family);
    item_records(
        &item,
        fold.as_ref(),
        &prepared.body,
        false,
        &|id| {
            let mut agent = WakeAgent::new(id);
            agent.display_name = Some(
                if id == "agent_00000001" {
                    "ALF"
                } else {
                    "BIRCH"
                }
                .into(),
            );
            agent
        },
        &sender,
        &|_| Some((Some("task_123".into()), QUESTION.into())),
    )
    .unwrap()
}

const NOTICE_FAMILIES: &[&str] = &[
    "worker_queue",
    "delegated_worker_control",
    "worker_scope_stop",
    "consult_completion",
    "campaign_notice",
    "awaited_work_result",
    "ask_auto_resolved",
    prefrontal_core_store::ASK_KEPT_FOR_LATER_FAMILY,
    prefrontal_core_store::ASK_OPENED_AGAIN_FAMILY,
    "user_answer",
    "user_clarification",
    "parent_answer_to_worker",
    "user_message",
    "review",
    "room_lifecycle",
    prefrontal_core_store::room_board_proposals::FAMILY,
    "runner_head_refresh",
    "flow_digest",
    prefrontal_core_store::mail_notice::FAMILY,
    "flow_owner_notice",
    "flow_template_expiry",
    "external_event",
    "schedule",
    "owned_execution_stall",
    "follow_up_preflight_failure",
    "worker_stall_notice",
    "worker_notice",
    prefrontal_core_store::worker_escape::INBOX_FAMILY,
    "revival_notice",
    "launch_refusal_notice",
    "worktree_include_copy_notice",
    "broca_worker_notice",
    "worker_finalize_nudge",
    "undelivered_notice_followup",
    "board_correction_nudge",
    "reasoning_stop_nudge",
    "worktree_retention_notice",
    "spec_caller_notice",
    "module_notice",
    prefrontal_core_store::spend_limit_notices::INBOX_FAMILY,
    prefrontal_core_store::sidekick_progress::SPEND_PAUSE_INBOX_FAMILY,
    prefrontal_core_store::unshipped_work_notices::INBOX_FAMILY,
    prefrontal_core_store::store_set_back::INBOX_FAMILY,
    prefrontal_core_store::restored::INBOX_FAMILY,
    prefrontal_core_store::replaced_computer::SUMMARY_FAMILY,
];

#[test]
fn every_inbox_family_has_a_closed_writer_mapping() {
    let specialized = [
        ("peer_message", "peer_message"),
        ("room_post", "room_post"),
        ("ask_wake", "worker_question"),
        ("parent_question_reminder", "worker_question"),
        ("worker_completion", "work_result"),
        ("sidekick_answer", "sidekick_answer"),
        (prefrontal_core_store::inbox::chat::FAMILY, "notice"),
        (voice_call::FAMILY, "notice"),
    ];
    for row in crate::inbox::manifest::rows()
        .into_iter()
        .filter(|row| row.status == crate::inbox::manifest::Status::Moved)
    {
        assert!(
            NOTICE_FAMILIES.contains(&row.family)
                || specialized.iter().any(|(family, _)| *family == row.family),
            "unclassified family {}",
            row.family
        );
    }
    for (family, kind) in specialized
        .into_iter()
        .chain(NOTICE_FAMILIES.iter().map(|family| (*family, "notice")))
    {
        let records = records(family);
        assert_eq!(records.len(), 1, "{family}");
        assert_eq!(records[0].kind, kind, "{family}");
        assert_eq!(records[0].at, 1_700_000_000_123);
        WakeRecord::new(records).check_writer().unwrap();
    }
    assert_eq!(
        records("worker_stall_notice")[0].refs["title"],
        "Stuck work"
    );
    assert_eq!(
        records(prefrontal_core_store::unshipped_work_notices::INBOX_FAMILY)[0].refs["title"],
        "Unreleased work"
    );
    assert_eq!(
        records(prefrontal_core_store::inbox::chat::FAMILY)[0].refs,
        json!({"family":"chat_message","title":"Chat message"})
            .as_object()
            .unwrap()
            .clone()
    );
    // Chat Views recognizes a call's wake by this family.
    assert_eq!(
        records(voice_call::FAMILY)[0].refs,
        json!({"family":"voice_call","title":"Voice call"})
            .as_object()
            .unwrap()
            .clone()
    );
    assert_eq!(
        records("worker_completion")[0].refs,
        json!({"task":"task_123","run":"17","item":"wi_123"})
            .as_object()
            .unwrap()
            .clone()
    );
}

#[test]
fn fold_covers_all_post_sequences_once_and_peer_refs_keep_both_agents() {
    let room = records("room_post");
    assert_eq!(room.len(), 1);
    assert_eq!(
        room[0].refs,
        json!({"room":"rm_0000000000000001","first_seq":41,"last_seq":43})
            .as_object()
            .unwrap()
            .clone()
    );
    let peer = records("peer_message");
    assert_eq!(peer[0].refs["id"], "pm_123");
    assert_eq!(peer[0].from.as_ref().unwrap().agent_id, "agent_00000001");
    assert_eq!(
        peer[0].to.as_ref().unwrap().display_name.as_deref(),
        Some("BIRCH")
    );
}

#[test]
fn excerpts_use_event_text_instead_of_wake_framing() {
    for (family, expected) in [
        (
            "room_post",
            "AVA: The gardener’s list has the new seeds. Please check the planting plan.",
        ),
        ("ask_wake", QUESTION),
        ("parent_question_reminder", QUESTION),
        ("worker_notice", NOTICE_TITLE),
        (
            "worker_completion",
            "Share render-tree measurements — finished",
        ),
        (
            "peer_message",
            "The release candidate is tagged. The phone team can start testing.",
        ),
    ] {
        assert_eq!(records(family)[0].excerpt, expected, "{family}");
    }
}

#[test]
fn counted_room_post_excerpt_uses_the_claimed_post_instead_of_the_release_line() {
    let (mut item, _, fold) = fixture("room_post");
    let mut fold = fold.unwrap();
    fold.posts.truncate(1);
    item.principal = "core".into();
    item.notice.attention = Attention::Ride;
    item.notice.content = Content::template(
        "room_post.fold.v1",
        Map::from_iter([("room_id".into(), json!(fold.fold.room_id))]),
    );
    let templates = CoreTemplates::without_store();
    let prepared =
        PreparedItem::prepare(&item, Some(&fold), RenderMode::Idle, &templates, None).unwrap();
    let release = crate::inbox::release::render_release(
        std::slice::from_ref(&item),
        &HashMap::from([(item.item_id.clone(), Some(prepared))]),
        None,
        None,
        &templates,
    );
    assert_eq!(release.counted, [item.item_id.clone()]);
    let payload = std::str::from_utf8(&release.bytes).unwrap();
    assert!(!payload.contains("The benchmarks are running."));
    let text = crate::inbox::release::counted_excerpt(payload, &item).unwrap();
    assert_eq!(text, "- 1 message from prefrontal via room_post");
    let items = item_records(
        &item,
        Some(&fold),
        text,
        true,
        &|id| WakeAgent::new(id),
        &sender,
        &|_| None,
    )
    .unwrap();
    assert_eq!(items[0].kind, "room_post");
    assert_eq!(items[0].refs["first_seq"], 41);
    assert_eq!(items[0].refs["last_seq"], 41);
    assert_eq!(items[0].excerpt, "AVA: The benchmarks are running.");
}

#[test]
fn peer_message_excerpt_removes_the_whole_item_reference_but_keeps_the_title() {
    let (mut item, _, _) = fixture("peer_message");
    let Content::Template(content) = &mut item.notice.content else {
        panic!("expected a peer template");
    };
    let body = r#"wait on `item:agent_000000000000000a/000000a1` ("Question for Robin Example: where should the release notes go?")."#;
    content.template.slots.get_mut("messages").unwrap()[0]["body"] = json!(body);
    let items = item_records(
        &item,
        None,
        body,
        false,
        &|id| WakeAgent::new(id),
        &sender,
        &|_| None,
    )
    .unwrap();
    assert_eq!(
        items[0].excerpt,
        r#"wait ("Question for Robin Example: where should the release notes go?")."#
    );
}

#[test]
fn room_excerpt_uses_newest_post_when_none_are_addressed() {
    let (item, prepared, fold) = fixture("room_post");
    let mut fold = fold.unwrap();
    for post in &mut fold.posts {
        post.addressed = false;
    }
    let items = item_records(
        &item,
        Some(&fold),
        &prepared.body,
        false,
        &|id| WakeAgent::new(id),
        &sender,
        &|_| None,
    )
    .unwrap();
    assert_eq!(items[0].excerpt, "The next build is queued.");
}

#[test]
fn legacy_worker_notice_extracts_its_title_before_the_body() {
    let (mut item, prepared, _) = fixture("worker_notice");
    item.source.as_object_mut().unwrap().remove("title");
    let items = item_records(
        &item,
        None,
        &prepared.body,
        false,
        &|id| WakeAgent::new(id),
        &sender,
        &|_| None,
    )
    .unwrap();
    assert_eq!(items[0].excerpt, NOTICE_TITLE);
}

#[test]
fn a_structured_summary_wins_over_generic_notice_text() {
    let (mut item, _, _) = fixture("external_event");
    item.notice.content = Content::template(
        "external_event.late_result.v1",
        json!({
            "text": "Outside event from request ask_123",
            "payload": {"summary": "**The preview is ready.**"}
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    let prepared = PreparedItem::prepare(
        &item,
        None,
        RenderMode::Idle,
        &CoreTemplates::without_store(),
        None,
    )
    .unwrap();
    let items = item_records(
        &item,
        None,
        &prepared.body,
        false,
        &|id| WakeAgent::new(id),
        &sender,
        &|_| None,
    )
    .unwrap();
    assert_eq!(items[0].excerpt, "The preview is ready.");
}

#[test]
fn missing_peer_sender_never_falls_back_to_the_batch_principal() {
    let (item, prepared, _) = fixture("peer_message");
    let records = item_records(
        &item,
        None,
        &prepared.body,
        false,
        &|id| WakeAgent::new(id),
        &|_| None,
        &|_| None,
    )
    .unwrap();
    assert!(records[0].from.is_none());
    assert!(WakeRecord::new(records).check_writer().is_err());
}

#[test]
fn legacy_peer_bundle_resolves_each_sender_from_its_durable_message_row() {
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    let scratch = ScratchDir::new("wake-legacy-peer-senders");
    let path = scratch.join("store.db");
    let store = open_migrated_for_tests(&dev_descriptor(
        "wake-legacy-peer-senders",
        path.to_string_lossy(),
    ))
    .unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    for (id, sender) in [("pm_a", "agent_00000001"), ("pm_b", "agent_76543210")] {
        conn.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id)
            VALUES(?1,'sender','recipient',?1,1,?2,'agent_00000002')",rusqlite::params![id,sender]).unwrap();
    }
    assert_eq!(
        store
            .inbox_peer_sender("agent_00000002", "pm_a")
            .unwrap()
            .as_deref(),
        Some("agent_00000001")
    );
    assert!(store
        .inbox_peer_sender("agent_00000000", "pm_a")
        .unwrap()
        .is_none());
    let (mut item, _, _) = fixture("peer_message");
    item.source["message_ids"] = json!(["pm_a", "pm_b"]);
    let Content::Template(content) = &mut item.notice.content else {
        panic!()
    };
    content.template.slots["messages"] = json!([
        {"pmid":"pm_a","sender":"ALF","body":"First peer text","urgency":"medium"},
        {"pmid":"pm_b","sender":"BIRCH","body":"Second peer text","urgency":"medium"}
    ]);
    let prepared = PreparedItem::prepare(
        &item,
        None,
        RenderMode::Idle,
        &CoreTemplates::without_store(),
        None,
    )
    .unwrap();
    let build = || {
        item_records(
            &item,
            None,
            &prepared.body,
            false,
            &|id| agent(&store, id),
            &|id| peer_agent(&store, "agent_00000002", id),
            &|_| None,
        )
        .unwrap()
    };
    let records = build();
    assert_eq!(records[0].refs["id"], "pm_a");
    assert_eq!(records[0].from.as_ref().unwrap().agent_id, "agent_00000001");
    assert_eq!(records[1].refs["id"], "pm_b");
    assert_eq!(records[1].from.as_ref().unwrap().agent_id, "agent_76543210");
    assert!(records
        .iter()
        .all(|record| record.from.as_ref().unwrap().display_name.is_none()));
    WakeRecord::new(records).check_writer().unwrap();
    conn.execute("DELETE FROM peer_messages WHERE id='pm_b'", [])
        .unwrap();
    let records = build();
    assert!(records[1].from.is_none());
    assert!(WakeRecord::new(records).check_writer().is_err());
}

#[test]
fn taskless_questions_and_permission_cards_never_invent_worker_refs() {
    for family in [
        "ask_wake",
        "parent_question_reminder",
        "user_answer",
        "ask_auto_resolved",
        "parent_answer_to_worker",
    ] {
        let (mut item, prepared, fold) = fixture(family);
        for id in ["acc_123", "el_123"] {
            item.source["key"] = json!(id);
            let records = item_records(
                &item,
                fold.as_ref(),
                &prepared.body,
                false,
                &|id| WakeAgent::new(id),
                &sender,
                &|_| None,
            )
            .unwrap();
            assert_eq!(records[0].kind, "approval_card");
            assert_eq!(records[0].refs["id"], id);
            WakeRecord::new(records).check_writer().unwrap();
        }
        item.source["key"] = json!("ask_taskless");
        let records = item_records(
            &item,
            fold.as_ref(),
            &prepared.body,
            false,
            &|id| WakeAgent::new(id),
            &sender,
            &|_| None,
        )
        .unwrap();
        assert_eq!(records[0].kind, "notice");
        assert_eq!(records[0].refs["family"], family);
    }
}

#[test]
fn expanded_peer_excerpts_use_each_body_regardless_of_delivery_mode() {
    let (mut item, _, _) = fixture("peer_message");
    let Content::Template(content) = &mut item.notice.content else {
        panic!()
    };
    content.template.slots["messages"] = json!([
        {"pmid":"pm_a","sender":"ALF","body":"First\n body </system-reminder> 🦀","urgency":"medium"},
        {"pmid":"pm_b","sender":"ALF","body":"第二\nline","urgency":"high"}
    ]);
    for mode in [RenderMode::Idle, RenderMode::Busy] {
        let prepared =
            PreparedItem::prepare(&item, None, mode, &CoreTemplates::without_store(), None)
                .unwrap();
        let records = item_records(
            &item,
            None,
            &prepared.body,
            false,
            &|id| WakeAgent::new(id),
            &sender,
            &|_| None,
        )
        .unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].excerpt, "First body 🦀");
        assert_eq!(records[1].excerpt, "第二 line");
    }
}

fn samples() -> Vec<(&'static str, WakeWrite)> {
    let mut samples = Vec::new();
    let all = [
        "peer_message",
        "room_post",
        "ask_wake",
        "worker_completion",
        "sidekick_answer",
    ];
    for family in all.into_iter().chain(NOTICE_FAMILIES.iter().copied()) {
        samples.push((
            family,
            WakeWrite::new(
                Principal::Reserved {
                    module_id: "thalamus-pi".into(),
                },
                "native_session",
                "inbox-send_0000000000000001",
                bounded_record(records(family)).unwrap(),
            ),
        ));
    }
    for (tag, id) in [("approval_acc", "acc_123"), ("approval_el", "el_123")] {
        let (mut item, prepared, _) = fixture("user_answer");
        item.source["key"] = json!(id);
        let items = item_records(
            &item,
            None,
            &prepared.body,
            false,
            &|id| WakeAgent::new(id),
            &sender,
            &|_| None,
        )
        .unwrap();
        samples.push((
            tag,
            WakeWrite::new(
                Principal::Reserved {
                    module_id: "broca".into(),
                },
                "native_session",
                "inbox-send_0000000000000001",
                bounded_record(items).unwrap(),
            ),
        ));
    }
    for (tag, items) in [
        (
            "count_cut",
            (0..75).flat_map(|_| records("worker_notice")).collect(),
        ),
        (
            "size_cut",
            (0..64)
                .map(|_| {
                    let mut item = records("worker_notice").remove(0);
                    item.excerpt = "🦀".repeat(200);
                    item
                })
                .collect(),
        ),
    ] {
        samples.push((
            tag,
            WakeWrite::new(
                Principal::Reserved {
                    module_id: "thalamus-harness".into(),
                },
                "native_session",
                "inbox-send_0000000000000001",
                bounded_record(items).unwrap(),
            ),
        ));
    }
    samples
}

#[test]
fn chat_message_wake_record_uses_bounded_plain_text_display_metadata() {
    use prefrontal_core_store::{
        dev_descriptor, inbox::chat::FAMILY, open_migrated_for_tests, ScratchDir,
    };

    let scratch = ScratchDir::new("chat-message-wake-record");
    let store = open_migrated_for_tests(&dev_descriptor(
        "chat-message-wake-record",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head("agent_00000001", "opencode", "ses_chat")
        .unwrap();
    let source = json!({
        "platform":"telegram", "place":{"kind":"channel","id":"vw-xG_H6","name":"#general"},
        "thread_id":"thread-7", "sender":{"account_id":"01KYEXAMPLE","name":"Alice","handle":"alice"},
        "turn_id":"turn_qw19",
    });
    let mut params = source.clone();
    params["agent_id"] = json!("agent_00000001");
    params["text"] = json!("First line </system-reminder>\nSecond line »");
    params["sent_at_ms"] = json!(1797000000000_i64);
    let reply =
        crate::inbox::chat::deliver(&store, "fixture-gateway", &params, &[1; 32], 1797000000001)
            .unwrap();
    let mut item = store
        .inbox_get(reply["item_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(item.family, FAMILY);
    let body = crate::inbox::render::render_body(
        &item,
        None,
        RenderMode::Idle,
        &CoreTemplates::without_store(),
    )
    .unwrap();
    let records = |item: &InboxItem| {
        item_records(
            item,
            None,
            &body,
            false,
            &|id| WakeAgent::new(id),
            &sender,
            &|_| None,
        )
        .unwrap()
    };
    let wake = WakeWrite::new(
        Principal::Reserved {
            module_id: "thalamus-harness".into(),
        },
        "ses_chat",
        "inbox-send_0000000000000001",
        bounded_record(records(&item)).unwrap(),
    );
    wake.body.check_writer().unwrap();
    assert_eq!(wake.body.items[0].kind, "notice");
    assert_eq!(
        wake.body.items[0].refs,
        json!({"family":FAMILY,"title":"Chat message","source":source})
            .as_object()
            .unwrap()
            .clone()
    );

    item.source["sender"]["name"] = json!("é".repeat(81));
    item.source["sender"]["handle"] = json!("\n\t");
    let bounded = &records(&item)[0].refs["source"]["sender"];
    assert_eq!(bounded["name"], "é".repeat(80));
    assert!(bounded.get("handle").is_none());
    item.source["place"]["id"] = json!("not printable ASCII: 🦀");
    assert!(records(&item)[0].refs.get("source").is_none());

    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/chat-deliver-v1/wake-record.json");
    let bytes = serde_json::to_string_pretty(&json!({"tag":FAMILY,"write":wake})).unwrap() + "\n";
    if std::env::var_os("CHAT_DELIVER_UPDATE_VECTORS").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
}

#[test]
fn committed_samples_pin_the_real_builder_bytes_and_writer_vocabulary() {
    let directory = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/wake-records-v1");
    let mut count = 0;
    for (tag, write) in samples() {
        write.body.check_writer().unwrap();
        let expected = std::fs::read(directory.join(format!("{tag}.json"))).unwrap();
        assert_eq!(
            serde_jcs::to_vec(&json!({"tag":tag,"write":write})).unwrap(),
            expected,
            "{tag}"
        );
        count += 1;
    }
    assert!(count > 40);
}

#[test]
fn release_counted_member_excerpt_is_its_existing_count_line() {
    let (item, _, _) = fixture("worker_notice");
    let payload="Do-not-disturb has ended. 2 messages arrived while it was on.\nNot shown in full:\n- 2 messages from agent_00000001 via worker_notice";
    let text = crate::inbox::release::counted_excerpt(payload, &item).unwrap();
    let records = item_records(
        &item,
        None,
        text,
        true,
        &|id| WakeAgent::new(id),
        &sender,
        &|_| None,
    )
    .unwrap();
    assert_eq!(
        records[0].excerpt,
        "- 2 messages from agent_00000001 via worker_notice"
    );
    assert!(!records[0].excerpt.contains(NOTICE_TITLE));
}

#[test]
#[ignore = "records local consumer samples only when explicitly requested"]
fn record_local_samples() {
    use sha2::{Digest, Sha256};
    let directory = std::env::var_os("WAKE_RECORD_SAMPLES_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/wake-records-v1")
        });
    std::fs::create_dir_all(&directory).unwrap();
    let mut sums = String::new();
    for (tag, write) in samples() {
        write
            .check(&Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            })
            .unwrap();
        let bytes = serde_jcs::to_vec(&json!({"tag":tag,"write":write})).unwrap();
        let name = format!("{tag}.json");
        std::fs::write(directory.join(&name), &bytes).unwrap();
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    // Keep the published sample for readers that still support the old planner.
    let sums_path = directory.join("SHA256SUMS");
    if let Ok(previous) = std::fs::read_to_string(&sums_path) {
        for line in previous
            .lines()
            .filter(|line| line.ends_with("  wake_planner.json"))
        {
            sums.push_str(line);
            sums.push('\n');
        }
    }
    std::fs::write(sums_path, sums).unwrap();
}
