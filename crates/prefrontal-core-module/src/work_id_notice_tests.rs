use prefrontal_core::ask::store::AskStore as _;
use prefrontal_core::ask::types::RecordAskInput;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::json;

use super::*;
use crate::codemode_head_runtime::ProgramReply;

const MISSING_WI: &str = "wi_1111111111111111";
const MISSING_BG: &str = "bg_2222222222222222";
const MISSING_ASK: &str = "ask_3333333333333333";

fn test_store(label: &str) -> (AlfonsoCoreStore, std::path::PathBuf) {
    let scratch = prefrontal_test_support::ScratchDir::new(label);
    let path = scratch.path().join("store.sqlite");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let store = open_migrated_for_tests(&dev_descriptor(
        &format!("work-id-notice-{label}-{}-{nanos}", std::process::id()),
        path.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    (store, path)
}

fn seed_task(path: &std::path::Path, id: &str) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated)
         VALUES(?1,'completed',1,1)",
        [id],
    )
    .unwrap();
}

fn seed_item(path: &std::path::Path, id: &str) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
         VALUES(?1,'task','Item','open',1,1)",
        [id],
    )
    .unwrap();
}

fn seed_ask(store: &AlfonsoCoreStore, id: &str) {
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": id,
        "recipientKind": "user",
        "askerSessionID": "ses_asker",
        "question": "Proceed?"
    }))
    .unwrap();
    store.record(&input).unwrap();
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| value.to_string()).collect()
}

#[test]
fn only_exact_sixteen_hex_tokens_match() {
    let good = "wi_0123456789abcdef bg_0123456789abcdef ask_0123456789abcdef";
    assert_eq!(
        candidate_ids(&[good]),
        strings(&[
            "wi_0123456789abcdef",
            "bg_0123456789abcdef",
            "ask_0123456789abcdef"
        ])
    );

    let bad = concat!(
        "wi_0123456789abcde wi_0123456789abcdef0 ",
        "bg_123 bg_0123456789abcdeg bg_0123456789abcdeg0 ",
        "ask_zzzzzzzzzzzzzzzz ask_0123456789ABCDEF WI_0123456789abcdef ",
        "xwi_0123456789abcdef my_wi_0123456789abcdef _bg_0123456789abcdef ",
        "wi_0123456789abcdef_extra wi_0123456789abcdefg",
    );
    assert!(
        candidate_ids(&[bad]).is_empty(),
        "{:?}",
        candidate_ids(&[bad])
    );
}

#[test]
fn punctuation_boundaries_code_blocks_and_links_count() {
    let fenced =
        "Start wi_0123456789abcdef, (bg_0123456789abcdef):\n```\n\"ask_0123456789abcdef\"\n```";
    let links = "See [ask_fedcba9876543210](https://host.test/wi_0123456789abcdef?x=1) and `bg_0123456789abcdef`.";
    assert_eq!(
        candidate_ids(&[fenced, links]),
        strings(&[
            "wi_0123456789abcdef",
            "bg_0123456789abcdef",
            "ask_0123456789abcdef",
            "ask_fedcba9876543210",
        ])
    );
}

#[test]
fn singular_plural_and_five_missing_cap_use_appearance_order() {
    let (store, path) = test_store("cap");
    let known: Vec<String> = (0..6).map(|n| format!("wi_{:016x}", n + 1)).collect();
    for id in &known {
        seed_item(&path, id);
    }
    seed_task(&path, "bg_9999999999999999");
    seed_ask(&store, "ask_9999999999999999");

    // Known ids in front don't consume the five-name budget, and a repeated
    // missing id is named only once.
    let missing: Vec<String> = (0..7).map(|n| format!("bg_{:016x}", n + 1)).collect();
    let known_words = known.join(" ");
    let message = format!(
        "{known_words} {} ask_9999999999999999 bg_9999999999999999",
        missing.join(" ")
    );
    let mut full_text = format!("{message} again {}", missing[0]);
    let ids = candidate_ids(&[full_text.as_str()]);
    assert_eq!(ids.len(), 15, "distinct candidates found: {ids:?}");
    let line = missing_line(&store, &ids).unwrap();
    assert_eq!(
        line,
        format!(
            "This computer has no {}. If you wrote them from memory, look them up and correct them.",
            missing[..5].join(", ")
        )
    );

    full_text.clear();
    full_text.push_str("Known bg_9999999999999999 and missing bg_00000000000000ee.");
    let ids = candidate_ids(&[full_text.as_str()]);
    assert_eq!(
        missing_line(&store, &ids).unwrap(),
        "This computer has no bg_00000000000000ee. If you wrote it from memory, look it up and correct it."
    );
    assert!(missing_line(&store, &candidate_ids(&[known_words.as_str()])).is_none());
}

#[test]
fn failed_store_read_changes_no_reply_text() {
    let (store, path) = test_store("read-failure");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("ALTER TABLE work_items RENAME TO work_items_gone")
        .unwrap();
    drop(conn);

    let args = json!({"message": format!("See {MISSING_WI}")});
    let mut text = "delivered pmid=pm_1".to_owned();
    append_peer_send_notice(&store, &args, &mut text);
    assert_eq!(text, "delivered pmid=pm_1");

    let ask_args = json!({"action": "create", "question": format!("{MISSING_WI}?")});
    let mut ask_text = "ask_1 · filed".to_owned();
    append_ask_notice(&store, &ask_args, &mut ask_text);
    assert_eq!(ask_text, "ask_1 · filed");

    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("ALTER TABLE work_items_gone RENAME TO work_items")
        .unwrap();
}

#[test]
fn ask_notice_checks_create_update_append_text_only_for_those_actions() {
    let (store, _path) = test_store("ask-fields");

    let create = json!({"action": "create", "question": format!("Use {MISSING_WI}?"), "context": format!("Link https://example.com/{MISSING_BG}")});
    let mut text = "ask_1 · parked".to_owned();
    append_ask_notice(&store, &create, &mut text);
    assert_eq!(
        text,
        format!(
            "ask_1 · parked\nThis computer has no {MISSING_WI}, {MISSING_BG}. If you wrote them from memory, look them up and correct them."
        )
    );

    let update = json!({"action": "update", "question": format!("Form {MISSING_ASK}"), "questions": [{"title": format!("Part {MISSING_WI}")}]});
    let mut text = "ask_1 · updated".to_owned();
    append_ask_notice(&store, &update, &mut text);
    assert!(
        text.contains(MISSING_ASK) && text.contains(MISSING_WI),
        "{text}"
    );

    let append = json!({"action": "append", "text": format!("More on {MISSING_BG}")});
    let mut text = "ask_1 · appended".to_owned();
    append_ask_notice(&store, &append, &mut text);
    assert!(text.ends_with(&format!("This computer has no {MISSING_BG}. If you wrote it from memory, look it up and correct it.")), "{text}");

    // Non-create/update/append actions and person-supplied fields are not checked.
    let dismiss =
        json!({"action": "dismiss", "id": MISSING_ASK, "resolution": format!("Done {MISSING_WI}")});
    let mut text = "ask_1 · dismissed".to_owned();
    append_ask_notice(&store, &dismiss, &mut text);
    assert_eq!(text, "ask_1 · dismissed");

    let read = json!({"action": "read", "id": MISSING_ASK, "query": MISSING_WI});
    let mut text = "entries".to_owned();
    append_ask_notice(&store, &read, &mut text);
    assert_eq!(text, "entries");

    // Attachments are paths/URLs metadata, not message prose.
    let with_attachment = json!({"action": "create", "question": "Proceed?", "attachments": [format!("https://example.com/{MISSING_WI}")]});
    let mut text = "ask_1 · parked".to_owned();
    append_ask_notice(&store, &with_attachment, &mut text);
    assert_eq!(text, "ask_1 · parked");
}

#[test]
fn say_reply_appends_line_only_on_success_and_keeps_structured() {
    let (store, _path) = test_store("say-reply");
    let ok = prefrontal_core_module::tool_result_pages::result(
        "sent".to_owned(),
        None,
        Some(json!({"warning": "kept"})),
    );
    let args = json!({"text": format!("About {MISSING_WI}")});
    let answered = say_reply(&store, &args, ok);
    assert_eq!(answered["isError"], json!(false));
    assert_eq!(
        answered["content"][0]["text"].as_str().unwrap(),
        format!("sent\nThis computer has no {MISSING_WI}. If you wrote it from memory, look it up and correct it.")
    );
    assert_eq!(answered["structuredContent"], json!({"warning": "kept"}));

    let err = prefrontal_core_module::tool_result_pages::result(
        "refused".to_owned(),
        Some("say_failed"),
        None,
    );
    let answered = say_reply(&store, &args, err.clone());
    assert_eq!(answered, err, "refused say reply must be untouched");
}

#[test]
fn room_post_notice_only_for_applied_room_posts() {
    let (store, _path) = test_store("room-post-reply");
    let args = json!({"action": "post", "text": format!("Read {MISSING_BG}")});

    let mut applied = ProgramReply::text("posted seq 4".to_owned());
    append_room_post_notice(&store, "room", &args, false, &mut applied);
    assert_eq!(
        applied.text,
        format!("posted seq 4\nThis computer has no {MISSING_BG}. If you wrote it from memory, look it up and correct it.")
    );
    assert_eq!(applied.error_code(), None);

    for (tool, args, external, initial) in [
        (
            "room",
            json!({"action": "create", "text": MISSING_BG}),
            false,
            "Room created",
        ),
        (
            "meeting",
            json!({"action": "post", "text": MISSING_BG}),
            false,
            "posted seq 1",
        ),
        (
            "room",
            args.clone(),
            false,
            "Not applied: room rm rejected this post.",
        ),
        (
            "room",
            args.clone(),
            false,
            "Error: room post requires room_id.",
        ),
    ] {
        let mut reply = ProgramReply::text(initial.to_owned());
        let before = reply.text.clone();
        append_room_post_notice(&store, tool, &args, external, &mut reply);
        assert_eq!(reply.text, before, "unexpected change for {tool} {initial}");
    }

    let external_args =
        json!({"action": "post", "room_id": "ext:room1", "text": format!("{MISSING_ASK}")});
    let mut external_reply = ProgramReply::text("Posted in ext:room1 as m1.".to_owned());
    append_room_post_notice(&store, "room", &external_args, true, &mut external_reply);
    assert!(external_reply.text.contains(MISSING_ASK));
}
