use super::*;
use cortexkit_role_llm_runner::read::ReadPage;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

fn user_reply(text: &str, files: Value, skills: Value, part: u32) -> TagReadReply {
    serde_json::from_value(json!({
        "entry": {
            "ordinal": 1,
            "mid": "native-message",
            "role": "user",
            "sender": "occipital",
            "client_message_id": "app-message",
            "message": {
                "id": "native-message",
                "type": "user",
                "metadata": {},
                "time": {"created": 1794713008072_u64},
                "text": text,
                "files": files,
                "skills": skills
            }
        },
        "part": part
    }))
    .unwrap()
}

fn file() -> Value {
    json!({"mime":"application/octet-stream", "source":{"type":"inline"}, "name":"a.bin", "data":"AA=="})
}

fn validate(reply: TagReadReply, harness: &str) -> Result<VerifiedWords, ErrorBody> {
    validate_row(
        reply,
        &json!({"senders":[
            {"module":"occipital", "person":true},
            {"module":prefrontal_core::MODULE_ID, "person":true},
            {"module":prefrontal_core::identity::LEGACY_MODULE_ID, "person":true}
        ]}),
        serializer_profile_for_harness(harness),
    )
}

fn words(part_index: usize, text: &str) -> VerifiedWords {
    VerifiedWords::UserMessage {
        message_id: "app-message".into(),
        part_index,
        text: text.into(),
    }
}

#[test]
fn opencode_v2_attests_plain_user_text() {
    let reply = user_reply("Just the user's text.", json!([]), json!([]), 0);
    assert_eq!(
        validate(reply.clone(), "opencode2").unwrap(),
        words(0, "Just the user's text.")
    );
    assert_eq!(
        validate(reply, "unknown-harness").unwrap_err().code,
        "attest_not_text"
    );
}

#[test]
fn opencode_v2_attests_text_but_not_the_following_file() {
    let mut reply = user_reply("User text with a file.", json!([file()]), json!([]), 0);
    assert_eq!(
        validate(reply.clone(), "opencode2").unwrap(),
        words(0, "User text with a file.")
    );
    reply.part = 1;
    assert_eq!(
        validate(reply, "opencode2").unwrap_err().code,
        "attest_not_text"
    );
}

#[test]
fn opencode_v2_attests_user_text_after_the_skill() {
    let mut reply = user_reply(
        "User text after the skill.",
        json!([]),
        json!([{"name":"fixture", "text":"Text supplied by the skill."}]),
        1,
    );
    assert_eq!(
        validate(reply.clone(), "opencode2").unwrap(),
        words(1, "User text after the skill.")
    );
    reply.part = 0;
    assert_eq!(
        validate(reply, "opencode2").unwrap_err().code,
        "attest_not_text"
    );
}

#[test]
fn opencode_v2_empty_text_does_not_occupy_the_files_position() {
    let reply = user_reply("", json!([file()]), json!([]), 0);
    assert_eq!(
        validate(reply, "opencode2").unwrap_err().code,
        "attest_not_text"
    );
}

fn recordings_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/opencode2-attest-v1")
}

#[test]
fn opencode_v2_attest_recording_checksums_are_pinned() {
    let root = recordings_dir();
    let manifest = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest.as_bytes())),
        "c99cd15444b2ac55e7638a41e53afcbae79dd164586637cfb234a2468b5ce12e"
    );
    assert_eq!(manifest.lines().count(), 21);
    for line in manifest.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

fn recorded_replies(case: &str, part: u32) -> [TagReadReply; 2] {
    let root = recordings_dir();
    let read = |op: &str| -> Value {
        let name = format!("{case}.{op}.reply.json");
        serde_json::from_slice(&std::fs::read(root.join(&name)).unwrap()).expect(&name)
    };
    let answer = read("tag-read");
    let page = read("read");
    assert_eq!(answer["entry"], page["messages"][0]);
    let answer: TagReadReply = serde_json::from_value(answer).unwrap();
    let page: ReadPage = serde_json::from_value(page).unwrap();
    let [entry] = page.messages.try_into().unwrap();
    assert_eq!(answer.part, part);
    assert!(!answer.host);
    [answer, TagReadReply::new(entry, part)]
}

#[test]
fn opencode_v2_attest_recorded_text_only() {
    for reply in recorded_replies("text-only", 0) {
        assert_eq!(
            reply.entry.sender.as_deref(),
            Some(prefrontal_core::identity::LEGACY_MODULE_ID)
        );
        assert_eq!(reply.entry.send_id.as_deref(), Some("attest-text"));
        assert!(reply.entry.client_message_id.is_none());
        assert_eq!(
            validate(reply, "opencode2").unwrap_err().code,
            "attest_client_message_id_missing"
        );
    }
}

const PHOTO_PLACEHOLDER: &str =
    "[media not shown: kind=image mime=image/png bytes=70 sha256=497790947d46 reason=not_requested]";

#[test]
fn opencode_v2_attest_recorded_text_and_photo() {
    for reply in recorded_replies("text-and-photo", 0) {
        assert_eq!(
            reply.entry.sender.as_deref(),
            Some(prefrontal_core::identity::LEGACY_MODULE_ID)
        );
        assert_eq!(reply.entry.send_id.as_deref(), Some("attest-photo"));
        assert!(reply.entry.client_message_id.is_none());
        assert_eq!(
            reply.entry.message["files"][0],
            json!({"type":"text", "text": PHOTO_PLACEHOLDER})
        );
        assert_eq!(
            validate(reply, "opencode2").unwrap_err().code,
            "attest_client_message_id_missing"
        );
    }
}

#[test]
fn opencode_v2_attest_recorded_app_text_only() {
    for reply in recorded_replies("app-text-only", 0) {
        assert_eq!(reply.entry.sender.as_deref(), Some("occipital"));
        assert_eq!(
            validate(reply, "opencode2").unwrap(),
            VerifiedWords::UserMessage {
                message_id: "app-message-text-1".into(),
                part_index: 0,
                text: "ATTEST_APP_TEXT the person's words from the app.".into(),
            }
        );
    }
}

#[test]
fn opencode_v2_attest_recorded_app_text_and_photo() {
    for mut reply in recorded_replies("app-text-and-photo", 0) {
        assert_eq!(reply.entry.sender.as_deref(), Some("occipital"));
        assert_eq!(
            reply.entry.message["files"][0],
            json!({"type":"text", "text": PHOTO_PLACEHOLDER})
        );
        assert_eq!(
            validate(reply.clone(), "opencode2").unwrap(),
            VerifiedWords::UserMessage {
                message_id: "app-message-photo-1".into(),
                part_index: 0,
                text: "ATTEST_APP_PHOTO the person's photo from the app.".into(),
            }
        );
        reply.part = 1;
        assert_eq!(
            validate(reply, "opencode2").unwrap_err().code,
            "attest_not_text"
        );
    }
}

#[test]
fn opencode_v2_attest_accepts_literal_user_text_that_looks_like_a_media_placeholder() {
    let reply = user_reply(PHOTO_PLACEHOLDER, json!([]), json!([]), 0);
    assert_eq!(
        validate(reply, "opencode2").unwrap(),
        words(0, PHOTO_PLACEHOLDER)
    );
}

#[test]
fn opencode_v2_attest_recorded_skill_then_text() {
    let text = "ATTEST_AFTER_SKILL the row's own words.";
    for reply in recorded_replies("skill-then-text", 1) {
        assert!(reply.entry.sender.is_none());
        assert!(reply.entry.send_id.is_none());
        assert!(reply.entry.client_message_id.is_none());
        assert_eq!(
            opencode_v2_user_text(&reply.entry.message, 1).as_deref(),
            Some(text)
        );
        assert_eq!(
            validate(reply, "opencode2").unwrap_err().code,
            "attest_not_person_message"
        );
    }
}
