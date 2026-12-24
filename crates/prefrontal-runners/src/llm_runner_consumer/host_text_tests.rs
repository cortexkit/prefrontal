use crate::llm_runner_consumer::{
    read_page_from_wire_value, read_snapshot_from_page, runner_host_display_part,
    wire_content_to_page_part, LlmRunnerReadPagePart,
};
use cortexkit_role_llm_runner::{display::DisplayRow, read::ReadPage};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;

use crate::test_support::{host_frame_lists, steer_frame_claude_code};

pub fn sample(name: &str) -> Vec<u8> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/host-text-v1");
    std::fs::read(root.join(name)).unwrap_or_else(|err| panic!("{name}: {err}"))
}

#[test]
fn host_text_recording_checksums_are_pinned() {
    let manifest = sample("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "6a5ea0c49896211bef2c6eaab7f342eb18a3a454279c5cdafca55b66047e0056"
    );
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(sample(name))),
            expected,
            "{name}"
        );
    }
}

#[test]
fn host_frame_list_snapshot_counts_each_verified_words_part() {
    let entry = crate::test_support::steer_frame_claude_code::frame_json(include_str!(
        "../../../../test-vectors/host-frames-llm-runner-0.9.7/two-frames-read.json"
    ));
    let page = read_page_from_wire_value(json!({
        "messages": [entry], "history_version": 1, "incarnation": "host-frame-list"
    }))
    .unwrap();
    let snapshot = read_snapshot_from_page(page);
    let words: Vec<_> = snapshot
        .messages
        .iter()
        .filter(|row| row.role == "user")
        .map(|row| row.parts.as_slice())
        .collect();
    assert_eq!(
        words,
        [
            [CanonicalPart::Text {
                text: "Try the blue dial. ".into()
            }]
            .as_slice(),
            [CanonicalPart::Text {
                text: "Leave the brass latch open.".into()
            }]
            .as_slice(),
        ]
    );
}

#[test]
fn host_frame_list_recording_checksums_are_pinned() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/host-frames-llm-runner-0.9.7");
    let manifest = std::fs::read(root.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "cd18e8bfd9582f36eb799915b6fa3d7155f7665760a276eda4f8b7c2951a5110"
    );
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

#[test]
fn recorded_host_frames_worker_confirms_each_person_message() {
    use crate::llm_runner_consumer::{steer_delivered_in_transcript, PendingSteer};
    use steer_frame_claude_code::{HEAD, TAIL};

    for case in host_frame_lists::recorded_host_frames() {
        let at = case.entry["written_at"].as_i64().unwrap();
        let page = read_page_from_wire_value(json!({
            "messages": [case.entry], "history_version": 1, "incarnation": "host-frames-v1"
        }))
        .unwrap_or_else(|err| panic!("{}: {err}", case.name));
        let words = case.words.unwrap().iter().map(|(_, text)| (*text, true));
        for (text, delivered) in words.chain([("echo: hi", false), (HEAD, false), (TAIL, false)]) {
            let pending = PendingSteer {
                request: json!({"prompt":text}),
                ..Default::default()
            };
            assert_eq!(
                steer_delivered_in_transcript(&pending, Some(at), &page).unwrap(),
                delivered,
                "{}: {text:?}",
                case.name
            );
        }
    }
}

#[test]
fn host_text_read_samples_are_not_canonical_words() {
    for (name, role, code) in [
        ("opencode2-read.json", "synthetic", None),
        ("claude-code-read.json", "user", Some("safety_stop_note")),
    ] {
        // The recording is a single read entry, not a whole page.
        let entry: Value = serde_json::from_slice(&sample(name)).unwrap();
        let text = entry["message"][if role == "synthetic" {
            "text"
        } else {
            "content"
        }]
        .as_str()
        .unwrap()
        .to_owned();
        let wire = json!({
            "messages": [entry], "history_version": 0,
            "incarnation": "host-text-v1", "lineage_state": {}
        });
        let typed: ReadPage = serde_json::from_value(wire.clone()).unwrap();
        let [entry] = typed.messages.as_slice() else {
            panic!("{name}: expected one read entry");
        };
        entry.check_host_parts(role, &["0"]).unwrap();
        let [part] = entry.host_parts.as_slice() else {
            panic!("{name}: expected one host part");
        };
        assert_eq!(part.part, "0", "{name}");
        assert_eq!(part.host_code.as_deref(), code, "{name}");

        let page = read_page_from_wire_value(wire).unwrap();
        assert_eq!(page.messages.len(), 1, "{name}");
        assert_eq!(
            page.messages[0].mid.as_deref(),
            Some(entry.mid.as_str()),
            "{name}"
        );
        assert_eq!(
            page.messages[0].parts,
            [LlmRunnerReadPagePart::Host {
                kind: "text".into(),
                text,
                host_code: code.map(str::to_owned),
            }],
            "{name}"
        );
        let snapshot = read_snapshot_from_page(page);
        assert_eq!(snapshot.messages.len(), 1, "{name}");
        assert!(snapshot.messages[0].parts.is_empty(), "{name}");
    }
}

#[test]
fn transcript_read_keeps_plain_string_user_words() {
    let recording: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/claude-code-attest-v1/tag-read.json"
    ))
    .unwrap();
    let page = read_page_from_wire_value(json!({
        "messages": [recording["entry"]], "history_version": 0, "incarnation": "test"
    }))
    .unwrap();
    let snapshot = read_snapshot_from_page(page);
    assert_eq!(snapshot.messages.len(), 1);
    assert_eq!(snapshot.messages[0].role, "user");
    assert_eq!(
        snapshot.messages[0].parts,
        [CanonicalPart::Text {
            text: "[[script:plain]] the person's original words".into(),
        }]
    );
}

#[test]
fn transcript_read_preserves_array_content() {
    let page = read_page_from_wire_value(json!({
        "messages": [{"mid": "array-entry", "ordinal": 1, "message": {
            "role": "user", "content": [{"type": "text", "text": "first"},
                {"type": "text", "text": "second"}]
        }}], "history_version": 0, "incarnation": "test"
    }))
    .unwrap();
    let snapshot = read_snapshot_from_page(page);
    assert_eq!(snapshot.messages.len(), 1);
    assert_eq!(
        snapshot.messages[0].parts,
        ["first", "second"].map(|text| CanonicalPart::Text { text: text.into() })
    );
}

#[test]
fn host_text_display_samples_keep_the_host_mark() {
    for (name, role, code) in [
        ("opencode2-display.json", "synthetic", None),
        ("claude-code-display.json", "user", Some("safety_stop_note")),
    ] {
        let row: DisplayRow = serde_json::from_slice(&sample(name)).unwrap();
        let display = serde_json::to_value(row).unwrap();
        assert_eq!(display["role"], role, "{name}");
        let [part] = display["parts"].as_array().unwrap().as_slice() else {
            panic!("{name}: expected one display part");
        };
        assert_eq!(part["part"], "0", "{name}");
        assert_eq!(part["host"], true, "{name}");
        assert_eq!(part["host_code"].as_str(), code, "{name}");
        let text = display["text"].as_str().unwrap();
        let host_code = code.map(str::to_owned);
        assert_eq!(
            wire_content_to_page_part(part.clone()),
            Some(LlmRunnerReadPagePart::Host {
                kind: "text".into(),
                text: text.into(),
                host_code: host_code.clone(),
            }),
            "{name}"
        );
        let rendered = runner_host_display_part(role, "text", text, &host_code).unwrap();
        assert_eq!(rendered["host"], true, "{name}");
        assert_eq!(rendered["host_code"].as_str(), code, "{name}");
        assert_eq!(rendered["text"], text, "{name}");
    }
}

#[test]
fn steer_frame_claude_code_recording_checksums_are_pinned() {
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/steer-frame-claude-code-v2");
    let manifest = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest.as_bytes())),
        "270d7556e9da5aeaa89d39bd90f6a5a6afa3afe53b759877c49433f417a53fad"
    );
    assert_eq!(manifest.lines().count(), 22);
    for line in manifest.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
    assert_eq!(steer_frame_claude_code::HEAD.len(), 52);
    assert_eq!(steer_frame_claude_code::TAIL.len(), 232);
}

#[test]
fn steer_frame_claude_code_wire_entry_keeps_the_person_and_send_ids() {
    for sample in steer_frame_claude_code::steer_frames() {
        let entry: cortexkit_role_llm_runner::read::ReadMessage =
            serde_json::from_value(sample.entry).unwrap();
        assert_eq!(entry.role.as_deref(), Some("user"));
        assert_eq!(entry.sender.as_deref(), Some("occipital"));
        assert_eq!(entry.send_id.unwrap(), format!("steer-{}", sample.number));
        assert_eq!(
            entry.client_message_id.unwrap(),
            format!("client-steer-{}", sample.number)
        );
        assert_eq!(entry.message["role"], "system");
        assert!(entry.host_frame.is_some(), "steer-{}", sample.number);
    }
}
