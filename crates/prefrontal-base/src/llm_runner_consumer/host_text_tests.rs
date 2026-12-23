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

fn sample(name: &str) -> Vec<u8> {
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
fn host_frame_list_transcript_and_worker_readers_use_only_verified_parts() {
    use crate::llm_runner_consumer::{
        full_message, service_items::runner_transcript_page, steer_delivered_in_transcript,
        PendingSteer,
    };
    use crate::work_view_render::transcript::render_message;
    use crate::worker_liveness::last_user_is_finalizing;

    for case in host_frame_lists::host_frame_lists() {
        let at = case.entry["written_at"].as_i64();
        let page = read_page_from_wire_value(json!({
            "messages": [&case.entry], "history_version": 1, "incarnation": "host-frame-list"
        }));
        let Some(expected) = case.words else {
            assert!(page.is_err(), "{}", case.name);
            continue;
        };
        let page = page.unwrap();
        let [row] = page.messages.as_slice() else {
            panic!("{}", case.name)
        };
        let ordinal = row.ordinal;
        assert_eq!(row.person_message_count(), expected.len(), "{}", case.name);
        let full = full_message::message_page(&page.messages, ordinal).unwrap();
        let shown = render_message(&full, "worker", ordinal.try_into().unwrap(), 0).unwrap();
        assert_eq!(
            shown.matches("[added by the host, not the person]").count(),
            expected.len() * 2
        );
        assert!(shown.contains("The dial is unlocked."));
        let compact = runner_transcript_page(page.clone());
        let compact_row = &compact["messages"][0];
        assert_eq!(compact["messages"].as_array().unwrap().len(), 1);
        assert_eq!(
            compact_row["text"],
            expected.iter().map(|(_, text)| *text).collect::<String>()
        );
        // The compact transcript folds results into their calls but the exact
        // read still shows the tool result in its stored position.
        assert_eq!(full["messages"][0]["parts"][0]["type"], "tool");
        if case.name.starts_with("bad-tail") {
            let raw = &case.entry["message"]["content"][2]["text"];
            assert_eq!(compact_row["parts"][1]["text"], *raw);
            assert_eq!(full["messages"][0]["parts"][4]["text"], *raw);
            assert!(shown.contains("\nTry the blue dial. \n"));
            assert!(shown.contains(&format!(
                "[unverified: may include text the host added; not quoted as the person's words]\n{}",
                raw.as_str().unwrap()
            )));
        }
        let snapshot = read_snapshot_from_page(page.clone());
        let person: Vec<_> = snapshot
            .messages
            .iter()
            .filter(|row| row.role == "user")
            .collect();
        assert_eq!(person.len(), expected.len());
        let linked_parts = compact_row["parts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["messageId"].is_string());
        for ((row, (_, words)), linked_part) in person.iter().zip(expected).zip(linked_parts) {
            assert_eq!(
                row.parts,
                [CanonicalPart::Text {
                    text: (*words).into()
                }]
            );
            assert_eq!(row.message_id.as_deref(), linked_part["messageId"].as_str());
            assert!(shown.contains(*words));
        }
        for text in [
            "Try the blue dial. ",
            "Leave the brass latch open.",
            "The dial is unlocked.",
        ] {
            let pending = PendingSteer {
                request: json!({"prompt":text}),
                ..Default::default()
            };
            assert_eq!(
                steer_delivered_in_transcript(&pending, at, &page).unwrap(),
                expected.iter().any(|(_, words)| *words == text)
            );
            assert_eq!(
                last_user_is_finalizing(&snapshot.messages, text),
                expected.last().is_some_and(|(_, words)| *words == text)
            );
        }
    }
}

#[test]
fn recorded_host_frames_exact_transcript_separates_person_host_and_tool() {
    use crate::llm_runner_consumer::full_message;
    use crate::work_view_render::transcript::render_message;
    use steer_frame_claude_code::{HEAD, TAIL};

    for case in host_frame_lists::recorded_host_frames() {
        let ordinal = case.entry["ordinal"].as_u64().unwrap();
        let page = read_page_from_wire_value(json!({
            "messages": [case.entry], "history_version": 1, "incarnation": "host-frames-v1"
        }))
        .unwrap_or_else(|err| panic!("{}: {err}", case.name));
        let full = full_message::message_page(&page.messages, ordinal).unwrap();
        let shown = render_message(&full, "worker", ordinal.try_into().unwrap(), 0).unwrap();
        assert!(
            shown.starts_with(&format!("[{ordinal}] user ·")),
            "{}",
            case.name
        );

        let mut blocks = Vec::new();
        let words = case.words.unwrap();
        if words.len() == 2 {
            blocks.push("T: result\noutput: echo: hi".to_owned());
        }
        for (part, text) in words {
            // The first frame in the merged entry includes an inter-part newline.
            let newline = if *part == 1 { "\n" } else { "" };
            blocks.extend([
                format!("[added by the host, not the person]\n{HEAD}"),
                (*text).to_owned(),
                format!("[added by the host, not the person]\n{TAIL}{newline}"),
            ]);
        }
        assert_eq!(
            shown.split_once('\n').unwrap().1,
            blocks.join("\n"),
            "{}",
            case.name
        );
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

#[test]
fn steer_frame_claude_code_snapshot_and_transcripts_separate_person_and_host_text() {
    use crate::llm_runner_consumer::{full_message, service_items::runner_transcript_page};
    use crate::work_view_render::transcript::{render_for_item, render_message};
    use steer_frame_claude_code::{HEAD, TAIL};

    for sample in steer_frame_claude_code::steer_frames() {
        let frame = format!("{HEAD}{}{TAIL}", sample.words);
        for (entry, role, text) in [
            (sample.entry.clone(), "user", sample.words.as_str()),
            (sample.without_host_frame(), "system", frame.as_str()),
        ] {
            let page = read_page_from_wire_value(json!({
                "messages": [entry], "history_version": 1, "incarnation": "steer-frames"
            }))
            .unwrap();
            let [row] = page.messages.as_slice() else {
                panic!("steer-{}: expected one row", sample.number);
            };
            assert_eq!(row.role, role, "steer-{}", sample.number);
            assert!(!row.notice);
            assert_eq!(row.mid.as_deref(), sample.entry["mid"].as_str());
            assert_eq!(row.created_at_ms, sample.entry["written_at"].as_i64());
            let full = full_message::message_page(&page.messages, row.ordinal).unwrap();
            assert_eq!(full["messages"][0]["role"], role);
            let full_parts = &full["messages"][0]["parts"];
            if role == "user" {
                let (_, fact) = row.host_frame.as_ref().unwrap();
                assert_eq!(
                    fact.client_message_id.as_deref(),
                    entry["client_message_id"].as_str()
                );
                assert_eq!(fact.send_id.as_deref(), entry["send_id"].as_str());
                assert_eq!(
                    full_parts,
                    &json!([
                        {"type":"text", "text": HEAD, "host":true, "host_code":"claude_code_mid_turn"},
                        {"type":"text", "text": text},
                        {"type":"text", "text": TAIL, "host":true, "host_code":"claude_code_mid_turn"},
                    ])
                );
            } else {
                assert!(row.host_frame.is_none());
                assert_eq!(full_parts, &json!([{"type":"text", "text":frame}]));
            }
            let transcript = runner_transcript_page(page.clone());
            let transcript_row = &transcript["messages"][0];
            assert_eq!(transcript_row["role"], role);
            assert_eq!(transcript_row["text"], text, "steer-{}", sample.number);
            assert_eq!(
                transcript_row["parts"],
                json!([{"type":"text", "text":text}])
            );
            assert!(transcript_row.get("clientMessageId").is_none());
            assert!(transcript_row.get("send_id").is_none());
            let ordinal = i64::try_from(row.ordinal).unwrap();
            let rendered = render_message(&full, "worker", ordinal, 0).unwrap();
            assert!(rendered.starts_with(&format!("[{ordinal}] {role} ·")));
            if role == "user" {
                assert!(rendered.contains(HEAD));
                assert!(rendered.contains(TAIL));
                assert!(rendered.contains(text));
            } else {
                assert_eq!(
                    rendered.split_once('\n').unwrap().1.trim_end_matches('\n'),
                    frame
                );
                assert!(render_for_item(&transcript, 0, "worker").text().is_empty());
            }
            let snapshot = read_snapshot_from_page(page);
            let [row] = snapshot.messages.as_slice() else {
                panic!("steer-{}: expected one snapshot row", sample.number);
            };
            assert_eq!(row.role, role);
            assert!(!row.notice);
            assert_eq!(row.parts, [CanonicalPart::Text { text: text.into() }]);
        }
    }
}

#[test]
fn steer_frame_claude_code_worker_steer_confirmation_and_finalization_use_person_words() {
    use crate::llm_runner_consumer::{steer_delivered_in_transcript, PendingSteer};
    use crate::worker_liveness::last_user_is_finalizing;
    use steer_frame_claude_code::{HEAD, TAIL};

    for sample in steer_frame_claude_code::steer_frames() {
        let at = sample.entry["written_at"].as_i64().unwrap();
        for (entry, framed) in [
            (sample.entry.clone(), true),
            (sample.without_host_frame(), false),
        ] {
            let page = read_page_from_wire_value(json!({
                "messages": [entry], "history_version": 1, "incarnation": "steer-frames"
            }))
            .unwrap();
            let snapshot = read_snapshot_from_page(page.clone());
            for text in [
                sample.words.as_str(),
                HEAD.trim_end(),
                TAIL.trim_start(),
                sample.entry["message"]["content"].as_str().unwrap(),
            ] {
                let pending = PendingSteer {
                    request: json!({"prompt":text}),
                    ..Default::default()
                };
                assert_eq!(
                    steer_delivered_in_transcript(&pending, Some(at), &page).unwrap(),
                    framed && text == sample.words,
                    "steer-{}: {text:?}",
                    sample.number
                );
                assert_eq!(
                    last_user_is_finalizing(&snapshot.messages, text),
                    framed && sample.words.contains(text),
                    "steer-{}: {text:?}",
                    sample.number
                );
            }
        }
    }
}

#[test]
fn steer_frame_claude_code_invalid_marks_fall_back_to_the_unframed_row() {
    let sample = steer_frame_claude_code::steer_frames().nth(2).unwrap();
    let read = |entry| {
        read_page_from_wire_value(json!({
            "messages": [entry], "history_version":1, "incarnation":"steer-frames",
            "next_from_ordinal": 100,
        }))
        .unwrap()
    };
    let unframed_entry = sample.without_host_frame();
    let unframed = read(unframed_entry.clone());
    let wrapped = sample.entry["message"]["content"].as_str().unwrap();
    let inside_non_ascii_char = wrapped.find('Ş').unwrap() + 1;
    for (field, bad) in [
        ("part", json!(1)),
        ("head_bytes", json!(inside_non_ascii_char)),
        ("head_bytes", json!(wrapped.len())),
        ("tail_bytes", json!(wrapped.len() + 1)),
        ("tail_bytes", json!(u64::MAX)),
        ("code", json!("unknown_frame")),
    ] {
        let mut entry = unframed_entry.clone();
        let mut fact = sample.entry["host_frame"].clone();
        fact[field] = bad;
        entry["host_frame"] = fact;
        assert_eq!(read(entry.clone()), unframed, "{field}");
        let decoded =
            crate::attestation::decode_tag_read(json!({"entry":entry, "part":0})).unwrap();
        let recorded =
            crate::attestation::decode_tag_read(json!({"entry":unframed_entry, "part":0})).unwrap();
        assert_eq!(decoded.entry.message, recorded.entry.message);
        assert!(
            crate::llm_runner_consumer::host_frame::person_words_in_host_frames(&decoded.entry)
                .is_empty()
        );
    }
}
