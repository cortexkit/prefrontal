//! Broca names the tool on the `tool_input_delta` chunk that begins a call's
//! arguments. The pinned live decoder has no such member. These samples must
//! still decode, that name must not be reported as an unrecognized display
//! event, and dropping it must not change what the readers return.
//!
//! The name on a `tool_call` control unit is a different field: it is the
//! call's name and is already read. Only the name on `tool_input_delta` is new.

use super::*;
use cortexkit_role_llm_runner::live::LiveEvent;
use sha2::{Digest, Sha256};

const SHA256SUMS: &[u8] = include_bytes!("../../../../test-vectors/tool-name-1118/SHA256SUMS");
const README: &[u8] = include_bytes!("../../../../test-vectors/tool-name-1118/README.md");
const FRAGMENTS: &[u8] =
    include_bytes!("../../../../test-vectors/tool-name-1118/tool_input_delta.fragments.jsonl");
const LIVE_TOOL: &[u8] =
    include_bytes!("../../../../test-vectors/tool-name-1118/session_subscribe.live_tool.jsonl");
const LIVE_STEER: &[u8] =
    include_bytes!("../../../../test-vectors/tool-name-1118/session_subscribe.live_steer.jsonl");

const FILES: &[(&str, &[u8])] = &[
    ("README.md", README),
    ("session_subscribe.live_steer.jsonl", LIVE_STEER),
    ("session_subscribe.live_tool.jsonl", LIVE_TOOL),
    ("tool_input_delta.fragments.jsonl", FRAGMENTS),
];

fn lines(bytes: &[u8]) -> Vec<&str> {
    std::str::from_utf8(bytes)
        .expect("sample is utf-8")
        .lines()
        .filter(|line| !line.is_empty())
        .collect()
}

/// Remove `tool_name` from a `tool_input_delta` event, whether the line is the
/// event itself or a `session.subscribe` frame carrying it. Other `tool_name`
/// fields, including the call name on a control unit, stay.
fn strip_tool_input_name(value: &mut Value) -> Option<String> {
    let event = if value.get("type").and_then(Value::as_str) == Some("tool_input_delta") {
        value
    } else if value.pointer("/event/type").and_then(Value::as_str) == Some("tool_input_delta") {
        value.get_mut("event").expect("event object")
    } else {
        return None;
    };
    event
        .as_object_mut()
        .and_then(|event| event.remove("tool_name"))
        .map(|name| {
            name.as_str()
                .unwrap_or_else(|| panic!("tool_input_delta.tool_name is not a string: {name}"))
                .to_owned()
        })
}

fn without_tool_input_name(line: &str) -> (Value, Option<String>) {
    let mut value: Value = serde_json::from_str(line).unwrap();
    let removed = strip_tool_input_name(&mut value);
    (value, removed)
}

fn display_frame(event: &Value) -> Vec<u8> {
    // The fragment file is the display event. `session.subscribe` carries that
    // event on a display frame; `seq` is not read by either decoder.
    serde_json::to_vec(&json!({"kind":"display","event":event,"seq":1})).unwrap()
}

fn decode_live(label: &str, event: &Value) -> LiveEvent {
    LiveEvent::decode_strict(event)
        .unwrap_or_else(|error| panic!("{label}: LiveEvent::decode_strict: {error}"))
}

fn assert_only_tool_input_name_changes(
    label: &str,
    delta: &cortexkit_role_llm_runner::live::ToolInputDelta,
    stripped: &Value,
    removed: Option<&str>,
) {
    // The role decoder retains the optional name; the core subscription
    // projection below still treats both frames identically.
    assert_eq!(delta.tool_name.as_deref(), removed, "{label}");
    let mut without_name = delta.clone();
    without_name.tool_name = None;
    assert_eq!(
        LiveEvent::ToolInputDelta(without_name),
        decode_live(label, stripped),
        "{label}"
    );
}

#[test]
fn tool_name_1118_pinned_bytes_match_sha256sums() {
    assert_eq!(
        format!("{:x}", Sha256::digest(SHA256SUMS)),
        "b38a3bafaa0349b94f84f60f3d0b7b5f531bc1f82fbd9d9dccf1ebcb00f3d864"
    );
    let sums = std::str::from_utf8(SHA256SUMS).unwrap();
    assert_eq!(sums.lines().count(), FILES.len());
    for (name, bytes) in FILES {
        let expected = sums
            .lines()
            .find_map(|line| {
                let (hash, file) = line.split_once("  ").unwrap();
                (file == *name).then_some(hash)
            })
            .unwrap_or_else(|| panic!("SHA256SUMS does not name {name}"));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

#[test]
fn tool_name_1118_fragment_events_ignore_the_opening_tool_name() {
    let events = lines(FRAGMENTS);
    assert_eq!(events.len(), 3, "one call joined into three chunks");
    let mut named = 0;
    for (offset, line) in events.iter().enumerate() {
        let index = offset + 1;
        let label = format!("tool_input_delta.fragments.jsonl line {index}");
        let raw: Value = serde_json::from_str(line).unwrap();
        assert_eq!(raw["type"], "tool_input_delta", "{label}");
        assert_eq!(raw["tool_call_id"], "c1", "{label}");
        let (stripped, removed) = without_tool_input_name(line);
        let decoded = decode_live(&label, &raw);
        let LiveEvent::ToolInputDelta(delta) = decoded else {
            panic!("{label}: decoded as a different event");
        };
        assert_only_tool_input_name_changes(&label, &delta, &stripped, removed.as_deref());
        assert_eq!(delta.tool_call_id, "c1", "{label}");
        assert!(delta.mid.is_none(), "{label}");
        assert!(delta.part.is_none(), "{label}");
        match index {
            1 => {
                assert_eq!(removed.as_deref(), Some("read"), "{label}");
                assert!(
                    delta.delta.starts_with("{\"content\":\""),
                    "{label}: opening chunk does not start the read arguments"
                );
                named += 1;
            }
            2 => assert!(removed.is_none(), "{label}"),
            3 => {
                assert!(removed.is_none(), "{label}");
                assert!(
                    delta.delta.ends_with("\",\"path\":\"a\"}"),
                    "{label}: last chunk does not finish the read arguments"
                );
            }
            _ => unreachable!(),
        }

        // The subscription parser sees this event inside a display frame, not
        // as a bare event. A bare event has no `kind` and is not a frame.
        let frame = display_frame(&raw);
        let frame_without = display_frame(&stripped);
        for initiated in [false, true] {
            let session = format!("tool-name-1118-fragment-{index}-{initiated}");
            let parsed = parse_subscription_event(&session, &frame, initiated)
                .unwrap_or_else(|error| panic!("{label}: parse_subscription_event: {error}"));
            let parsed_without = parse_subscription_event(&session, &frame_without, initiated)
                .unwrap_or_else(|error| {
                    panic!("{label} without tool_name: parse_subscription_event: {error}")
                });
            assert_eq!(parsed, parsed_without, "{label}");
            assert!(parsed.display.is_none(), "{label}");
            assert!(parsed.events.is_empty(), "{label}");
            assert!(parsed.cursor.is_none(), "{label}");
            assert!(
                first_skipped_display_event(&session, "tool_input_delta"),
                "{label}: logged as an unrecognized display event"
            );
        }
    }
    assert_eq!(named, 1, "only the opening chunk carries the tool name");
}

#[test]
fn tool_name_1118_subscribe_frames_accept_the_tool_name_and_match_without_it() {
    for (file, bytes) in [
        ("session_subscribe.live_tool.jsonl", LIVE_TOOL),
        ("session_subscribe.live_steer.jsonl", LIVE_STEER),
    ] {
        let mut named = 0;
        let mut tool_calls = 0;
        let mut finished = 0;
        for (offset, line) in lines(bytes).into_iter().enumerate() {
            let index = offset + 1;
            let label = format!("{file} line {index}");
            let raw: Value = serde_json::from_str(line).unwrap();
            let (stripped, removed) = without_tool_input_name(line);
            let event_type = raw["event"]["type"].as_str();
            if event_type == Some("tool_input_delta") {
                assert_eq!(removed.as_deref(), Some("work"), "{label}");
                assert_eq!(raw["kind"], "display", "{label}");
                named += 1;
                let decoded = decode_live(&label, &raw["event"]);
                let LiveEvent::ToolInputDelta(delta) = decoded else {
                    panic!("{label}: decoded as a different event");
                };
                assert_only_tool_input_name_changes(
                    &label,
                    &delta,
                    &stripped["event"],
                    removed.as_deref(),
                );
                assert_eq!(delta.tool_call_id, "sample-call", "{label}");
                assert_eq!(delta.delta, "{}", "{label}");
                assert_eq!(delta.mid.as_deref(), Some("g@GENERATION@.6"), "{label}");
                assert_eq!(delta.part.as_deref(), Some("0"), "{label}");
                assert!(delta.live_id.is_none(), "{label}");
            } else if let Some(event) = raw.get("event") {
                assert!(
                    removed.is_none(),
                    "{label}: unexpected tool_input_delta name"
                );
                let decoded = decode_live(&label, event);
                let absent = decode_live(&label, &stripped["event"]);
                assert_eq!(decoded, absent, "{label}");
            } else {
                assert!(removed.is_none(), "{label}");
            }

            let stripped_bytes = serde_json::to_vec(&stripped).unwrap();
            for initiated in [false, true] {
                let session = format!("tool-name-1118-{file}-{index}-{initiated}");
                let parsed = parse_subscription_event(&session, line.as_bytes(), initiated)
                    .unwrap_or_else(|error| panic!("{label}: parse_subscription_event: {error}"));
                let parsed_without = parse_subscription_event(&session, &stripped_bytes, initiated)
                    .unwrap_or_else(|error| {
                        panic!("{label} without tool_name: parse_subscription_event: {error}")
                    });
                assert_eq!(
                    parsed, parsed_without,
                    "{label}: dropping tool_input_delta.tool_name changed the subscription event"
                );
                if raw["kind"] == "control" {
                    let cursor = parsed
                        .cursor
                        .as_ref()
                        .expect("control frame keeps its cursor");
                    assert_eq!(
                        Some(cursor.wal_seq),
                        raw["cursor"]["wal_seq"].as_u64(),
                        "{label}"
                    );
                    assert_eq!(
                        Some(u64::from(cursor.sub_index)),
                        raw["cursor"]["sub_index"].as_u64(),
                        "{label}"
                    );
                }
                match event_type {
                    Some("tool_input_delta") => {
                        assert!(parsed.display.is_none(), "{label}");
                        assert!(parsed.events.is_empty(), "{label}");
                    }
                    Some("display_reset") => {
                        assert_eq!(
                            parsed.display,
                            Some(LlmRunnerDisplayEvent::Reset),
                            "{label}"
                        );
                    }
                    Some(_) => assert!(parsed.display.is_none(), "{label}"),
                    None => assert!(parsed.display.is_none(), "{label}"),
                }
                if raw["unit"]["type"] == "tool_call" {
                    assert_eq!(
                        parsed.events,
                        vec![CanonicalEvent::ToolCall {
                            session_id: session.clone(),
                            name: "work".into(),
                            input: json!({}),
                            message_id: None,
                            part_id: Some("sample-call".into()),
                        }],
                        "{label}"
                    );
                    tool_calls += 1;
                }
                if raw["unit"]["type"] == "run_finished" {
                    assert_eq!(
                        parsed.events,
                        vec![
                            CanonicalEvent::TurnEnded {
                                session_id: session.clone(),
                                stop_reason: StopReason::Stop,
                            },
                            CanonicalEvent::SessionStatus {
                                session_id: session.clone(),
                                status: CanonicalStatus::Idle,
                            },
                        ],
                        "{label}"
                    );
                    assert_eq!(parsed.run_id.as_deref(), Some("@RUN_ID@"), "{label}");
                    finished += 1;
                }
                if let Some(event_type) = event_type {
                    assert!(
                        first_skipped_display_event(&session, event_type),
                        "{label}: {event_type} was logged as an unrecognized display event"
                    );
                }
            }
        }
        assert_eq!(named, 1, "{file}: one chunk carries tool_name");
        assert_eq!(
            tool_calls, 2,
            "{file}: tool_call checked for both initiated flags"
        );
        assert_eq!(
            finished, 2,
            "{file}: run_finished checked for both initiated flags"
        );
        assert_eq!(
            lines(bytes).len(),
            if file.contains("steer") { 19 } else { 17 },
            "{file}"
        );
    }
}
