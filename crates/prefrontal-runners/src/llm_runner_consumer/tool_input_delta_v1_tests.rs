//! Real Pi and Claude Code `session.subscribe` frames that name the tool on
//! the first `tool_input_delta` of a call. The pinned live decoder has no such
//! member. These frames must still decode, the name must not be reported as
//! an unrecognized display event, and dropping it must not change the result.

use super::*;
use cortexkit_role_llm_runner::live::LiveEvent;
use sha2::{Digest, Sha256};

const SHA256SUMS: &[u8] = include_bytes!("../../../../test-vectors/tool-input-delta-v1/SHA256SUMS");
const PI: &[u8] = include_bytes!("../../../../test-vectors/tool-input-delta-v1/pi.json");
const CLAUDE: &[u8] =
    include_bytes!("../../../../test-vectors/tool-input-delta-v1/claude-code.json");

fn recording(name: &str, bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn frames<'a>(recording: &'a Value, lane: &str) -> &'a Vec<Value> {
    recording[lane]
        .as_array()
        .unwrap_or_else(|| panic!("{lane} is not an array"))
}

/// Remove `tool_name` only from a `tool_input_delta` event. A later control
/// event names the call in `name`, which is a different field.
fn strip_tool_input_name(frame: &mut Value) -> Option<String> {
    if frame.pointer("/event/type").and_then(Value::as_str) != Some("tool_input_delta") {
        return None;
    }
    frame
        .pointer_mut("/event")
        .and_then(Value::as_object_mut)
        .and_then(|event| event.remove("tool_name"))
        .map(|name| name.as_str().unwrap_or("").to_owned())
}

fn decode_live(label: &str, event: &Value) -> LiveEvent {
    LiveEvent::decode_strict(event)
        .unwrap_or_else(|error| panic!("{label}: LiveEvent::decode_strict: {error}"))
}

fn decode_tool_input_pair(
    label: &str,
    event: &Value,
    stripped: &Value,
    name: Option<&str>,
) -> cortexkit_role_llm_runner::live::ToolInputDelta {
    let LiveEvent::ToolInputDelta(delta) = decode_live(label, event) else {
        panic!("{label}: decoded as a different event");
    };
    assert_eq!(delta.tool_name.as_deref(), name, "{label}");
    let mut without_name = delta.clone();
    without_name.tool_name = None;
    assert_eq!(
        LiveEvent::ToolInputDelta(without_name),
        decode_live(label, stripped),
        "{label}"
    );
    delta
}

#[test]
fn tool_input_delta_v1_pinned_bytes_match_sha256sums() {
    assert_eq!(
        format!("{:x}", Sha256::digest(SHA256SUMS)),
        "630b3eb03a322c5e5ac4b6f8aae734847cb9ba7885ab427b89770bb6a2c142a2"
    );
    let sums = std::str::from_utf8(SHA256SUMS).unwrap();
    assert_eq!(sums.lines().count(), 2);
    for (name, bytes) in [("claude-code.json", CLAUDE), ("pi.json", PI)] {
        let expected = sums
            .lines()
            .find_map(|line| {
                let (hash, file) = line.split_once("  ").unwrap();
                (file == name).then_some(hash)
            })
            .unwrap_or_else(|| panic!("SHA256SUMS does not name {name}"));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

fn expect_joined(file: &str) -> (&'static str, &'static str, &'static str) {
    match file {
        "pi.json" => (
            "bash",
            "live-76ccca41-03b2-4916-96d4-fa28bd223919",
            r#"{"command":"printf SAMPLE_TOOL"}"#,
        ),
        "claude-code.json" => (
            "echo",
            "msg_stream_input",
            r#"{"text":"synthetic tool input"}"#,
        ),
        other => panic!("unexpected recording {other}"),
    }
}

#[test]
fn tool_input_delta_v1_frames_decode_the_optional_opening_tool_name() {
    for (file, bytes) in [("pi.json", PI), ("claude-code.json", CLAUDE)] {
        let (tool_name, identity, arguments) = expect_joined(file);
        let value = recording(file, bytes);
        let mut joined = String::new();
        let mut named = 0;
        for (offset, frame) in frames(&value, "live").iter().enumerate() {
            let index = offset + 1;
            let label = format!("{file} live frame {index}");
            let mut stripped = frame.clone();
            let removed = strip_tool_input_name(&mut stripped);
            let event_type = frame["event"]["type"].as_str().unwrap();
            if event_type == "tool_input_delta" {
                let delta = decode_tool_input_pair(
                    &label,
                    &frame["event"],
                    &stripped["event"],
                    removed.as_deref(),
                );
                joined.push_str(&delta.delta);
                if index == 1 {
                    assert_eq!(removed.as_deref(), Some(tool_name), "{label}");
                    named += 1;
                    if file == "pi.json" {
                        assert_eq!(delta.live_id.as_deref(), Some(identity), "{label}");
                        assert!(delta.mid.is_none(), "{label}");
                    } else {
                        assert_eq!(delta.mid.as_deref(), Some(identity), "{label}");
                        assert!(delta.live_id.is_none(), "{label}");
                    }
                } else {
                    assert!(removed.is_none(), "{label}");
                }
            } else {
                assert!(removed.is_none(), "{label}");
                let decoded = decode_live(&label, &frame["event"]);
                assert_eq!(decoded, decode_live(&label, &stripped["event"]), "{label}");
                if event_type == "tool_started" {
                    let LiveEvent::ToolStarted(started) = decoded else {
                        panic!("{label}: not tool_started");
                    };
                    assert_eq!(started.name, tool_name, "{label}");
                    assert_eq!(started.arguments, arguments, "{label}");
                }
            }
            accept_frame(file, "live", index, frame, &stripped);
        }
        assert_eq!(
            joined, arguments,
            "{file}: joined chunks are the call arguments"
        );
        assert_eq!(named, 1, "{file}");

        let attach = frames(&value, "attach");
        assert_eq!(attach.len(), 2, "{file}");
        assert_eq!(attach[0]["event"]["type"], "display_reset", "{file}");
        assert_eq!(attach[1]["event"]["type"], "tool_input_delta", "{file}");
        assert_eq!(attach[1]["event"]["tool_name"], tool_name, "{file}");
        let prefix = attach[1]["event"]["delta"].as_str().unwrap();
        assert!(
            serde_json::from_str::<Value>(prefix).is_err(),
            "{file}: attach snapshot is not complete JSON"
        );
        assert!(
            arguments.starts_with(prefix),
            "{file}: attach snapshot is not the prefix written so far"
        );
        let mut stripped = attach[1].clone();
        assert_eq!(
            strip_tool_input_name(&mut stripped).as_deref(),
            Some(tool_name),
            "{file}"
        );
        decode_tool_input_pair(
            &format!("{file} attach"),
            &attach[1]["event"],
            &stripped["event"],
            Some(tool_name),
        );
        accept_frame(file, "attach", 1, &attach[0], &attach[0]);
        accept_frame(file, "attach", 2, &attach[1], &stripped);
    }
}

fn accept_frame(file: &str, lane: &str, index: usize, frame: &Value, stripped: &Value) {
    let label = format!("{file} {lane} frame {index}");
    let bytes = serde_json::to_vec(frame).unwrap();
    let stripped_bytes = serde_json::to_vec(stripped).unwrap();
    let event_type = frame["event"]["type"].as_str().unwrap();
    for initiated in [false, true] {
        let session = format!("tool-input-delta-v1-{file}-{lane}-{index}-{initiated}");
        let parsed = parse_subscription_event(&session, &bytes, initiated)
            .unwrap_or_else(|error| panic!("{label}: parse_subscription_event: {error}"));
        let parsed_without = parse_subscription_event(&session, &stripped_bytes, initiated)
            .unwrap_or_else(|error| {
                panic!("{label} without tool_name: parse_subscription_event: {error}")
            });
        assert_eq!(parsed, parsed_without, "{label}");
        if frame["kind"] == "control" {
            let cursor = parsed
                .cursor
                .as_ref()
                .expect("control frame keeps its cursor");
            assert_eq!(
                Some(cursor.wal_seq),
                frame["cursor"]["wal_seq"].as_u64(),
                "{label}"
            );
        }
        match event_type {
            "tool_input_delta" => assert!(parsed.display.is_none(), "{label}"),
            "display_reset" => {
                assert_eq!(
                    parsed.display,
                    Some(LlmRunnerDisplayEvent::Reset),
                    "{label}"
                )
            }
            _ => assert!(parsed.display.is_none(), "{label}"),
        }
        assert!(
            first_skipped_display_event(&session, event_type),
            "{label}: {event_type} was logged as an unrecognized display event"
        );
    }
}
