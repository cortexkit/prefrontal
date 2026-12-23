//! Pi and Claude Code tool-call timing samples.
//!
//! `parse_subscription_event` keeps only the type of a tool lifecycle event, so
//! the recorded times are not on the subscription event. `LiveEvent::decode_strict`
//! is the reader that keeps them; the runner head uses that decoder on the same
//! event object. The stall watchdog never reads these live events: it times a
//! call from the transcript part's start, and uses its own first sighting when
//! that start was not recorded.

use super::*;
use cortexkit_role_llm_runner::live::LiveEvent;
use prefrontal_core::manager::canonical::{
    CanonicalMessage, CanonicalPart, MessageOrder, ToolCallState,
};
use serde_json::Value;

const SAMPLES: &[(&str, &str)] = &[
    (
        "pi.jsonl",
        include_str!("../../../../test-vectors/call-times-v1/pi.jsonl"),
    ),
    (
        "claude-code.jsonl",
        include_str!("../../../../test-vectors/call-times-v1/claude-code.jsonl"),
    ),
];

fn lines(text: &str) -> impl Iterator<Item = &str> {
    text.lines().filter(|line| !line.is_empty())
}

fn frame(file: &str, index: usize, line: &str) -> Value {
    serde_json::from_str(line).unwrap_or_else(|error| panic!("{file} line {index}: {error}"))
}

fn without_recorded_time(file: &str, index: usize, line: &str) -> Value {
    let mut value = frame(file, index, line);
    let event = value["event"]
        .as_object_mut()
        .unwrap_or_else(|| panic!("{file} line {index}: event is not an object"));
    let key = match event.get("type").and_then(Value::as_str) {
        Some("tool_started") => "started_at",
        Some("tool_finished") => "finished_at",
        other => panic!("{file} line {index}: unexpected event type {other:?}"),
    };
    assert!(
        event.remove(key).is_some(),
        "{file} line {index}: sample has no {key} to remove"
    );
    value
}

/// Published sample times, names and output sizes. These are not read back from
/// the JSON under test, so a decoder that returns some other number still fails.
fn published_time(file: &str, event_type: &str) -> (u64, &'static str, Option<u64>) {
    match (file, event_type) {
        ("pi.jsonl", "tool_started") => (1_795_025_901_727, "bash", None),
        ("pi.jsonl", "tool_finished") => (1_795_025_901_878, "ok", Some(49)),
        ("claude-code.jsonl", "tool_started") => (1_795_025_900_920, "echo", None),
        ("claude-code.jsonl", "tool_finished") => (1_795_025_901_093, "ok", Some(80)),
        other => panic!("unexpected sample {other:?}"),
    }
}

fn decode(file: &str, index: usize, event: &Value) -> LiveEvent {
    LiveEvent::decode_strict(event)
        .unwrap_or_else(|error| panic!("{file} line {index}: LiveEvent::decode_strict: {error}"))
}

#[test]
fn call_times_v1_live_decoder_keeps_recorded_times_and_accepts_their_absence() {
    for (file, text) in SAMPLES {
        let mut seen = 0;
        for (offset, line) in lines(text).enumerate() {
            let index = offset + 1;
            let value = frame(file, index, line);
            let event = &value["event"];
            let event_type = event["type"].as_str().unwrap();
            let (time, label, output_bytes) = published_time(file, event_type);
            match decode(file, index, event) {
                LiveEvent::ToolStarted(started) => {
                    assert_eq!(started.started_at, Some(time), "{file} line {index}");
                    assert_eq!(started.name, label, "{file} line {index}");
                    assert_eq!(started.arguments, "{}", "{file} line {index}");
                    assert!(!started.arguments_truncated, "{file} line {index}");
                    assert_eq!(
                        started.call_key.as_deref(),
                        event["call_key"].as_str(),
                        "{file} line {index}"
                    );
                    assert_eq!(
                        started.schema_pin.as_deref(),
                        event["schema_pin"].as_str(),
                        "{file} line {index}"
                    );
                }
                LiveEvent::ToolFinished(finished) => {
                    assert_eq!(finished.finished_at, Some(time), "{file} line {index}");
                    assert_eq!(finished.outcome, label, "{file} line {index}");
                    assert_eq!(
                        finished.output_bytes,
                        output_bytes.unwrap(),
                        "{file} line {index}"
                    );
                    assert_eq!(
                        finished.call_key.as_deref(),
                        event["call_key"].as_str(),
                        "{file} line {index}"
                    );
                }
                other => panic!("{file} line {index}: decoded as {other:?}"),
            }
            let stripped = without_recorded_time(file, index, line);
            match decode(file, index, &stripped["event"]) {
                LiveEvent::ToolStarted(started) => {
                    assert_eq!(started.started_at, None, "{file} line {index}");
                    assert_eq!(started.name, label, "{file} line {index}");
                }
                LiveEvent::ToolFinished(finished) => {
                    assert_eq!(finished.finished_at, None, "{file} line {index}");
                    assert_eq!(finished.outcome, label, "{file} line {index}");
                }
                other => panic!("{file} line {index} without time: decoded as {other:?}"),
            }
            seen += 1;
        }
        assert_eq!(seen, 2, "{file}: expected one start and one finish");
    }
}

#[test]
fn call_times_v1_subscription_parser_accepts_tool_events_with_and_without_times() {
    for (file, text) in SAMPLES {
        for (offset, line) in lines(text).enumerate() {
            let index = offset + 1;
            let session = format!("call-times-{file}-{index}");
            let event_type = frame(file, index, line)["event"]["type"]
                .as_str()
                .unwrap()
                .to_string();
            let stripped = serde_json::to_vec(&without_recorded_time(file, index, line)).unwrap();
            for initiated in [false, true] {
                let parsed = parse_subscription_event(&session, line.as_bytes(), initiated)
                    .unwrap_or_else(|error| {
                        panic!(
                            "{file} line {index}: parse_subscription_event initiated={initiated}: {error}"
                        )
                    });
                let absent = parse_subscription_event(&session, &stripped, initiated)
                    .unwrap_or_else(|error| {
                        panic!(
                            "{file} line {index} without time: parse_subscription_event initiated={initiated}: {error}"
                        )
                    });
                assert_eq!(
                    parsed, absent,
                    "{file} line {index}: recorded times must not change the subscription event"
                );
                assert!(parsed.display.is_none(), "{file} line {index}");
                assert!(parsed.events.is_empty(), "{file} line {index}");
                assert!(parsed.run_outcome.is_none(), "{file} line {index}");
                assert!(parsed.run_started.is_none(), "{file} line {index}");
                assert!(!parsed.run_start, "{file} line {index}");
            }
            assert!(
                first_skipped_display_event(&session, &event_type),
                "{file} line {index}: {event_type} was logged as an unrecognized display event"
            );
        }
    }
}

fn running_call(name: &str, call_id: &str, started_at: Option<i64>) -> CanonicalMessage {
    CanonicalMessage {
        notice: false,
        role: "assistant".into(),
        parts: vec![CanonicalPart::ToolCall {
            name: name.into(),
            in_flight: None,
            input: serde_json::json!({}),
            state: Some(ToolCallState::Running),
            call_id: Some(call_id.into()),
            started_at,
        }],
        created_at: 1,
        completed_at: None,
        seq: Some(MessageOrder::Ordinal(1)),
        message_id: Some("sample-reply".into()),
        is_compaction: false,
        error: None,
    }
}

#[test]
fn call_times_v1_stall_checks_accept_a_missing_start() {
    use crate::worker_liveness::stall_watchdog::{
        in_flight_tool, tripped_kinds, StallKind, StallWatchdogConfig, StallWatchdogRuntime,
    };

    let config = StallWatchdogConfig::default();
    for (file, text) in SAMPLES {
        let started = lines(text)
            .find(|line| line.contains("\"tool_started\""))
            .unwrap_or_else(|| panic!("{file}: no tool_started"));
        let event = &frame(file, 1, started)["event"];
        let LiveEvent::ToolStarted(decoded) = decode(file, 1, event) else {
            panic!("{file}: start did not decode");
        };
        let published = i64::try_from(decoded.started_at.expect("published start"))
            .expect("published start fits the stall clock");
        for recorded in [Some(published), None] {
            let tool =
                in_flight_tool(&[running_call(&decoded.name, &decoded.tool_call_id, recorded)])
                    .unwrap_or_else(|| {
                        panic!("{file}: stall reader rejected a running call, start={recorded:?}")
                    });
            assert_eq!(tool.started_at, recorded, "{file}");
            assert_eq!(tool.key, decoded.tool_call_id, "{file}");
            assert!(
                tripped_kinds(&config, recorded.unwrap_or(1_000), tool.started_at, None).is_empty(),
                "{file}: a fresh call must not trip, start={recorded:?}"
            );
        }
        let untimed = in_flight_tool(&[running_call(&decoded.name, &decoded.tool_call_id, None)])
            .expect("untimed call stays in flight");
        let runtime = StallWatchdogRuntime::default();
        let sighting = runtime.sighting("call-times", &untimed.key, None, 1_000);
        assert_eq!(sighting.at, 1_000, "{file}");
        assert_eq!(
            tripped_kinds(
                &config,
                1_000 + config.tool_call_ms,
                Some(sighting.at),
                None
            ),
            vec![StallKind::ToolCall],
            "{file}: a call with no recorded start is timed from first sighting"
        );
        let finished = lines(text)
            .find(|line| line.contains("\"tool_finished\""))
            .unwrap_or_else(|| panic!("{file}: no tool_finished"));
        let finished = without_recorded_time(file, 2, finished);
        let LiveEvent::ToolFinished(finished_event) = decode(file, 2, &finished["event"]) else {
            panic!("{file}: finish without a time did not decode");
        };
        assert_eq!(finished_event.finished_at, None, "{file}");
        assert_eq!(finished_event.tool_call_id, decoded.tool_call_id, "{file}");
    }
}
