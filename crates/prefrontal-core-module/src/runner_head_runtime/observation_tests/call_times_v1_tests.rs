//! The runner head reads tool lifecycle events through `consume`, which decodes
//! the event with `LiveEvent::decode_strict` and then ignores the recorded
//! times. These samples omit the subscription cursor. A control frame without
//! one is refused before the event is read, so each line is also fed with only
//! that cursor attached. The event itself is unchanged.

use super::*;
use serde_json::{json, Value};

const SAMPLES: &[(&str, &str)] = &[
    (
        "pi.jsonl",
        include_str!("../../../../../test-vectors/call-times-v1/pi.jsonl"),
    ),
    (
        "claude-code.jsonl",
        include_str!("../../../../../test-vectors/call-times-v1/claude-code.jsonl"),
    ),
];

fn without_recorded_time(line: &str) -> Value {
    let mut frame: Value = serde_json::from_str(line).unwrap();
    let event = frame["event"].as_object_mut().unwrap();
    let key = match event["type"].as_str() {
        Some("tool_started") => "started_at",
        Some("tool_finished") => "finished_at",
        other => panic!("unexpected event type {other:?}"),
    };
    assert!(event.remove(key).is_some(), "sample has no {key}");
    frame
}

fn with_cursor(
    frame: Value,
    position: u64,
) -> cortexkit_role_llm_runner::subscribe::SubscribeEvent {
    let mut frame = frame;
    frame["cursor"] = json!({"position": position});
    serde_json::from_value(frame).unwrap()
}

#[tokio::test]
async fn call_times_v1_runner_head_consumes_tool_events_with_and_without_times() {
    for (file, text) in SAMPLES {
        let harness = file.trim_end_matches(".jsonl");
        for (offset, line) in text.lines().filter(|line| !line.is_empty()).enumerate() {
            let index = offset + 1;
            let label = format!("{file} line {index}");
            let published: Value = serde_json::from_str(line).unwrap();
            let sample_time = published["event"]
                .get("started_at")
                .or_else(|| published["event"].get("finished_at"))
                .and_then(Value::as_i64);
            let (scratch, store, binding) = fixture_on_runner(harness, "thalamus-harness");
            let rt = runtime(store, scratch.path());
            let (cursor_port, _) = super::port();
            let subscription = chat_subscription(&rt, &binding, &cursor_port);
            let raw = serde_json::from_str(line).unwrap();
            let refused = subscription
                .consume(raw)
                .await
                .expect_err("a control frame without a cursor is refused before the event is read");
            assert_eq!(
                refused, "runner control has no durable cursor",
                "{label}: {refused}"
            );
            let absent = without_recorded_time(line);
            let absent_raw = serde_json::to_string(&absent).unwrap();
            let refused_absent = subscription
                .consume(serde_json::from_str(&absent_raw).unwrap())
                .await
                .expect_err("removing the time must not change the cursor refusal");
            assert_eq!(refused_absent, refused, "{label}");

            for (variant, body) in [("timed", published), ("untimed", absent)] {
                let (scratch, store, binding) = fixture_on_runner(harness, "thalamus-harness");
                let rt = runtime(store, scratch.path());
                let (variant_port, _) = super::port();
                let subscription = chat_subscription(&rt, &binding, &variant_port);
                subscription
                    .consume(with_cursor(body, index as u64))
                    .await
                    .unwrap_or_else(|error| {
                        panic!("{label} {variant}: runner head consume: {error}")
                    });
                let reading = subscription.observation.lock().unwrap().latest.clone();
                assert_ne!(
                    reading.observed_at_ms, sample_time,
                    "{label} {variant}: progress must not adopt the event time"
                );
                assert_eq!(
                    reading.observed_at_ms, None,
                    "{label} {variant}: a tool event that names no run does not start the activity clock"
                );
                assert_eq!(reading.busy, None, "{label} {variant}");
                assert_eq!(reading.current_run, None, "{label} {variant}");
                assert!(reading.cursor.is_some(), "{label} {variant}");
            }
        }
    }
}

#[tokio::test]
async fn thalamus_tool_result_errors_runner_head_accepts_tool_finish_without_ending_the_run() {
    use prefrontal_base::thalamus_tool_result_errors_samples::samples;

    for (name, sample) in samples() {
        let (harness, _) = name.split_once('-').unwrap();
        let (scratch, store, binding) = fixture_on_runner(harness, "thalamus-harness");
        let rt = runtime(store, scratch.path());
        let (cursor_port, _) = super::port();
        let subscription = chat_subscription(&rt, &binding, &cursor_port);
        let frame = &sample["tool_finished"];
        subscription
            .consume(serde_json::from_value(frame.clone()).unwrap())
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let reading = subscription.observation.lock().unwrap();
        assert_eq!(
            reading.latest.cursor.as_ref(),
            Some(&frame["cursor"]),
            "{name}"
        );
        assert!(reading.latest.last_finished_run.is_none(), "{name}");
        assert!(
            subscription
                .unknown_control_kinds
                .lock()
                .unwrap()
                .is_empty(),
            "{name}"
        );
    }
}
