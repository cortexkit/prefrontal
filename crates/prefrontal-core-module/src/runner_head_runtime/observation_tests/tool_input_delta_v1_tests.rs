//! Pi and Claude Code frames that name the tool on the first `tool_input_delta`.
//! The runner head accepts a display frame before decoding its event, so that
//! name must not change head activity or be recorded as an unrecognized control.

use super::*;
use serde_json::Value;

const PI: &str = include_str!("../../../../../test-vectors/tool-input-delta-v1/pi.json");
const CLAUDE: &str =
    include_str!("../../../../../test-vectors/tool-input-delta-v1/claude-code.json");

fn strip_tool_input_name(frame: &mut Value) -> bool {
    if frame.pointer("/event/type").and_then(Value::as_str) != Some("tool_input_delta") {
        return false;
    }
    frame
        .pointer_mut("/event")
        .and_then(Value::as_object_mut)
        .and_then(|event| event.remove("tool_name"))
        .is_some()
}

async fn consume(subscription: &RunnerHeadSubscription, label: &str, frame: Value) {
    let event = serde_json::from_value(frame)
        .unwrap_or_else(|error| panic!("{label}: SubscribeEvent: {error}"));
    match tokio::time::timeout(
        std::time::Duration::from_secs(10),
        subscription.consume(event),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => panic!("{label}: runner head consume: {error}"),
        Err(_) => panic!("{label}: runner head consume timed out"),
    }
}

#[tokio::test]
async fn tool_input_delta_v1_runner_head_accepts_named_chunks_without_activity_changes() {
    for (file, text, tool_name) in [
        ("pi.json", PI, "bash"),
        ("claude-code.json", CLAUDE, "echo"),
    ] {
        let recording: Value = serde_json::from_str(text).unwrap();
        let harness = if file.starts_with("pi") {
            "pi"
        } else {
            "claude-code"
        };
        let (scratch, store, binding) = fixture_on_runner(harness, "thalamus-harness");
        let rt = runtime(store, scratch.path());
        let (port, _) = port();
        let subscription = chat_subscription(&rt, &binding, &port);
        let mut named = 0;
        for lane in ["attach", "live"] {
            for (offset, frame) in recording[lane].as_array().unwrap().iter().enumerate() {
                let index = offset + 1;
                let label = format!("{file} {lane} frame {index}");
                let mut stripped = frame.clone();
                let removed = strip_tool_input_name(&mut stripped);
                if frame["event"]["type"] == "tool_input_delta" && removed {
                    assert_eq!(frame["event"]["tool_name"], tool_name, "{label}");
                    named += 1;
                } else {
                    assert!(!removed, "{label}");
                }
                let before = subscription.observation.lock().unwrap().latest.clone();
                consume(&subscription, &label, frame.clone()).await;
                if frame["kind"] == "display" {
                    assert_eq!(
                        subscription.observation.lock().unwrap().latest,
                        before,
                        "{label}: a display frame must not change head activity"
                    );
                    consume(
                        &subscription,
                        &format!("{label} without tool_name"),
                        stripped,
                    )
                    .await;
                    assert_eq!(
                        subscription.observation.lock().unwrap().latest,
                        before,
                        "{label}: dropping tool_name changed head activity"
                    );
                }
            }
        }
        assert_eq!(named, 2, "{file}: live opening chunk and attach snapshot");
        assert!(subscription
            .unknown_control_kinds
            .lock()
            .unwrap()
            .is_empty());
        drop(rt);
        drop(scratch);
        drop(port);
    }
}
