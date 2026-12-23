//! The runner head follows `session.subscribe` through `consume`. A display
//! frame is accepted and ignored before its event is decoded, so the tool
//! name on `tool_input_delta` must not change head activity or be recorded
//! as an unrecognized control.

use super::*;
use serde_json::{json, Value};

const FRAGMENTS: &str =
    include_str!("../../../../../test-vectors/tool-name-1118/tool_input_delta.fragments.jsonl");
const LIVE_TOOL: &str =
    include_str!("../../../../../test-vectors/tool-name-1118/session_subscribe.live_tool.jsonl");
const LIVE_STEER: &str =
    include_str!("../../../../../test-vectors/tool-name-1118/session_subscribe.live_steer.jsonl");

fn lines(text: &str) -> impl Iterator<Item = &str> {
    text.lines().filter(|line| !line.is_empty())
}

/// Remove `tool_name` only from a `tool_input_delta` event. The same key on a
/// `tool_call` control unit is the call's name and must stay.
fn strip_tool_input_name(value: &mut Value) -> bool {
    let event = if value.get("type").and_then(Value::as_str) == Some("tool_input_delta") {
        value
    } else if value.pointer("/event/type").and_then(Value::as_str) == Some("tool_input_delta") {
        value.get_mut("event").expect("event object")
    } else {
        return false;
    };
    event
        .as_object_mut()
        .and_then(|event| event.remove("tool_name"))
        .is_some()
}

fn subscribe_event(
    label: &str,
    line: &str,
) -> cortexkit_role_llm_runner::subscribe::SubscribeEvent {
    serde_json::from_str(line).unwrap_or_else(|error| panic!("{label}: SubscribeEvent: {error}"))
}

struct Head {
    _scratch: prefrontal_core_store::ScratchDir,
    _runtime: std::sync::Arc<crate::manager_runtime::ManagerRuntime>,
    _port: std::sync::Arc<ScriptedPort>,
    subscription: RunnerHeadSubscription,
}

fn head() -> Head {
    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    // `consume` upgrades a weak handle to this runtime, so it has to outlive
    // the subscription. Fields drop in reverse declaration order.
    Head {
        _scratch: scratch,
        _runtime: rt,
        _port: port,
        subscription,
    }
}

#[tokio::test]
async fn tool_name_1118_runner_head_ignores_tool_input_name_on_display_frames() {
    let head = head();
    let before = head.subscription.observation.lock().unwrap().latest.clone();
    let mut named = 0;
    for (offset, line) in lines(FRAGMENTS).enumerate() {
        let index = offset + 1;
        let label = format!("tool_input_delta.fragments.jsonl line {index}");
        let event: Value = serde_json::from_str(line).unwrap();
        if event.get("tool_name").and_then(Value::as_str) == Some("read") {
            named += 1;
        }
        let mut stripped = event.clone();
        assert_eq!(
            strip_tool_input_name(&mut stripped),
            event.get("tool_name").is_some(),
            "{label}"
        );
        for (variant, body) in [("named", event), ("stripped", stripped)] {
            let frame = json!({"kind":"display","event":body,"seq":index});
            let before_line = head.subscription.observation.lock().unwrap().latest.clone();
            head.subscription
                .consume(
                    serde_json::from_value(frame).unwrap_or_else(|error| {
                        panic!("{label} {variant}: SubscribeEvent: {error}")
                    }),
                )
                .await
                .unwrap_or_else(|error| panic!("{label} {variant}: runner head consume: {error}"));
            assert_eq!(
                head.subscription.observation.lock().unwrap().latest,
                before_line,
                "{label} {variant}: a display chunk must not change head activity"
            );
        }
    }
    assert_eq!(named, 1, "only the opening chunk carries the tool name");
    assert_eq!(head.subscription.observation.lock().unwrap().latest, before);
    assert!(head
        .subscription
        .unknown_control_kinds
        .lock()
        .unwrap()
        .is_empty());
}

async fn consume_line(subscription: &RunnerHeadSubscription, label: &str, line: &str) {
    subscription
        .consume(subscribe_event(label, line))
        .await
        .unwrap_or_else(|error| panic!("{label}: runner head consume: {error}"));
}

async fn consume_subscribe_file(file: &str, text: &str, final_wal_seq: u64) {
    use crate::subscription_hub::HeadSubscriptionStream;

    // Keep the runtime in this function, as the other observation tests do.
    // `consume` only holds a weak handle to it.
    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    let mut saw_name = false;
    for (offset, line) in lines(text).enumerate() {
        let index = offset + 1;
        let label = format!("{file} line {index}");
        let raw: Value = serde_json::from_str(line).unwrap();
        let mut stripped = raw.clone();
        let removed = strip_tool_input_name(&mut stripped);
        let is_named_delta = raw["event"]["type"] == "tool_input_delta";
        if is_named_delta {
            assert_eq!(raw["event"]["tool_name"], "work", "{label}");
            assert!(removed, "{label}");
            saw_name = true;
        } else {
            // Control units keep their own tool_name. The observation path
            // therefore sees the same frame with or without the new member.
            assert!(!removed, "{label}");
            assert_eq!(stripped, raw, "{label}");
        }
        let before = subscription.observation.lock().unwrap().latest.clone();
        consume_line(&subscription, &label, line).await;
        if is_named_delta {
            assert_eq!(
                subscription.observation.lock().unwrap().latest,
                before,
                "{label}: tool_input_delta must not change head activity"
            );
            let stripped_line = serde_json::to_string(&stripped).unwrap();
            consume_line(&subscription, &label, &stripped_line).await;
            assert_eq!(
                subscription.observation.lock().unwrap().latest,
                before,
                "{label}: dropping tool_name changed head activity"
            );
        }
    }
    assert!(saw_name, "{file}: missing the named tool_input_delta");
    assert!(subscription
        .unknown_control_kinds
        .lock()
        .unwrap()
        .is_empty());
    let reading = subscription.observation.lock().unwrap().latest.clone();
    assert_eq!(reading.busy, Some(false), "{file}");
    assert_eq!(reading.current_run, None, "{file}");
    assert_eq!(
        reading.last_finished_run.as_deref(),
        Some("@RUN_ID@"),
        "{file}"
    );
    assert_eq!(
        reading.latest_started_run.as_deref(),
        Some("@RUN_ID@"),
        "{file}"
    );
    assert_eq!(
        reading
            .cursor
            .as_ref()
            .and_then(|cursor| cursor.get("wal_seq"))
            .and_then(Value::as_u64),
        Some(final_wal_seq),
        "{file}"
    );
    subscription.flush(true).unwrap();
    // Clone before reading the cursor again: both reads use the same mutex.
    let persisted_cursor = subscription
        .observation
        .lock()
        .unwrap()
        .persisted
        .cursor
        .clone();
    assert_eq!(persisted_cursor, subscription.cursor().unwrap(), "{file}");
    assert_eq!(
        port.results.lock().unwrap().as_slice(),
        ["@RUN_ID@"],
        "{file}"
    );
}

#[tokio::test]
async fn thalamus_antigravity_tool_name_runner_head_live_frames() {
    use crate::subscription_hub::HeadSubscriptionStream;

    let frames: Vec<Value> = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-antigravity-tool-name-v1/live-tool-frames.json"
    ))
    .unwrap();
    assert_eq!(frames.len(), 4);
    let (scratch, store, binding) = fixture_on_runner("broca", "broca");
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for frame in frames {
        subscription
            .consume(serde_json::from_value(frame).unwrap())
            .await
            .unwrap();
    }
    assert!(subscription
        .unknown_control_kinds
        .lock()
        .unwrap()
        .is_empty());
    assert_eq!(subscription.cursor().unwrap().unwrap()["wal_seq"], 8);
}

#[tokio::test]
async fn tool_name_1118_runner_head_consumes_live_tool_frames() {
    consume_subscribe_file("session_subscribe.live_tool.jsonl", LIVE_TOOL, 21).await;
}

#[tokio::test]
async fn tool_name_1118_runner_head_consumes_live_steer_frames() {
    consume_subscribe_file("session_subscribe.live_steer.jsonl", LIVE_STEER, 24).await;
}
