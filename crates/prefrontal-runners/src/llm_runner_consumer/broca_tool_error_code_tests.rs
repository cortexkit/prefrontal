//! Model Runner keeps a failed tool's own error code beside the result. Core
//! doesn't use it, so a chat must read the same with and without that member.
use super::super::{
    fixture_decoders::read_page_from_wire_value, parse_envelope, parse_subscription_event,
};
use serde_json::Value;

const CODE: &str = "provider_error_code";

fn sample(name: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-tool-error-code-v1")
        .join(name);
    std::fs::read_to_string(path).unwrap()
}

/// Take the code out of every result, and count how many had one.
fn without_code(value: &mut Value) -> usize {
    match value {
        Value::Object(members) => {
            usize::from(members.remove(CODE).is_some())
                + members.values_mut().map(without_code).sum::<usize>()
        }
        Value::Array(items) => items.iter_mut().map(without_code).sum(),
        _ => 0,
    }
}

#[test]
fn a_stored_chat_reads_the_same_with_a_tools_error_code() {
    let reply = sample("session.read.reply.json");
    let with: Value = parse_envelope("session.read", reply.as_bytes()).unwrap();
    let mut without = with.clone();
    assert_eq!(without_code(&mut without), 3);
    let with = read_page_from_wire_value(with).unwrap();
    assert!(with.messages.len() >= 3);
    assert_eq!(with, read_page_from_wire_value(without).unwrap());
}

#[test]
fn a_live_tool_result_reads_the_same_with_its_error_code() {
    let mut coded = 0;
    let frames = sample("session.subscribe.tool_results.jsonl");
    let frames: Vec<Value> = frames
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(frames.len(), 6);
    let read = |frame: &Value| {
        parse_subscription_event("sample", &serde_json::to_vec(frame).unwrap(), false).unwrap()
    };
    for frame in &frames {
        let event = read(frame);
        assert_eq!(
            event.tool_result_id.as_deref(),
            frame["unit"]["result"]["tool_call_id"].as_str()
        );
        let mut without = frame.clone();
        coded += without_code(&mut without);
        assert_eq!(event, read(&without));
    }
    assert_eq!(coded, 3);
}
