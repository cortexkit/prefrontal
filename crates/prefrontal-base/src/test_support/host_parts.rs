use crate::llm_runner_consumer::{read_snapshot_from_wire_value, LlmRunnerReadSnapshot};
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use serde_json::{json, Value};

pub const CODES: &[u8] =
    include_bytes!("../../../../test-vectors/llm-runner-host-parts-0846/display-host-codes.json");

pub fn case(index: usize) -> Value {
    serde_json::from_slice::<Value>(CODES).unwrap()["cases"][index].clone()
}

pub fn page(index: usize) -> Value {
    json!({
        "messages": [case(index)["read"]],
        "incarnation": "host-parts-0846", "history_version": 0, "lineage_state": {}
    })
}

pub fn snapshot(index: usize) -> LlmRunnerReadSnapshot {
    read_snapshot_from_wire_value(page(index)).unwrap()
}

pub fn reasoning_page(index: usize) -> Value {
    let mut raw = page(index);
    // Exercise core's recognized reasoning profile with the published display
    // parts, preserving the fixture's part keys, host facts and marker text.
    raw["messages"][0]["message"]["content"] = case(index)["row"]["parts"].clone();
    raw
}

pub fn marker(index: usize) -> String {
    case(index)["read"]["message"]["content"][0]["signature"]
        .as_str()
        .unwrap()
        .to_owned()
}

pub fn quote(messages: &[CanonicalMessage]) -> String {
    messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            CanonicalPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}
