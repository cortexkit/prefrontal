//! Exact Broca serve responses shared by the provider-fallback reader tests.

use serde_json::{json, Value};

use crate::llm_runner_consumer::LlmRunnerReadPage;
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};

pub const SAMPLES: &[(&str, &[u8])] = &[
    (
        "session.read.default.json",
        include_bytes!(
            "../../../test-vectors/broca-provider-fallback-v1/session.read.default.json"
        ),
    ),
    (
        "session.read.descriptors.json",
        include_bytes!(
            "../../../test-vectors/broca-provider-fallback-v1/session.read.descriptors.json"
        ),
    ),
    (
        "session.history.default.json",
        include_bytes!(
            "../../../test-vectors/broca-provider-fallback-v1/session.history.default.json"
        ),
    ),
];

pub const CALL_ID: &str = "toolu_Example000000000000003e8";

pub fn captures() -> impl Iterator<Item = (&'static str, Value)> {
    SAMPLES.iter().map(|(name, bytes)| {
        let reply: Value = serde_json::from_slice(bytes).unwrap();
        (*name, reply["result"].clone())
    })
}

/// History uses the same message rows as a read page but has no lineage state.
/// Supply an empty state only when exercising a read-only consumer with history rows.
pub fn as_read_answer(mut answer: Value) -> Value {
    answer
        .as_object_mut()
        .unwrap()
        .entry("lineage_state")
        .or_insert(json!({}));
    answer
}

pub fn fallback(answer: &Value) -> &Value {
    &answer["messages"][1]["message"]["content"][1]
}

pub fn assert_no_fallback_text(text: &str) {
    for marker in [
        "provider_fallback",
        "claude-opus-5-5",
        "claude-opus-4-8",
        "\"trigger\"",
    ] {
        assert!(!text.contains(marker), "fallback metadata leaked: {marker}");
    }
}

pub fn assert_page(page: &LlmRunnerReadPage, answer: &Value) {
    assert_eq!(page.messages.len(), 4);
    assert_eq!(page.messages[1].parts.len(), 3);
    assert_eq!(page.messages[1].tool_call_ids.len(), 1);
    assert_eq!(
        page.messages[1].tool_call_ids.get(&2).map(String::as_str),
        Some(CALL_ID)
    );
    assert_eq!(
        page.lineage_state.usage.as_ref(),
        answer["lineage_state"].get("usage")
    );
}

pub fn assert_messages(messages: &[CanonicalMessage], answer: &Value) {
    assert_eq!(messages.len(), 4);
    let text: Vec<_> = messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            CanonicalPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, ["Synthetic prompt", "done"]);
    let reasoning: Vec<_> = messages[1]
        .parts
        .iter()
        .filter_map(|part| match part {
            CanonicalPart::Reasoning { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        reasoning,
        [
            answer["messages"][1]["message"]["content"][0]["text"]
                .as_str()
                .unwrap(),
            answer["messages"][1]["message"]["content"][2]["text"]
                .as_str()
                .unwrap()
        ]
    );
    let calls: Vec<_> = messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            CanonicalPart::ToolCall {
                name,
                call_id,
                input,
                ..
            } => Some((name.as_str(), call_id.as_deref(), input)),
            _ => None,
        })
        .collect();
    assert_eq!(
        calls,
        [(
            "submit_result",
            Some(CALL_ID),
            &answer["messages"][1]["message"]["content"][3]["input"]
        )]
    );
    let results: Vec<_> = messages
        .iter()
        .flat_map(|message| &message.parts)
        .filter_map(|part| match part {
            CanonicalPart::ToolResult {
                content, is_error, ..
            } => Some((content, *is_error)),
            _ => None,
        })
        .collect();
    assert_eq!(results, [(&json!({"kind":"text","text":"worked"}), false)]);
}

#[test]
fn provider_fallback_captured_bytes_match_sha256sums() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-provider-fallback-v1/SHA256SUMS");
    assert_eq!(SAMPLES.len(), 3);
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}"
        );
    }
    for (_, answer) in captures() {
        let part = fallback(&answer);
        assert_eq!(part["type"], "provider_fallback");
        assert_eq!(part["from_model"], "claude-opus-5-5");
        assert_eq!(part["to_model"], "claude-opus-4-8");
        let raw: Value = serde_json::from_str(part["raw"].as_str().unwrap()).unwrap();
        assert_eq!(raw["trigger"]["type"], "refusal");
        if let Some(usage) = answer["lineage_state"].get("usage") {
            assert_eq!(
                usage,
                &json!({"input_tokens":6,"cached_input_tokens":40136,"cache_write_tokens":4,"output_tokens":31411})
            );
            assert!(usage.get("reasoning_tokens").is_none());
        }
    }
}
