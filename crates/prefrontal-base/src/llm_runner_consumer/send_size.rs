//! Measure certainly unsendable first prompts without building or journaling their wire text.

use super::{json, Value, MAX_SESSION_SEND_BODY_BYTES};
use std::io::Write;

pub const REPLACED_PROMPT: &str = "core_oversized_initial_prompt";
const STAND_IN: &str = "[initial prompt omitted: exceeds session.send frame limit]";

#[derive(Default)]
struct ByteCount(usize);

impl Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn json_bytes(value: &impl serde::Serialize) -> usize {
    let mut count = ByteCount::default();
    serde_json::to_writer(&mut count, value).expect("JSON values serialize");
    count.0
}

/// Only replace text whose length alone proves it cannot fit. Borderline sends,
/// prompt blocks and frozen requests retain the ordinary byte-for-byte path.
pub fn replace_oversized_prompt(payload: &mut Value) {
    replace_over_limit(payload, MAX_SESSION_SEND_BODY_BYTES);
}

fn replace_over_limit(payload: &mut Value, limit: usize) {
    if payload
        .get("prompt_blocks")
        .is_some_and(|value| !value.is_null())
        || payload.get("broca_frozen_request").is_some()
    {
        return;
    }
    let texts = if let Some(prompt) = payload
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|prompt| !prompt.trim().is_empty())
    {
        vec![prompt]
    } else if let Some(parts) = payload.get("parts").and_then(Value::as_array) {
        parts
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect()
    } else {
        return;
    };
    let separators = texts.len().saturating_sub(1);
    let raw_bytes = texts.iter().map(|text| text.len()).sum::<usize>() + separators;
    if raw_bytes <= limit || texts.iter().all(|text| text.trim().is_empty()) {
        return;
    }
    // send_prompt joins parts with newlines. Count their JSON escapes without
    // allocating either the joined prompt or a serialized copy of it.
    let prompt_json_bytes =
        2 + separators * 2 + texts.iter().map(|text| json_bytes(text) - 2).sum::<usize>();
    let payload_json_bytes = json_bytes(payload);
    if let Some(parts) = payload.get_mut("parts").and_then(Value::as_array_mut) {
        for part in parts {
            if let Some(part) = part.as_object_mut() {
                part.remove("text");
            }
        }
    }
    payload["prompt"] = json!(STAND_IN);
    payload[REPLACED_PROMPT] = json!({
        "payload_replaced": true,
        "prompt_json_bytes": prompt_json_bytes,
        "payload_json_bytes": payload_json_bytes,
    });
}

pub fn original_payload_bytes(payload: &Value) -> Option<usize> {
    payload.get(REPLACED_PROMPT)?["payload_json_bytes"]
        .as_u64()
        .map(|bytes| bytes as usize)
}

/// Called on the small request after exactly the same capability and mark
/// projection as a real send. The replacement metadata itself is never wire data.
pub(super) fn original_body_bytes(mut request: Value) -> usize {
    let measured = request
        .as_object_mut()
        .expect("send params")
        .remove(REPLACED_PROMPT)
        .expect("measured prompt");
    assert_eq!(
        request["prompt"], STAND_IN,
        "a measured initial prompt must not be rewritten"
    );
    let prompt_bytes = measured["prompt_json_bytes"]
        .as_u64()
        .expect("measured prompt length") as usize;
    crate::message_marks::wire_body(super::OP_SESSION_SEND, request)
        .expect("send params serialize")
        .len()
        - json_bytes(&STAND_IN)
        + prompt_bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measured_parts_match_real_json_escapes_and_newlines() {
        let mut payload = json!({"parts": [{"text": "é\n\"\\\u{0}"}, {"text": "tail\r\t"}]});
        let prompt = super::super::send_prompt(&payload).unwrap();
        let expected_payload_bytes = serde_json::to_vec(&payload).unwrap().len();
        replace_over_limit(&mut payload, 1);
        assert_eq!(
            Some(expected_payload_bytes),
            original_payload_bytes(&payload)
        );
        let request = json!({"prompt": STAND_IN, "model": {"id": "m"},
            REPLACED_PROMPT: payload[REPLACED_PROMPT]});
        let original = json!({"prompt": prompt, "model": {"id": "m"}});
        assert_eq!(
            original_body_bytes(request),
            crate::message_marks::wire_body(super::super::OP_SESSION_SEND, original)
                .unwrap()
                .len()
        );
    }

    #[test]
    fn near_limit_and_prompt_blocks_remain_unchanged() {
        for payload in [
            json!({"parts": [{"text": "12345"}]}),
            json!({"prompt_blocks": ["long prefix", "long body"]}),
            json!({"prompt": "long prompt", "broca_frozen_request": {"prompt": "frozen"}}),
        ] {
            let mut actual = payload.clone();
            replace_over_limit(&mut actual, 5);
            assert_eq!(actual, payload);
        }
    }

    #[test]
    fn measured_stand_in_cannot_reach_transport() {
        let mut payload =
            json!({"prompt": "long enough", "model": {"providerID": "openai", "modelID": "gpt-5"}});
        replace_over_limit(&mut payload, 1);
        let request = super::super::send_request(
            "session",
            "send",
            payload,
            super::super::SendToolMode::Inherit,
        )
        .unwrap();
        let error =
            super::super::session_call_body(super::super::OP_SESSION_SEND, request).unwrap_err();
        assert!(matches!(error, subc_client_rs::CallError::NotSent(_)));
        assert!(error.to_string().contains("must never reach transport"));
    }
}
