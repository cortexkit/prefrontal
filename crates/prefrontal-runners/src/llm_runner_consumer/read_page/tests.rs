use super::*;

// Re-decode the filtered wire page to check the in-place filter in decode_read_page.
fn decode_read_page_from_copies(mut value: Value) -> Result<LlmRunnerReadPage, serde_json::Error> {
    if let Some(messages) = value.get_mut("messages").and_then(Value::as_array_mut) {
        messages.iter_mut().for_each(discard_undecodable_host_frame);
    }
    let typed: ReadPage = serde_json::from_value(value.clone())?;
    let mut frames = Vec::new();
    let mut accepted = typed.messages.iter().map(|entry| {
        let frame = verified_host_frames(entry);
        let role = (!frame.frames.is_empty())
            .then_some("user")
            .or(entry.message["role"]
                .as_str()
                .or_else(|| (entry.message["type"] == "synthetic").then_some("synthetic"))
                .or(entry.role.as_deref()))
            .unwrap_or_default();
        let mut checked = entry.clone();
        if let Some(parts) = entry.message["content"]
            .as_array()
            .or_else(|| entry.message["parts"].as_array())
        {
            for (index, part) in parts.iter().enumerate() {
                if part["host"] == true
                    || part["host_code"].is_string()
                    || runner_server_fallback_part(part)
                {
                    let key = part["part"]
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| index.to_string());
                    if !checked.host_parts.iter().any(|fact| fact.part == key) {
                        let mut fact = HostPart::new(key);
                        fact.host_code = part["host_code"].as_str().map(str::to_owned);
                        checked.host_parts.push(fact);
                    }
                }
            }
        }
        let keys = checked
            .host_parts
            .iter()
            .map(|fact| fact.part.as_str())
            .collect::<Vec<_>>();
        if checked.check_host_parts(role, &keys).is_ok() {
            frames.push(frame);
            true
        } else {
            false
        }
    });
    value["messages"]
        .as_array_mut()
        .expect("typed read page has messages")
        .retain(|_| accepted.next().unwrap_or(false));
    let typed: ReadPage = serde_json::from_value(value.clone())?;
    if let Ok(envelope) = serde_json::from_value::<LlmRunnerReadEnvelope>(value.clone()) {
        if !typed
            .messages
            .iter()
            .any(|entry| entry.message["type"] == "synthetic")
        {
            return Ok(read_envelope_to_page_with_frames(envelope, frames));
        }
    }
    let state = value
        .get("lineage_state")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let host_facts = serde_json::from_value(value["messages"].clone())?;
    let mut page = contract_read_page_with_host_facts(typed, host_facts, frames);
    page.lineage_state = serde_json::from_value(state)?;
    Ok(page)
}

fn transcript_message(ordinal: u64, bytes: usize) -> Value {
    let body = "line of tool output with \"quotes\" and\ttabs\n".repeat(bytes / 44 + 1);
    let message = if ordinal % 2 == 0 {
        json!({"role": "assistant", "content": [
            {"type": "text", "text": "Running the next check."},
            {"type": "tool_call", "tool_name": "bash", "tool_call_id": format!("call-{ordinal}"),
             "input": {"command": body}}
        ]})
    } else {
        json!({"role": "tool", "content": [
            {"type": "tool_result", "tool_call_id": format!("call-{}", ordinal - 1), "output": body}
        ]})
    };
    json!({"ordinal": ordinal, "mid": format!("m{ordinal}"), "message": message})
}

fn wire_page(messages: Vec<Value>) -> Value {
    json!({
        "history_version": 1,
        "incarnation": "session-incarnation",
        "lineage_state": {},
        "messages": messages,
    })
}

#[test]
fn read_page_keeps_changed_user_messages_and_skips_misattributed_rows() {
    let sample: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("changed-by.json").unwrap())
            .unwrap();
    let user = sample["read_entry"].clone();
    let mut assistant = transcript_message(4, 90);
    assistant["changed_by"] = user["changed_by"].clone();
    let after = transcript_message(6, 90);
    let mut wire = wire_page(vec![user, assistant, after]);
    wire["next_from_ordinal"] = json!(7);

    let page = decode_read_page(wire).unwrap();
    assert_eq!(page.next_from_ordinal, Some(7));
    assert_eq!(page.messages.len(), 2);
    assert_eq!(page.messages[0].role, "user");
    assert_eq!(page.messages[1].mid.as_deref(), Some("m6"));
}

fn assert_shown_tool_names(wire: Value, ordinal: u64, expected: &[&str]) {
    let page = decode_read_page(wire).unwrap();
    let view =
        crate::llm_runner_consumer::full_message::message_page(&page.messages, ordinal).unwrap();
    let names = view["messages"][0]["parts"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|part| part["tool"].as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, expected);
}

#[test]
fn read_page_shows_tool_name_from_runner_display_facts_vector() {
    let vectors: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("read-display-facts.json").unwrap(),
    )
    .unwrap();
    let mut wire = vectors["tool_name_page"].clone();
    assert_shown_tool_names(wire.clone(), 2, &["echo"]);

    wire["messages"][0]["tool_times"][0]
        .as_object_mut()
        .unwrap()
        .remove("name")
        .unwrap();
    assert_shown_tool_names(wire, 2, &["mcp_host_echo"]);
}

#[test]
fn thalamus_antigravity_tool_name_read_page() {
    let wire: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-antigravity-tool-name-v1/session-read.json"
    ))
    .unwrap();
    assert_shown_tool_names(wire.clone(), 2, &["echo"]);
    assert_shown_tool_names(wire, 6, &["echo"]);
}

#[test]
fn thalamus_antigravity_tool_name_describe() {
    let describe: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-antigravity-tool-name-v1/role-describe.json"
    ))
    .unwrap();
    serde_json::from_value::<cortexkit_role_llm_runner::describe::RoleDescribe>(describe.clone())
        .unwrap();
    cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
}

#[test]
fn read_page_shows_tool_names_by_call_id_in_gemini_steps() {
    let wire = wire_page(vec![json!({
        "ordinal": 1,
        "mid": "m1",
        "message": {
            "role": "assistant",
            "kind": "model",
            "parts": [
                {"functionCall": {"id": "call-1", "name": "first_body_name", "args": {}}},
                {"functionCall": {"id": "call-2", "name": "second_body_name", "args": {}}}
            ]
        },
        "tool_times": [
            {"tool_call_id": "call-1", "started_at": 10},
            {"tool_call_id": "call-2", "name": "second_display_name"}
        ]
    })]);
    assert_shown_tool_names(wire, 1, &["first_body_name", "second_display_name"]);
}

#[test]
fn read_page_shows_tool_name_for_a_native_opencode_call() {
    let wire = wire_page(vec![json!({
        "ordinal": 1,
        "mid": "m1",
        "role": "assistant",
        "message": {
            "type": "assistant",
            "content": [{
                "type": "tool", "id": "call-1", "name": "mcp_host_echo",
                "state": {"status": "completed", "input": {}, "content": "ok"}
            }]
        },
        "tool_times": [{"tool_call_id": "call-1", "name": "echo"}]
    })]);
    assert_shown_tool_names(wire, 1, &["echo"]);
}

fn assert_same_page(wire: Value) -> LlmRunnerReadPage {
    let before = decode_read_page_from_copies(wire.clone()).unwrap();
    let after = decode_read_page(wire).unwrap();
    assert_eq!(after, before);
    after
}

#[test]
fn large_read_page_matches_original_decoder() {
    let wire = wire_page((0..300).map(|row| transcript_message(row, 7_000)).collect());
    assert_eq!(assert_same_page(wire).messages.len(), 300);
}

#[test]
fn read_page_with_inline_host_parts_matches_original_decoder() {
    let mut wire = wire_page((0..4).map(|row| transcript_message(row, 200)).collect());
    wire["messages"][0]["message"]["content"][0]["host"] = json!(true);
    wire["messages"][0]["message"]["content"][0]["part"] = json!("p0");
    wire["next_from_ordinal"] = json!(4);
    let page = assert_same_page(wire);
    assert_eq!(page.messages.len(), 4);
    assert_eq!(page.next_from_ordinal, Some(4));
}

#[test]
fn read_pages_with_recorded_host_facts_match_original_decoder() {
    use crate::llm_runner_consumer::synthetic_host_codes_0848_tests as synthetic;
    use crate::test_support::{host_frame_lists, steer_frame_claude_code};

    for case in host_frame_lists::host_frame_lists() {
        let wire = wire_page(vec![case.entry]);
        if case.words.is_some() {
            assert_same_page(wire);
        } else {
            assert_same_error(wire);
        }
    }

    let sample = steer_frame_claude_code::steer_frames().nth(2).unwrap();
    let unframed = sample.without_host_frame();
    let mut broken = unframed.clone();
    broken["host_frame"] = sample.entry["host_frame"].clone();
    broken["host_frame"]["head_bytes"] = json!(u64::MAX);
    let decoded = assert_same_page(wire_page(vec![broken]));
    assert_eq!(decoded, assert_same_page(wire_page(vec![unframed])));

    let sample = synthetic::sample();
    let synthetic_entry = sample["cases"][0]["read"].clone();
    let page = assert_same_page(synthetic::page(synthetic_entry.clone()));
    assert_eq!(page.messages[0].role, "synthetic");

    let mut invalid_entry = sample["invalid_cases"][0]["read"].clone();
    invalid_entry["role"] = json!("tool");
    let valid_entry = transcript_message(2, 200);
    let mut mixed = wire_page(vec![invalid_entry, valid_entry, synthetic_entry]);
    mixed["next_from_ordinal"] = json!(10);
    let page = assert_same_page(mixed);
    assert_eq!(page.messages.len(), 2);
    assert_eq!(page.next_from_ordinal, Some(10));
}

fn assert_same_error(wire: Value) {
    let before = decode_read_page_from_copies(wire.clone()).unwrap_err();
    let after = decode_read_page(wire).unwrap_err();
    assert_eq!(after.to_string(), before.to_string());
}

/// `rows` messages of `bytes` each, forty to a page.
async fn transcript_page(
    from: u64,
    rows: u64,
    bytes: usize,
) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
    let end = (from + 40).min(rows);
    let messages = (from..end).map(|row| {
        let mut message = transcript_message(row, bytes);
        message["written_at"] = json!(row + 1);
        message
    });
    let mut wire = wire_page(messages.collect());
    if end < rows {
        wire["next_from_ordinal"] = json!(end);
    }
    contract_read_reply(wire)
}

#[tokio::test]
async fn an_outline_lacks_only_the_contents_before_the_newest_step() {
    use prefrontal_core::manager::canonical::CanonicalPart;

    let without_contents = |mut messages: Vec<CanonicalMessage>| {
        for part in messages.iter_mut().flat_map(|message| &mut message.parts) {
            match part {
                CanonicalPart::Text { text } | CanonicalPart::Reasoning { text } => text.clear(),
                CanonicalPart::ToolCall { input: value, .. }
                | CanonicalPart::ToolResult { content: value, .. } => *value = Value::Null,
                CanonicalPart::TurnEnd { .. } => {}
            }
        }
        messages
    };
    // Even rows are calls and odd ones their results, so these end inside a call
    // and after one.
    for rows in [101, 102] {
        let (full, _) =
            read_complete_transcript_observed(|from| transcript_page(from, rows, 20_000))
                .await
                .unwrap();
        let (outline, gap, complete) =
            read_transcript_outline(|from| transcript_page(from, rows, 20_000))
                .await
                .unwrap();
        assert!(gap.is_none() && !complete);
        assert_eq!(outline[100..], full[100..]);
        let CanonicalPart::ToolResult { content, .. } = &outline[51].parts[0] else {
            panic!("a result follows each call");
        };
        assert!(content.is_null());
        assert_eq!(without_contents(outline), without_contents(full));
    }
}

#[tokio::test]
async fn a_short_transcript_is_read_in_full_for_an_outline() {
    let read = |from| transcript_page(from, 60, 200);
    let (full, _) = read_complete_transcript_observed(read).await.unwrap();
    assert_eq!(
        read_transcript_outline(read).await.unwrap(),
        (full, None, true)
    );
}

#[test]
fn malformed_read_entries_fail_as_in_original_decoder() {
    assert_same_error(wire_page(vec![transcript_message(1, 200), Value::Null]));
    let mut entry = transcript_message(1, 200);
    entry["ordinal"] = json!("not an ordinal");
    assert_same_error(wire_page(vec![entry]));
}
