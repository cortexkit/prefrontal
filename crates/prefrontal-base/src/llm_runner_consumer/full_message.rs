//! Exact transcript reads keep source bodies separate from the compact list projection.

use super::{LlmRunnerConsumer, LlmRunnerReadPageMessage, LlmRunnerReadPagePart};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};
use std::path::Path;

/// Fetch only the selected call and the following range needed to find its results.
/// Each source request uses `read_page`'s 2 MiB cap, including oversized single records.
pub async fn broca_message(
    consumer: &LlmRunnerConsumer,
    project: &Path,
    session: &str,
    ordinal: u64,
) -> Result<Value, String> {
    let mut page = crate::bus::broca_run_events::read_as(
        "full_message",
        consumer.read_page(project, session, Some(ordinal), 1),
    )
    .await
    .or_else(super::exhausted_read_page)
    .map_err(|error| error.to_string())?;
    let snapshot = page.snapshot_identity();
    let mut messages = std::mem::take(&mut page.messages);
    if !messages.iter().any(|message| message.ordinal == ordinal) {
        return Err(format!("source no longer contains message [{ordinal}]"));
    }
    let mut cursor = ordinal;
    // A missing result must not make an observer scan an unbounded live conversation.
    for _ in 0..128 {
        let reply = message_page(&messages, ordinal)?;
        if reply.get("fullContentUnavailable").is_none() {
            return Ok(reply);
        }
        let Some(next) = page.next_from_ordinal else {
            return Ok(reply);
        };
        if next <= cursor {
            return Err("source repeated its transcript cursor".into());
        }
        cursor = next;
        page = match crate::bus::broca_run_events::read_as(
            "full_message",
            consumer.read_page(project, session, Some(next), 100),
        )
        .await
        {
            Err(error) if super::before_lineage_start(&error) => return Ok(reply),
            result => result.map_err(|error| error.to_string())?,
        };
        if page.snapshot_identity() != snapshot {
            return Err("the session's history changed while it was being read page by page, so the pages don't fit together; read it again".into());
        }
        messages.append(&mut page.messages);
    }
    Err("matching tool results were not found within 128 source pages".into())
}

pub fn message_page(messages: &[LlmRunnerReadPageMessage], ordinal: u64) -> Result<Value, String> {
    let message = messages
        .iter()
        .find(|message| message.ordinal == ordinal)
        .ok_or_else(|| format!("source no longer contains message [{ordinal}]"))?;
    let mut parts = Vec::new();
    let mut missing = Vec::new();
    let mut frames = message.verified_frames().iter().peekable();
    for (part_index, part) in message.parts.iter().enumerate() {
        if let Some((_, frame)) = frames.next_if(|(index, _)| *index == part_index) {
            let mut words = json!({"type":"text", "text":frame.words});
            if message.host_frames.is_some() {
                words["messageId"] = json!(frame.part_message_id(message.ordinal));
            }
            parts.extend([frame.display_edge(true), words, frame.display_edge(false)]);
            continue;
        }
        match part {
            // Full-message reads quote the model; host notes are not its words.
            LlmRunnerReadPagePart::Host { .. } => {}
            LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { name, input, .. }) => {
                let call_id = message.tool_call_ids.get(&part_index);
                let result =
                    matching_result(messages, ordinal, part_index, call_id.map(String::as_str));
                let mut value = json!({"type":"tool", "tool":name, "arguments":input, "argumentsTruncated":false});
                if let Some((content, is_error)) = result {
                    value["content"] = json!(result_text(content));
                    value["isError"] = json!(is_error);
                } else {
                    missing.push(name.clone());
                }
                parts.push(value);
            }
            LlmRunnerReadPagePart::ToolNotExecuted { name, reason } => {
                parts.push(super::read_message::not_executed_tool_view(
                    name,
                    reason.as_deref(),
                ));
            }
            LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text }) => {
                parts.push(json!({"type":"text","text":text}))
            }
            LlmRunnerReadPagePart::Injected { text } => {
                parts.push(json!({"type":"injected","text":text}))
            }
            LlmRunnerReadPagePart::Canonical(CanonicalPart::Reasoning { text }) => {
                parts.push(json!({"type":"reasoning","text":text}))
            }
            LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
                content,
                is_error,
                ..
            }) => {
                // An inline result already appears on the preceding tool call.
                if part_index.checked_sub(1).is_some_and(|previous| {
                    matches!(
                        message.parts[previous],
                        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { .. })
                    ) && message
                        .tool_call_ids
                        .get(&part_index)
                        .is_some_and(|id| message.tool_call_ids.get(&previous) == Some(id))
                }) {
                    continue;
                }
                parts.push(json!({"type":"tool","content":result_text(content),"isError":is_error}))
            }
            _ => {}
        }
    }
    let mut reply = json!({"messages":[{"ordinal":ordinal,"role":message.role,"parts":parts}]});
    if let Some((_, frame)) = &message.host_frame {
        reply["messages"][0]["host_frame"] = json!(frame.fact);
    }
    if let Some(frames) = &message.host_frames {
        reply["messages"][0]["personPartsOnly"] = json!(true);
        if !frames.is_empty() {
            let facts: Vec<_> = frames.iter().map(|(_, frame)| &frame.fact).collect();
            reply["messages"][0]["host_frames"] = json!(facts);
        }
    }
    if message.notice {
        reply["messages"][0]["notice"] = json!(true);
    }
    if !missing.is_empty() {
        reply["fullContentUnavailable"] = json!(format!(
            "matching tool result not retained or not yet recorded for {}",
            missing.join(", ")
        ));
    }
    Ok(reply)
}

fn matching_result<'a>(
    messages: &'a [LlmRunnerReadPageMessage],
    ordinal: u64,
    part_index: usize,
    call_id: Option<&str>,
) -> Option<(&'a Value, bool)> {
    let mut ordered = messages.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|message| message.ordinal);
    let mut unanswered = Vec::new();
    for message in ordered {
        for (index, part) in message.parts.iter().enumerate() {
            let id = message.tool_call_ids.get(&index).map(String::as_str);
            match part {
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { .. }) => {
                    unanswered.push((message.ordinal, index, id))
                }
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
                    content,
                    is_error,
                    ..
                }) => {
                    let slot = match id {
                        Some(id) => unanswered.iter().position(|(_, _, call)| *call == Some(id)),
                        None => (!unanswered.is_empty()).then_some(0),
                    };
                    if let Some(slot) = slot {
                        let call = unanswered.remove(slot);
                        if call == (ordinal, part_index, call_id) {
                            return Some((content, *is_error));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    None
}

/// Broca's text envelope carries the tool's bytes, not printable JSON wrapping.
pub fn text_output(content: &Value) -> Option<&str> {
    (content["kind"] == "text")
        .then(|| content["text"].as_str())
        .flatten()
}

fn result_text(content: &Value) -> String {
    if let Some(text) = text_output(content) {
        return text.to_owned();
    }
    // Broca's media-enabled tool output contains references, not printable JSON.
    // Leave other legacy envelopes unchanged.
    if content["kind"] == "parts" {
        if let Some(parts) = content["parts"].as_array() {
            if parts.iter().any(|part| part["kind"] == "media") {
                return parts
                    .iter()
                    .filter(|part| part["kind"] == "text")
                    .filter_map(|part| part["text"].as_str())
                    .collect();
            }
        }
    }
    match content {
        Value::String(text) => text.clone(),
        Value::Array(blocks) => blocks
            .iter()
            .filter(|block| block.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|block| block.get("text").and_then(Value::as_str))
            .collect(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod tests {
    use super::*;

    async fn rendered(page: Value, ordinal: u64, offset: usize) -> String {
        let result = crate::work_view_render::render_show_with_transcript(
            &json!({"value":{"item":{"id":"wi_x"},"executions":[{"sessionId":"worker"}]},"transcript_message":ordinal,"offset":offset,"now_ms":0}),
            |_| { let page = page.clone(); async move { Ok(page) } },
        ).await.unwrap();
        result["rendered_text"].as_str().unwrap().to_string()
    }

    pub async fn assert_unavailable_rendered(page: Value, ordinal: u64) {
        let reason = page["fullContentUnavailable"].as_str().unwrap().to_string();
        let text = rendered(page, ordinal, 0).await;
        assert!(
            text.starts_with(&format!("full content unavailable: {reason};")),
            "{text}"
        );
    }

    pub async fn assert_full_paging(page: Value, ordinal: u64, input: &Value, output: &str) {
        use crate::tool_result_pages::{fits, MAX_MODEL_VISIBLE_BYTES};

        let expected = format!("T: bash\ninput: {input}\noutput: {output}");
        let total = expected.chars().count();
        let mut offset = 0;
        let mut recovered = String::new();
        while offset < total {
            let text = rendered(page.clone(), ordinal, offset).await;
            assert!(fits(&text, MAX_MODEL_VISIBLE_BYTES));
            let (header, content) = text.split_once('\n').unwrap();
            let (chunk, continuation) = content
                .rsplit_once("\ncontinue with ")
                .map_or((content, None), |(chunk, next)| (chunk, Some(next)));
            let end = offset + chunk.chars().count();
            assert!(end > offset && end <= total);
            assert_eq!(
                header,
                format!("[{ordinal}] assistant · characters {offset}-{end} of {total}")
            );
            if end < total {
                assert_eq!(continuation.unwrap(), format!("transcript_message={ordinal}, offset={end}: work(action=\"show\", id=\"wi_x\", transcript_message={ordinal}, offset={end})"));
            } else {
                assert!(offset > 0, "oversized text did not paginate");
                assert!(continuation.is_none());
            }
            recovered.push_str(chunk);
            offset = end;
        }
        assert_eq!(recovered, expected);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn broca_exact_message_reads_arguments_and_matching_results_across_capped_pages() {
        let input = json!({"command":format!("{}INPUT-END", "é".repeat(49_000))});
        let output = format!("{}OUTPUT-END", "o".repeat(4096));
        let source_input = input.clone();
        let source_output = output.clone();
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = requests.clone();
        let consumer = crate::test_support::runner::transcript_claim_consumer_for_test(
            std::sync::Arc::new(move |params| {
                captured.lock().unwrap().push(params.clone());
                assert_eq!(params["max_bytes"], 2 * 1024 * 1024);
                match params["from_ordinal"].as_u64().unwrap() {
                    203 => {
                        json!({"history_version":1,"incarnation":"full-message-record","lineage_state":{}, "messages":[{"ordinal":203,"mid":"m203","message":{"role":"assistant","content":[{"type":"tool_call","tool_name":"bash","tool_call_id":"call","input":source_input}]}}],"next_from_ordinal":204})
                    }
                    204 => {
                        json!({"history_version":1,"incarnation":"full-message-record","lineage_state":{}, "messages":[{"ordinal":204,"mid":"m204","message":{"role":"tool","content":[{"type":"tool_result","tool_call_id":"unrelated","output":"WRONG RESULT"},{"type":"tool_result","tool_call_id":"call","output":source_output}]}}]})
                    }
                    other => panic!("unexpected source ordinal {other}"),
                }
            }),
        );
        let page = broca_message(&consumer, Path::new("/work/repo"), "worker", 203)
            .await
            .unwrap();
        assert_eq!(requests.lock().unwrap().len(), 2);
        assert!(page.get("fullContentUnavailable").is_none());
        assert_full_paging(page, 203, &input, &output).await;
    }

    #[cfg(test)]
    #[tokio::test]
    async fn missing_tool_result_is_explicit_not_an_honest_looking_full_message() {
        let message = super::super::read_page_from_wire_value(json!({"history_version":1,"incarnation":"full-message-record","lineage_state":{},"messages":[{"ordinal":187,"mid":"m187","message":{"role":"assistant","content":[{"type":"tool_call","tool_name":"bash","input":{"command":"missing"}}]}}]})).unwrap();
        let page = message_page(&message.messages, 187).unwrap();
        let text = rendered(page, 187, 0).await;
        assert!(text.contains("full content unavailable: matching tool result not retained or not yet recorded for bash; showing the summary"), "{text}");
    }
}
