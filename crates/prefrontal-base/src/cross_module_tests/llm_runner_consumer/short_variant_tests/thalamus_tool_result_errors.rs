use crate::llm_runner_consumer::*;
use crate::test_support::runner::ScriptedBroca;
use crate::thalamus_tool_result_errors_samples::{samples, RESULT_TEXT};
use crate::work_view_render::transcript::{render_for_item, render_message};
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::canonical::MessageOrder;
use serde_json::json;
use std::path::Path;
use std::sync::Arc;

const OPENCODE_ERROR: &str = r#"{"error":{"type":"unknown","message":"Approval needed 🪄\nCall again with {\"resume_id\":\"probe\"}."},"content":[]}"#;

#[tokio::test]
async fn thalamus_tool_result_errors_read_and_render_without_losing_the_outcome() {
    let root = Path::new("/synthetic");
    for (name, sample) in samples() {
        let failed = name.ends_with("-true");
        let opencode = name.starts_with("opencode2-");
        let call = &sample["run_tool_calls"]["calls"][0];
        let call_id = call["tool_call_id"].as_str().unwrap();
        let call_ordinal = call["ordinal"].as_u64().unwrap();
        let result_ordinal = call["result_ordinal"].as_u64().unwrap();
        let read = sample["session_read"].clone();
        let count = read["messages"].as_array().unwrap().len();
        let runner = ScriptedBroca::new(Arc::new(move |_, request| {
            assert_eq!(request["method"], OP_SESSION_READ, "{name}");
            let reply = read.clone();
            Box::pin(async move { Ok(reply) })
        }));
        let consumer = runner.consumer();
        let page = consumer
            .read_page(root, name, None, 100)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(page.messages.len(), count, "{name}: row was dropped");

        let body = if opencode && failed {
            json!({"message": RESULT_TEXT, "type": "unknown"})
        } else {
            json!([{"type": "text", "text": RESULT_TEXT}])
        };
        let result = CanonicalPart::ToolResult {
            call_id: Some(call_id.into()),
            content: body.clone(),
            is_error: failed,
        };
        let row = page
            .messages
            .iter()
            .find(|row| row.ordinal == result_ordinal)
            .unwrap();
        assert!(
            row.parts
                .contains(&LlmRunnerReadPagePart::Canonical(result.clone())),
            "{name}"
        );

        let full_content = if opencode && failed {
            body.to_string()
        } else {
            RESULT_TEXT.into()
        };
        let full = full_message::message_page(&page.messages, call_ordinal).unwrap();
        assert!(full.get("fullContentUnavailable").is_none(), "{name}");
        assert_eq!(
            full["messages"][0]["parts"][0],
            json!({
                "type": "tool", "tool": "probe_no_properties", "arguments": {},
                "argumentsTruncated": false, "content": full_content, "isError": failed,
            }),
            "{name}"
        );
        let detail = render_message(&full, "sample", call_ordinal as i64, 0, "").unwrap();
        assert!(
            detail.contains(&format!("output: {full_content}")),
            "{name}: {detail}"
        );

        let transcript = service_items::runner_transcript_page(page);
        let part = &transcript["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["ordinal"] == call_ordinal)
            .unwrap()["parts"][0];
        let mut expected = json!({
            "type": "tool", "tool": "probe_no_properties", "arguments": "{}",
            "argumentsTruncated": false, "outputBytes": if opencode && failed { 95 } else { 91 },
        });
        if failed {
            expected["isError"] = json!(true);
        }
        assert_eq!(part, &expected, "{name}");
        let summary = render_for_item(&transcript, 0, "sample").text();
        let outcome = if failed { "error:" } else { "91 bytes" };
        assert!(
            summary.contains(&format!(
                "[{call_ordinal}] T: probe_no_properties → {outcome}"
            )),
            "{name}: {summary}"
        );

        let snapshot = consumer.read_snapshot(root, name).await.unwrap();
        let end = snapshot
            .messages
            .iter()
            .position(|row| row.seq == Some(MessageOrder::Ordinal(result_ordinal)))
            .unwrap();
        assert!(snapshot.messages[end].parts.contains(&result), "{name}");
        // Stop at the result so the final assistant reply can't hide an open call.
        let through_result = &snapshot.messages[..=end];
        assert!(
            crate::task_lifecycle::worker_visibility::visible_running_tool(
                None,
                Some(through_result)
            )
            .is_none(),
            "{name}"
        );
        if !opencode {
            assert_eq!(
                crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages[..end])
                    .unwrap()
                    .key,
                call_id,
                "{name}"
            );
        }
    }
}

#[test]
fn thalamus_tool_result_errors_model_bytes_are_not_a_transcript_parse_error() {
    for (name, sample) in samples() {
        let failed = name.ends_with("-true");
        let opencode_error = failed && name.starts_with("opencode2-");
        let model = &sample["model_tool_result"];
        let text = model["content"].as_str().unwrap();
        let expected = if opencode_error {
            OPENCODE_ERROR
        } else {
            RESULT_TEXT
        };
        assert_eq!(text.as_bytes(), expected.as_bytes(), "{name}");
        assert_eq!(text.len(), if opencode_error { 118 } else { 59 }, "{name}");
        assert_eq!(
            model["is_error"].as_bool(),
            match name {
                "opencode2-messages-true" | "pi-messages-true" => Some(true),
                "pi-messages-false" => Some(false),
                _ => None,
            },
            "{name}"
        );

        // The native read and display captures don't contain the model envelope.
        // Check the production result-part decoder with those bytes as opaque text.
        let part = wire_content_to_part(
            json!({"type": "tool_result", "content": text, "is_error": failed}),
        );
        assert_eq!(
            part,
            Some(CanonicalPart::ToolResult {
                call_id: None,
                content: json!(text),
                is_error: failed,
            }),
            "{name}"
        );
        assert!(
            !crate::tool_result_diagnostics::is_json_dump("probe_no_properties", text),
            "{name}"
        );
    }
}
