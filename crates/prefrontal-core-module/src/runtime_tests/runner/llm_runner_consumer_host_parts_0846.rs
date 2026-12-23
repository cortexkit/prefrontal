//! Reader conformance for the published host-part bodies and reasoning profile.

use crate::llm_runner_consumer::{
    full_message, parse_subscription_event, read_page_from_wire_value,
    read_snapshot_from_wire_value, wire_content_to_page_part, LlmRunnerConsumer,
    LlmRunnerReadPagePart, RawCallTransport, OP_RUN_RESULT, OP_SESSION_READ,
    SERVER_FALLBACK_PREFIX, SERVER_FALLBACK_USAGE_PREFIX,
};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const PARTS: &[u8] = include_bytes!(
    "../../../../../test-vectors/llm-runner-host-parts-0846/display-host-parts.json"
);

pub(crate) use crate::test_support::host_parts::{
    case, marker, page, quote, reasoning_page, snapshot, CODES,
};

#[test]
fn host_parts_0846_read_facts_use_runner_keys_not_array_indices() {
    for key_metadata in [
        json!({"part_keys": ["host-key", "reply-key"]}),
        json!({"part_digests": [
            {"part":"host-key", "digest":"0".repeat(64)},
            {"part":"reply-key", "digest":"1".repeat(64)}
        ]}),
    ] {
        let mut raw = page(4);
        let entry = &mut raw["messages"][0];
        entry["message"]["content"] = json!([
            {"type":"reasoning", "text":"Host bookkeeping"},
            {"type":"text", "text":"Model reply"}
        ]);
        entry["host_parts"] = json!([{"part":"host-key", "host_code":"server_fallback"}]);
        entry
            .as_object_mut()
            .unwrap()
            .extend(key_metadata.as_object().unwrap().clone());
        for opaque_entry in [false, true] {
            let mut raw = raw.clone();
            if opaque_entry {
                // An unfamiliar body sends the whole page through the pinned
                // contract decoder; the following entry must keep its facts.
                raw["messages"].as_array_mut().unwrap().insert(
                    0,
                    json!({
                        "ordinal":3, "mid":"opaque", "role":"assistant", "message":null
                    }),
                );
            }
            let canonical = read_snapshot_from_wire_value(raw.clone()).unwrap();
            assert_eq!(
                canonical.messages.last().unwrap().parts,
                vec![CanonicalPart::Text {
                    text: "Model reply".into()
                }]
            );
            let decoded = read_page_from_wire_value(raw).unwrap();
            let display = crate::manager_runtime::runner_transcript_page(decoded);
            assert_eq!(
                display["messages"].as_array().unwrap().last().unwrap()["parts"][0],
                json!({
                    "type":"reasoning", "text":"Host bookkeeping", "host":true, "host_code":"server_fallback"
                })
            );
        }
    }

    let mut unmapped = page(4);
    unmapped["messages"][0]["message"]["content"] = json!([
        {"type":"text", "text":"Unmapped opaque body"}
    ]);
    unmapped["messages"][0]["host_parts"] = json!([{"part":"0"}]);
    assert_eq!(
        quote(&read_snapshot_from_wire_value(unmapped).unwrap().messages),
        "Unmapped opaque body"
    );
}

#[test]
fn host_parts_0846_explicit_part_keys_and_host_fields_exclude_model_quotes() {
    for host_part in [
        json!({"type":"text", "part":"host-key", "text":"Host bookkeeping"}),
        json!({"type":"reasoning", "text":"Host bookkeeping", "host":true}),
        json!({"type":"text", "text":"Host bookkeeping", "host":true, "host_code":"server_fallback"}),
    ] {
        let mut raw = page(4);
        raw["messages"][0]["message"]["content"] = json!([host_part]);
        raw["messages"][0]["host_parts"] = json!([{"part":"host-key"}]);
        assert!(
            read_snapshot_from_wire_value(raw.clone()).unwrap().messages[0]
                .parts
                .is_empty()
        );
        let display =
            crate::manager_runtime::runner_transcript_page(read_page_from_wire_value(raw).unwrap());
        assert_eq!(display["messages"][0]["parts"][0]["host"], true);
    }
}

#[test]
fn host_parts_0846_fallback_signatures_mark_only_signed_reasoning_prefixes() {
    for prefix in [SERVER_FALLBACK_PREFIX, SERVER_FALLBACK_USAGE_PREFIX] {
        for kind in ["thinking", "reasoning"] {
            let marked = json!({"type":kind, "text":"Host bookkeeping", "signature":format!("{prefix}malformed")});
            assert!(matches!(
                wire_content_to_page_part(marked),
                Some(LlmRunnerReadPagePart::Host { .. })
            ));
        }
        for model_part in [
            json!({"type":"reasoning", "text":format!("{prefix}model text")}),
            json!({"type":"reasoning", "text":"Model reasoning", "signature":format!("not-{prefix}signature")}),
            json!({"type":"text", "text":"Model reply", "signature":format!("{prefix}signature")}),
        ] {
            assert!(matches!(
                wire_content_to_page_part(model_part),
                Some(LlmRunnerReadPagePart::Canonical(_))
            ));
        }
    }
}

struct Captured {
    method: &'static str,
    body: Value,
}

impl RawCallTransport for Captured {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        request: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&request).unwrap();
            if request["method"] == "role.describe" {
                return Ok(crate::test_support::runner::NO_DISPLAY_FACTS_DESCRIBE.to_vec());
            }
            assert_eq!(request["method"], self.method);
            if self.method == OP_SESSION_READ {
                assert!(request["params"].get("include_display_facts").is_none());
            }
            Ok(serde_json::to_vec(&json!({"result": self.body})).unwrap())
        })
    }
}

fn consumer(method: &'static str, body: Value) -> LlmRunnerConsumer {
    crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(Arc::new(
        Captured { method, body },
    ))
}

#[test]
fn host_parts_0846_published_bytes_and_assistant_facts() {
    let sums = include_str!("../../../../../test-vectors/llm-runner-host-parts-0846/SHA256SUMS");
    assert_eq!(sums.lines().count(), 2);
    for (name, bytes) in [
        ("display-host-codes.json", CODES),
        ("display-host-parts.json", PARTS),
    ] {
        assert!(sums
            .lines()
            .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))));
    }
    assert_eq!(
        case(4)["read"]["host_parts"][0]["host_code"],
        "server_fallback"
    );
    assert_eq!(
        case(4)["read"]["model_fallback"],
        case(4)["row"]["model_fallback"]
    );
    assert!(case(5)["read"].get("model_fallback").is_none());
    assert!(case(6)["read"].get("host_parts").is_none());
}

#[tokio::test]
async fn host_parts_0846_pass_session_read_quotes_hide_published_thinking_parts() {
    for index in [4, 5, 6] {
        let raw = page(index);
        let typed: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(typed.messages.len(), 1);
        let core = consumer(OP_SESSION_READ, raw.clone());
        let decoded = core
            .read_page(Path::new("/work/repo"), "sample", None, 10)
            .await
            .unwrap();
        assert_eq!(decoded, read_page_from_wire_value(raw).unwrap());
        let messages = core.read(Path::new("/work/repo"), "sample").await.unwrap();
        let text = quote(&messages);
        if index == 6 {
            assert_eq!(text, "A replacement reply.");
        } else {
            assert!(!text.contains(&marker(index)), "{text}");
            assert!(!text.contains('\u{2060}'));
            assert_eq!(text, if index == 4 { "The model's reply." } else { "" });
        }
        assert!(serde_json::to_value(&messages).unwrap()[0]
            .get("model_fallback")
            .is_none());
    }
}

#[tokio::test]
async fn host_parts_0846_pass_run_result_and_submit_are_independent_reply_channels() {
    use crate::structured_output::{ContractReply, RunReport};
    use cortexkit_role_llm_runner::structured_output::Mode;

    let sample = case(4);
    assert_eq!(quote(&snapshot(4).messages), "The model's reply.");
    // run.result has a final text value, not a ReadMessage. Its producer must
    // supply the clean quote; this reader does not re-project raw entries.
    let raw = json!({
        "run_id":"r1", "state":"completed",
        "final_message":{"ordinal":4,"mid":"fallback-reply","text":sample["row"]["text"]},
        "structured_output":{"enforcement":"enforced","validation":"passed","mode":"submit_tool","value":{"answer":"submitted answer"}}
    });
    let result = consumer(OP_RUN_RESULT, raw)
        .run_result(Path::new("/work/repo"), "sample", "r1")
        .await
        .unwrap();
    assert_eq!(result.final_message.unwrap().text, "The model's reply.");
    let report = RunReport::from_status_member(result.structured_output.as_ref()).unwrap();
    let ContractReply::Submitted(reply) =
        ContractReply::from_report(Some(&report), Mode::SubmitTool)
    else {
        panic!("validated submit value must be the reply");
    };
    assert_eq!(
        serde_json::from_str::<Value>(&reply).unwrap(),
        json!({"answer":"submitted answer"})
    );
    assert!(!reply.contains(&marker(4)));
}

#[tokio::test]
async fn host_parts_0846_pass_raw_history_preserves_attribution_without_quoting() {
    for form in ["raw", "display"] {
        let sample = case(4);
        let entry = if form == "raw" {
            sample["read"].clone()
        } else {
            json!({"ordinal":4,"mid":"fallback-reply","row":sample["row"]})
        };
        let raw = json!({"messages":[entry],"incarnation":"host-parts-0846","history_version":0});
        let value: Value = consumer("session.history", raw.clone())
            .call_typed(
                Path::new("/work/repo"),
                "sample",
                "session.history",
                json!({"form":form}),
            )
            .await
            .unwrap();
        assert_eq!(value, raw);
    }
}

#[tokio::test]
async fn host_parts_0846_pass_tool_diagnostics_never_quote_host_only_assistant_parts() {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};

    struct Port(Value);
    #[async_trait::async_trait]
    impl RunnerHeadPort for Port {
        async fn call(&self, method: &str, _: Value) -> Result<Value, subc_protocol::ErrorBody> {
            assert_eq!(method, "session.history");
            Ok(self.0.clone())
        }
    }
    let sample = case(4);
    let port = Port(
        json!({"messages":[{"ordinal":4,"mid":"fallback-reply","row":sample["row"]}],
        "incarnation":"host-parts-0846","history_version":0}),
    );
    let source = RunnerSource {
        session_id: "sample".into(),
        source_key: "runner:sample".into(),
        port: &port,
        max_bytes: 64 * 1024,
    };
    let scan = source.scan(json!({"next_ordinal":4}), 8).await.unwrap();
    assert!(scan.rows.is_empty());
    assert_eq!(scan.cursor["next_ordinal"], 5);
}

#[test]
fn host_parts_0846_display_row_decodes_host_marks_and_preserves_model_fallback_fact() {
    for index in [4, 5, 6] {
        let row: cortexkit_role_llm_runner::display::DisplayRow =
            serde_json::from_value(case(index)["row"].clone()).unwrap();
        let encoded = serde_json::to_value(row).unwrap();
        assert_eq!(encoded["parts"], case(index)["row"]["parts"]);
        assert_eq!(
            encoded["model_fallback"],
            case(index)["row"]["model_fallback"]
        );
    }
}

#[test]
fn host_parts_0846_pass_subscribe_display_units_hide_complete_host_marked_rows() {
    for index in [4, 5, 6] {
        let row = case(index)["row"].clone();
        for member in ["unit", "event"] {
            let mut frame = json!({"kind":"display"});
            frame[member] = row.clone();
            let typed: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
                serde_json::from_value(frame.clone()).unwrap();
            assert_eq!(serde_json::to_value(typed).unwrap(), frame);
            let parsed =
                parse_subscription_event("sample", &serde_json::to_vec(&frame).unwrap(), false)
                    .unwrap();
            assert!(parsed.display.is_none());
            assert!(parsed.events.is_empty());
            assert!(parsed.cursor.is_none());
        }
    }
}

#[test]
fn host_parts_0846_full_message_excludes_host_thinking_and_reasoning() {
    for index in [4, 5] {
        let raw = read_page_from_wire_value(page(index)).unwrap();
        let full = full_message::message_page(&raw.messages, index as u64).unwrap();
        let rendered = full.to_string();
        assert!(!rendered.contains(&marker(index)));
        assert!(!rendered.contains('\u{2060}'));
        let normalized = read_page_from_wire_value(reasoning_page(index)).unwrap();
        let full = full_message::message_page(&normalized.messages, index as u64).unwrap();
        assert_eq!(full["messages"][0]["role"], "assistant");
        let rendered = full.to_string();
        assert!(!rendered.contains(&marker(index)));
        assert!(!rendered.contains('\u{2060}'));
    }
}
