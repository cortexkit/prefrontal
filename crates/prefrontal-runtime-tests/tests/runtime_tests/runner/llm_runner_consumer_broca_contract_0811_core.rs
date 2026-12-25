use crate::llm_runner_consumer::broca_contract_0811_tests::{
    assert_read_fields, capture, consumer, reply, CAPTURES,
};
use crate::llm_runner_consumer::{
    contract_read_reply, decode_send_reply_envelope, full_message, map_status_snapshot,
    mapped_module_error, LlmRunnerConsumerError, LlmRunnerLineageRunState, LlmRunnerReadPagePart,
    LlmRunnerSendResponse, RawCallTransport, OP_RUN_RESULT, OP_RUN_STATUS, OP_SESSION_READ,
    OP_SESSION_SEND, OP_SESSION_SUBSCRIBE,
};
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::session_status::CanonicalStatus;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

#[tokio::test]
async fn broca_contract_0811_run_status_and_result_decoders() {
    let root = Path::new("/work/repo");
    for directory in ["core-before", "core-after"] {
        let status_path = format!("{directory}/run.status.json");
        let result_path = format!("{directory}/run.result.json");
        let raw = reply(&result_path);
        let run = raw["run_id"].as_str().unwrap();
        let status = consumer(capture(&status_path), OP_RUN_STATUS)
            .status_snapshot(root, "sample", Some(run))
            .await
            .unwrap();
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Completed));
        assert_eq!(status.run_id.as_deref(), Some(run));
        assert_eq!(status.final_step_finish_reason.as_deref(), Some("stop"));
        assert_eq!(status.undelivered_steers, Some(vec![]));
        assert_eq!(status.usage.as_ref(), Some(&reply(&status_path)["usage"]));
        assert_eq!(map_status_snapshot(&status, false), CanonicalStatus::Idle);

        let result = consumer(capture(&result_path), OP_RUN_RESULT)
            .run_result(root, "sample", run)
            .await
            .unwrap();
        assert_eq!(result.run_id, run);
        assert_eq!(result.state, LlmRunnerLineageRunState::Completed);
        assert_eq!(result.usage.as_ref(), Some(&raw["usage"]));
        assert_eq!(
            serde_json::to_value(&result.final_message).unwrap(),
            raw["final_message"]
        );
        assert_eq!(result.final_message.unwrap().text, "first answer");
        let head: cortexkit_role_llm_runner::run::RunResult =
            serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(head.run_id, run);
        assert_eq!(
            serde_json::to_value(&head.final_message).unwrap(),
            raw["final_message"]
        );
    }
}

#[tokio::test]
async fn broca_contract_0811_send_decoders() {
    let root = Path::new("/work/repo");
    for directory in ["core-before", "core-after"] {
        for state in ["accepted", "pending"] {
            let path = format!("{directory}/session.send.{state}.json");
            let raw = reply(&path);
            if state == "accepted" {
                let baseline =
                    crate::fetch_plan::admission::baseline_from_send_reply(&raw).unwrap();
                assert_eq!(
                    baseline,
                    json!({
                        "items": [], "tool_names": ["work"], "accepted_generation": 0,
                        "applied_generation": 0,
                        "rungs": {"tools": ["on_prefix_rebuild", "immediately"],
                                  "system_text": ["on_prefix_rebuild", "immediately"]}
                    })
                );
            } else {
                assert!(crate::fetch_plan::admission::baseline_from_send_reply(&raw).is_none());
            }
            let expected = if state == "accepted" {
                LlmRunnerSendResponse::Active {
                    run_id: raw["run_id"].as_str().unwrap().into(),
                }
            } else {
                LlmRunnerSendResponse::Pending {
                    submission_id: Some(raw["submission_id"].as_str().unwrap().into()),
                    send_awaits: None,
                }
            };
            let receipt = decode_send_reply_envelope(OP_SESSION_SEND, capture(&path)).unwrap();
            assert_eq!(receipt.response, expected, "{path}");
            assert!(
                receipt.delivered.is_none(),
                "admission does not claim delivery: {path}"
            );
            let response = consumer(capture(&path), OP_SESSION_SEND)
                .send_frozen(
                    root,
                    "sample",
                    r#"{"send_id":"captured-send","prompt":"first prompt"}"#,
                )
                .await
                .unwrap();
            assert_eq!(response, expected, "{path}");
            assert_eq!(
                crate::inbox::broca::reply_verdict(&receipt),
                crate::inbox::broca::BrocaVerdict::InCustody
            );
            assert_eq!(
                crate::inbox::runner_head::verdict(&Ok(raw)),
                crate::inbox::runner_head::Verdict::Landed
            );
        }
        let path = format!("{directory}/session.send.refused.json");
        let raw: Value = serde_json::from_slice(capture(&path)).unwrap();
        let error = consumer(capture(&path), OP_SESSION_SEND)
            .send_frozen(
                root,
                "sample",
                r#"{"send_id":"captured-send","prompt":"different prompt"}"#,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&error, LlmRunnerConsumerError::Module { method, code, message, detail }
            if method == OP_SESSION_SEND && code == "send_id_reuse"
            && message == raw["message"].as_str().unwrap()
            && detail.as_ref() == Some(&json!({"field":"prompt"})))
        );
        let body: subc_protocol::ErrorBody = serde_json::from_value(raw).unwrap();
        assert!(matches!(
            crate::inbox::runner_head::verdict(&Err(body)),
            crate::inbox::runner_head::Verdict::Refused(_)
        ));
    }
}

struct PagedCaptures {
    directory: &'static str,
    requested: std::sync::Mutex<Vec<u64>>,
}

impl RawCallTransport for PagedCaptures {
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
            assert_eq!(request["method"], OP_SESSION_READ);
            let from = request["params"]["from_ordinal"].as_u64().unwrap();
            self.requested.lock().unwrap().push(from);
            let page = match from {
                0 => 0,
                3 => 1,
                _ => panic!("unexpected continuation: {request}"),
            };
            Ok(capture(&format!("{}/session.read.page.{page}.json", self.directory)).to_vec())
        })
    }
}

#[tokio::test]
async fn broca_contract_0811_real_read_pages_and_full_transcript() {
    let root = Path::new("/work/repo");
    for directory in ["core-before", "core-after"] {
        for index in 0..2 {
            let path = format!("{directory}/session.read.page.{index}.json");
            let raw = reply(&path);
            let page = crate::runtime_tests::runner::llm_runner_consumer_broca_contract_0085::read(
                capture(&path),
            )
            .await;
            assert_read_fields(&page, &raw, &path);
            assert_eq!(page.next_from_ordinal, (index == 0).then_some(3));
            assert_eq!(
                page.messages.iter().map(|m| m.ordinal).collect::<Vec<_>>(),
                if index == 0 { vec![1, 2] } else { vec![3, 4] }
            );
        }
        let transport = Arc::new(PagedCaptures {
            directory,
            requested: Default::default(),
        });
        let core =
            crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
                transport.clone(),
            );
        let full = core.read(root, "sample").await.unwrap();
        assert_eq!(*transport.requested.lock().unwrap(), [0, 3]);
        assert_eq!(
            full.iter()
                .map(|m| m.message_id.as_deref().unwrap())
                .collect::<Vec<_>>(),
            ["m0", "m1", "m2", "m3"]
        );
        for (message, expected) in full.iter().zip([
            "first prompt",
            "first answer",
            "queued prompt",
            "second answer",
        ]) {
            assert_eq!(
                message
                    .parts
                    .iter()
                    .filter_map(|part| match part {
                        CanonicalPart::Text { text } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
                [expected]
            );
        }
    }
}

#[test]
fn broca_contract_0811_captured_subscribe_refusals() {
    for (path, bytes) in CAPTURES
        .iter()
        .filter(|(path, _)| path.contains("/session.subscribe."))
    {
        let raw: Value = serde_json::from_slice(bytes).unwrap();
        let body: subc_protocol::ErrorBody = serde_json::from_slice(bytes).unwrap();
        assert!(
            crate::subscription_hub::refuses_attach_point(&body),
            "{path}"
        );
        if path.contains("invalid_params") {
            assert_eq!(body.code, "invalid_params");
            assert_eq!(body.detail.as_ref(), Some(&json!({"field":"from"})));
        } else {
            assert_eq!(body.code, "cursor_expired");
        }
        assert_eq!(body.message, raw["message"].as_str().unwrap());
        let mapped = mapped_module_error(OP_SESSION_SUBSCRIBE, body);
        assert!(
            matches!(mapped, LlmRunnerConsumerError::Module { code, message, detail, .. }
            if code == raw["code"].as_str().unwrap() && message == raw["message"].as_str().unwrap()
            && detail.as_ref() == raw.get("detail"))
        );
    }
}

#[tokio::test]
async fn broca_contract_0811_full_content_and_summary_keep_tool_output_distinct_from_notices() {
    let root = Path::new("/work/repo");
    for (path, bytes) in CAPTURES
        .iter()
        .filter(|(path, _)| path.contains("/session.read.") && !path.starts_with("core-"))
    {
        let raw = reply(path);
        let page = contract_read_reply(raw.clone()).unwrap();
        let call = page
            .messages
            .iter()
            .find(|message| {
                message.parts.iter().any(|part| {
                    matches!(
                        part,
                        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { .. })
                    )
                })
            })
            .unwrap();
        let output = raw["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|entry| entry["message"]["content"].as_array().unwrap())
            .find(|part| part["type"] == "tool_result")
            .unwrap()["output"]
            .clone();
        let denied = path.contains("denied");
        let expected = if denied {
            assert_eq!(output, json!({"kind":"denied", "reason":"input denied"}));
            r#"{"kind":"denied","reason":"input denied"}"#
        } else {
            let expected = output["text"].as_str().unwrap();
            assert_eq!(
                expected,
                if path.starts_with("after/") {
                    "worked"
                } else {
                    "worked\n\nsynthetic notice ☃"
                }
            );
            expected
        };
        let full = full_message::broca_message(
            &consumer(bytes, OP_SESSION_READ),
            root,
            "sample",
            call.ordinal,
        )
        .await
        .unwrap();
        assert!(full.get("fullContentUnavailable").is_none(), "{path}");
        let parts = full["messages"][0]["parts"].as_array().unwrap();
        let expected_calls = if denied { 2 } else { 1 };
        assert_eq!(
            parts.len(),
            expected_calls,
            "a notice must not become another tool result: {path}"
        );
        for part in parts {
            assert_eq!(part["tool"], "work");
            assert_eq!(part["content"], expected, "{path}");
            assert_eq!(part["isError"], denied, "{path}");
        }
        let summary = crate::manager_runtime::runner_transcript_page(page);
        let calls: Vec<_> = summary["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|message| message["toolCalls"].as_array().into_iter().flatten())
            .collect();
        assert_eq!(calls.len(), expected_calls, "{path}");
        for call in calls {
            assert_eq!(call["outputBytes"], expected.len(), "{path}");
        }
        let serialized = serde_json::to_string(&summary).unwrap();
        assert!(
            !serialized.contains("\"content\""),
            "result bodies stay off summary pages: {path}"
        );
        assert!(!serialized.contains("synthetic notice"), "{path}");
    }
}
