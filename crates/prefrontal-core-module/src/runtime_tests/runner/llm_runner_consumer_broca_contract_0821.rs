//! Real-serializer compatibility checks for Broca's llm-runner 0.8.21 writer.

use crate::llm_runner_consumer::{
    contract_read_page, contract_read_reply, decode_send_reply_envelope, mapped_module_error,
    mode3_capability_advertised, parse_cancel_reply, parse_envelope, parse_subscription_event,
    read_page_from_wire_value, read_params, read_snapshot_from_wire_value, send_delivery,
    subscribe_params, CancelReply, LlmRunnerConsumer, LlmRunnerConsumerError,
    LlmRunnerLineageRunState, LlmRunnerReadEnvelope, LlmRunnerReadHead, LlmRunnerReadPage,
    LlmRunnerReadPagePart, LlmRunnerRetractOutcome, LlmRunnerSendResponse, LlmRunnerSubscribeFrom,
    RawCallTransport, CORE_MODULE_ID, OP_RUN_CANCEL, OP_SESSION_READ, OP_SESSION_RETRACT,
    OP_SESSION_SEND,
};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

macro_rules! captures {
    ($($name:literal),+ $(,)?) => {
        const CAPTURES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!(
                "../../../../../test-vectors/broca-llm-runner-0821-writer-v1/", $name
            ))),
        )+];
    };
}

captures!(
    "README.md",
    "marks-conflict.after.json",
    "marks-conflict.json",
    "marks-default-read.after.json",
    "marks-default-read.json",
    "marks-history-display.after.json",
    "marks-history-display.json",
    "marks-history-raw.after.json",
    "marks-history-raw.json",
    "marks-notice-reuse.json",
    "marks-read.after.json",
    "marks-read.json",
    "marks-send.after.json",
    "marks-send.before.json",
    "marks-send.json",
    "marks-speaks-for-reuse.json",
    "notice-delivered.after.json",
    "notice-delivered.before.json",
    "notice-read.after.json",
    "notice-read.json",
    "notice-send.after.json",
    "notice-send.json",
    "owner-cancel-flow.after.json",
    "owner-cancel-flow.before.json",
    "owner-cancel-flow.old-message.json",
    "owner-cancel-run.after.json",
    "owner-cancel-run.old-message.json",
    "owner-head-flow.after.json",
    "owner-head-flow.before.json",
    "owner-head-flow.old-message.json",
    "owner-head-run.after.json",
    "owner-head-run.old-message.json",
    "owner-retract-flow.after.json",
    "owner-retract-flow.before.json",
    "owner-retract-flow.old-message.json",
    "owner-retract-run.after.json",
    "owner-retract-run.old-message.json",
    "owner-upload-flow.after.json",
    "owner-upload-flow.before.json",
    "owner-upload-flow.old-message.json",
    "owner-upload-run.after.json",
    "owner-upload-run.old-message.json",
    "photo-media-refs.after.json",
    "photo-media-refs.before.json",
    "role-describe.after.json",
    "role-describe.before.json",
    "role-describe.json",
    "role-describe.reader.recorded-golden.after.json",
    "role-describe.reader.recorded-golden.before.json",
    "role-describe.service-tier-writer.recorded-golden.after.json",
    "role-describe.service-tier-writer.recorded-golden.before.json",
    "role-describe.writer.recorded-golden.after.json",
    "role-describe.writer.recorded-golden.before.json",
    "runner-0821-photo-media-refs.jsonl",
    "runner-0821-tool-result-inline.jsonl",
    "runner-0821-tool-result-media-refs.jsonl",
    "tools.after.json",
    "tools.before.json",
    "tools.fetch-plan-message.before.json",
    "undeclared-keep.after.json",
    "undeclared-keep.before.json",
    "undeclared-plan.senders[0].yields.after.json",
    "undeclared-plan.senders[0].yields.before.json",
    "undeclared-tag.after.json",
    "undeclared-tag.before.json",
    "undeclared-yield.after.json",
    "undeclared-yield.before.json",
    "unmarked-send.json",
);

const WITHHELD_LOGS: &[&str] = &[
    "owner-after.log",
    "owner-green.log",
    "owner-red.log",
    "upload-red.log",
];

fn capture(path: &str) -> &'static [u8] {
    CAPTURES.iter().find(|(name, _)| *name == path).unwrap().1
}

fn raw(path: &str) -> Value {
    serde_json::from_slice(capture(path)).unwrap()
}

#[test]
fn broca_contract_0821_capture_integrity() {
    use sha2::{Digest, Sha256};
    let sums =
        include_str!("../../../../../test-vectors/broca-llm-runner-0821-writer-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "ef954898fca8a162fceaa2f447a8bbf5dd1bcefbd112057592a4ab040dbfd99a"
    );
    assert_eq!(CAPTURES.len() + WITHHELD_LOGS.len(), 72);
    assert_eq!(sums.lines().count(), CAPTURES.len() + WITHHELD_LOGS.len());
    for (path, bytes) in CAPTURES {
        let expected = format!("{:x}  {path}", Sha256::digest(bytes));
        assert_eq!(
            sums.lines().filter(|line| *line == expected).count(),
            1,
            "{path}"
        );
    }
    for path in WITHHELD_LOGS {
        assert_eq!(
            sums.lines()
                .filter_map(|line| line.split_once("  "))
                .filter(|(_, name)| name == path)
                .count(),
            1,
            "{path}"
        );
    }
}

#[test]
fn broca_contract_0821_private_logs_are_not_shipped() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-llm-runner-0821-writer-v1");
    for path in WITHHELD_LOGS {
        let entry = root.join(path);
        assert_eq!(
            entry.symlink_metadata().err().map(|err| err.kind()),
            Some(std::io::ErrorKind::NotFound),
            "{} must not be shipped",
            entry.display()
        );
    }
}

struct Captured {
    bytes: Vec<u8>,
    method: &'static str,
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
            if request["method"] == self.method {
                let body: Value = serde_json::from_slice(&self.bytes).unwrap();
                if body["code"].is_string() {
                    return Err(CallError::Module(serde_json::from_value(body).unwrap()));
                }
                if self.method == OP_SESSION_READ
                    && body["result"]["next_from_ordinal"]
                        .as_u64()
                        .is_some_and(|next| {
                            request["params"]["from_ordinal"]
                                .as_u64()
                                .is_some_and(|from| from >= next)
                        })
                {
                    // This captured session-read response is one page, not a
                    // complete transcript. Supply an empty terminal page to
                    // exercise core's paginator.
                    let mut terminal = body;
                    terminal["result"]["messages"] = json!([]);
                    terminal["result"]
                        .as_object_mut()
                        .unwrap()
                        .remove("next_from_ordinal");
                    return Ok(serde_json::to_vec(&terminal).unwrap());
                }
                return Ok(self.bytes.clone());
            }
            if request["method"] == "role.describe" {
                return Ok(capture("role-describe.after.json").to_vec());
            }
            if request["method"] == "session.baseline" {
                return Ok(crate::broca_session_change_fixtures::envelope(
                    crate::broca_session_change_fixtures::BASELINES[0].1,
                ));
            }
            panic!("unexpected request: {request}");
        })
    }
}

fn json_captures() -> impl Iterator<Item = (&'static str, &'static [u8])> {
    CAPTURES
        .iter()
        .copied()
        .filter(|(path, _)| path.ends_with(".json") || path.ends_with(".jsonl"))
}

#[tokio::test]
async fn broca_contract_0821_describe_capabilities_are_independent() {
    let mut count = 0;
    for (path, bytes) in json_captures().filter(|(path, _)| path.starts_with("role-describe")) {
        count += 1;
        let value = raw(path);
        let description = value.get("result").unwrap_or(&value).clone();
        // Recorded variants are descriptor bodies; only the transport harness
        // supplies their RPC envelope, without changing the recorded bytes.
        let envelope = serde_json::to_vec(&json!({"result":description})).unwrap();
        let core = consumer(&envelope, "role.describe");
        assert_eq!(
            core.read_role_description().await.unwrap(),
            description,
            "{path}"
        );
        let _: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_value(description.clone()).unwrap();
        cortexkit_role_llm_runner::describe::check_describe(&description).unwrap();
        crate::runner_head_runtime::check_runner_head_describe("broca", Ok(description.clone()))
            .unwrap();
        let after = !path.contains("before");
        for group in ["message_marks", "media_refs", "admission_reports"] {
            assert_eq!(
                mode3_capability_advertised(&description, group),
                after,
                "{path}: {group}"
            );
            assert_eq!(
                crate::runner_head::declares_group(&description, group),
                after
            );
        }
        assert_eq!(
            core.mode3_feature_advertised("admission_reports").await,
            after,
            "{path}"
        );
        let caps = crate::runner_head_runtime::runner_capabilities(&description);
        assert!(
            !caps.declares_call_yield && caps.declares_delivery_order,
            "{path}"
        );
        assert!(send_delivery::describe_advertises_delivery_order(
            &description
        ));
        assert_eq!(
            core.mode3_feature_advertised("cache_policy").await,
            description["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("cache_policy"))
        );
        let mut without_new = description.clone();
        without_new["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|group| {
                !["message_marks", "media_refs", "admission_reports"]
                    .iter()
                    .any(|name| group == name)
            });
        assert_eq!(
            crate::runner_head_runtime::runner_capabilities(&without_new),
            caps,
            "{path}"
        );
        for group in [
            "call_yield",
            "delivery_order",
            "cache_policy",
            "notice_keep",
            "notice_yield",
        ] {
            assert_eq!(
                mode3_capability_advertised(&description, group),
                mode3_capability_advertised(&without_new, group)
            );
        }
        let mut no_major = description.clone();
        no_major["majors"] = json!([]);
        assert!(
            !consumer(
                &serde_json::to_vec(&json!({"result":no_major})).unwrap(),
                "role.describe"
            )
            .mode3_feature_advertised("admission_reports")
            .await
        );
        assert!(!bytes.is_empty());
    }
    assert_eq!(count, 9);
}

fn assert_read(page: &LlmRunnerReadPage, source: &Value, path: &str) {
    let rows = source["messages"].as_array().unwrap();
    assert_eq!(page.messages.len(), rows.len(), "{path}");
    assert_eq!(page.history_version, source["history_version"].as_u64());
    assert_eq!(page.incarnation.as_deref(), source["incarnation"].as_str());
    assert_eq!(page.next_from_ordinal, source["next_from_ordinal"].as_u64());
    assert_eq!(
        serde_json::to_value(page.head.clone().unwrap().into_stream_cursor().unwrap()).unwrap(),
        source["head"]
    );
    for (message, row) in page.messages.iter().zip(rows) {
        assert_eq!(message.ordinal, row["ordinal"].as_u64().unwrap());
        assert_eq!(message.mid.as_deref(), row["mid"].as_str());
        assert_eq!(message.role, row["message"]["role"].as_str().unwrap());
        let parts = row["message"]["content"].as_array().unwrap();
        assert_eq!(message.parts.len(), parts.len(), "{path}");
        for (part, expected) in message.parts.iter().zip(parts) {
            match expected["type"].as_str().unwrap() {
                "text" => assert_eq!(
                    part,
                    &LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                        text: expected["text"].as_str().unwrap().into()
                    })
                ),
                "tool_result" => assert!(
                    matches!(part, LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {content, call_id, is_error:false})
                    if content == &expected["output"] && call_id.as_deref() == expected["tool_call_id"].as_str()),
                    "{path}: {part:?}"
                ),
                "tool_call" => assert!(
                    matches!(part, LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {name, input, call_id, ..})
                    if name == expected["tool_name"].as_str().unwrap() && input == &expected["input"] && call_id.as_deref() == expected["tool_call_id"].as_str())
                ),
                "media_ref" => assert!(
                    matches!(part, LlmRunnerReadPagePart::Unknown {raw_kind, raw} if raw_kind == "media_ref" && raw == expected),
                    "{path}: {part:?}"
                ),
                kind => panic!("uncovered content {kind}: {path}"),
            }
        }
    }
}

#[tokio::test]
async fn broca_contract_0821_all_read_and_history_decoders() {
    let root = Path::new("/work/repo");
    let mut reads = 0;
    let mut histories = 0;
    for (path, bytes) in json_captures() {
        let value = raw(path);
        let Some(result) = value.get("result") else {
            continue;
        };
        if !result["messages"].is_array() {
            continue;
        }
        if path.contains("history") {
            histories += 1;
            let history: Value = consumer(bytes, "session.history")
                .call_typed(
                    root,
                    "sample",
                    "session.history",
                    json!({"form": if path.contains("display") {"display"} else {"raw"}}),
                )
                .await
                .unwrap();
            assert_eq!(&history, result);
            let fact = if path.contains("display") {
                &history["messages"][1]["row"]
            } else {
                &history["messages"][1]
            };
            assert_eq!(fact["speaks_for"], json!({"agent_id":"Ada"}));
            continue;
        }
        reads += 1;
        let wire: Value = parse_envelope(OP_SESSION_READ, bytes).unwrap();
        let _: LlmRunnerReadEnvelope = serde_json::from_value(wire.clone()).unwrap();
        let core = consumer(bytes, OP_SESSION_READ);
        for page in [
            contract_read_page(serde_json::from_value(wire.clone()).unwrap()),
            contract_read_reply(wire.clone()).unwrap(),
            read_page_from_wire_value(wire.clone()).unwrap(),
            core.read_page(root, "sample", None, 100).await.unwrap(),
        ] {
            assert_read(&page, result, path);
        }
        let snapshot = read_snapshot_from_wire_value(wire).unwrap();
        assert_eq!(
            snapshot.lineage_state.state,
            Some(LlmRunnerLineageRunState::Completed)
        );
        assert_eq!(
            snapshot.messages,
            core.read_snapshot(root, "sample").await.unwrap().messages,
            "{path}"
        );
        assert_eq!(
            snapshot.messages,
            core.read(root, "sample").await.unwrap(),
            "{path}"
        );
        assert_eq!(
            snapshot.messages.len(),
            result["messages"].as_array().unwrap().len()
        );
        if path.starts_with("marks-default") {
            assert!(result["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|row| row.get("speaks_for").is_none() && row.get("notice").is_none()));
        } else if path.starts_with("marks-read") {
            assert_eq!(
                result["messages"][1]["speaks_for"],
                json!({"agent_id":"Ada"})
            );
        } else if path.starts_with("notice-read") {
            assert_eq!(result["messages"][3]["notice"], true);
        }
    }
    assert_eq!((reads, histories), (11, 4));
    assert_eq!(
        capture("runner-0821-tool-result-inline.jsonl"),
        capture("runner-0821-tool-result-media-refs.jsonl")
    );
    let request = read_params(None, 100, false);
    assert!(
        request.get("input").is_none(),
        "default read must not opt into media: {request}"
    );
    assert!(request.get("include_message_marks").is_none());
    assert!(request.get("include_display_facts").is_none());
}

fn consumer(bytes: &[u8], method: &'static str) -> LlmRunnerConsumer {
    crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(Arc::new(
        Captured {
            bytes: bytes.to_vec(),
            method,
        },
    ))
}

#[tokio::test]
async fn broca_contract_0821_heads_send_replies_and_refusals() {
    let root = Path::new("/work/repo");
    let mut covered = 0;
    let request = serde_json::to_string(&json!({"send_id":"captured", "prompt":"Sample captured send", (crate::message_marks::USER_TURN):true})).unwrap();
    for (path, bytes) in json_captures() {
        let value = raw(path);
        if path.starts_with("role-describe") || path.starts_with("notice-delivered") {
            continue;
        }
        let result = value.get("result");
        if result.is_some_and(|v| v["messages"].is_array()) {
            continue;
        }
        covered += 1;
        let method = if path.starts_with("owner-cancel") {
            OP_RUN_CANCEL
        } else if path.starts_with("owner-retract") {
            OP_SESSION_RETRACT
        } else if path.starts_with("owner-upload") {
            cortexkit_role_llm_runner::ops::SESSION_UPLOAD_BEGIN
        } else if path.starts_with("owner-head") {
            "session.head"
        } else {
            OP_SESSION_SEND
        };
        if value["code"].is_string() {
            let body: subc_protocol::ErrorBody = serde_json::from_slice(bytes).unwrap();
            let mapped = mapped_module_error(method, body.clone());
            assert!(
                matches!(&mapped, LlmRunnerConsumerError::Module {code,message,detail,..}
                if code == value["code"].as_str().unwrap() && message == value["message"].as_str().unwrap() && detail.as_ref() == value.get("detail")),
                "{path}: {mapped:?}"
            );
            let error = if method == OP_SESSION_SEND {
                consumer(bytes, method)
                    .send_frozen(root, "sample", &request)
                    .await
                    .unwrap_err()
            } else {
                consumer(bytes, method)
                    .call_typed::<Value>(root, "sample", method, json!({}))
                    .await
                    .unwrap_err()
            };
            assert!(
                matches!(&error, LlmRunnerConsumerError::Module {code,detail,..}
                if code == &body.code && detail == &body.detail),
                "{path}: {error:?}"
            );
            assert!(
                matches!(
                    crate::inbox::runner_head::verdict(&Err(body)),
                    crate::inbox::runner_head::Verdict::Refused(_)
                ),
                "{path}"
            );
            continue;
        }
        let result = result.unwrap();
        assert_eq!(&parse_envelope::<Value>(method, bytes).unwrap(), result);
        match method {
            "session.head" => {
                let head = consumer(bytes, method)
                    .session_head(root, "sample")
                    .await
                    .unwrap();
                assert_eq!(&head, result);
                let _: cortexkit_role_llm_runner::read::HeadMeta =
                    serde_json::from_value(head.clone()).unwrap();
                let cursor: LlmRunnerReadHead =
                    serde_json::from_value(head["head"].clone()).unwrap();
                assert_eq!(
                    subscribe_params(LlmRunnerSubscribeFrom::After(
                        cursor.into_stream_cursor().unwrap()
                    ))["from"],
                    head["head"]
                );
                assert_eq!(head.get("sender").is_some(), path.contains("before"));
            }
            OP_SESSION_SEND => {
                let response = decode_send_reply_envelope(method, bytes).unwrap();
                let expected = if result["state"] == "pending" {
                    LlmRunnerSendResponse::Pending {
                        submission_id: Some(result["submission_id"].as_str().unwrap().into()),
                        send_awaits: None,
                    }
                } else {
                    LlmRunnerSendResponse::Active {
                        run_id: result["run_id"].as_str().unwrap().into(),
                    }
                };
                assert_eq!(response.response, expected);
                assert!(response.delivered.is_none());
                assert_eq!(
                    consumer(bytes, method)
                        .send_frozen(root, "sample", &request)
                        .await
                        .unwrap(),
                    expected
                );
                assert_eq!(
                    crate::fetch_plan::admission::baseline_from_send_reply(result).is_some(),
                    result.get("baseline").is_some()
                );
                assert_eq!(
                    crate::inbox::broca::reply_verdict(&response),
                    crate::inbox::broca::BrocaVerdict::InCustody
                );
            }
            OP_RUN_CANCEL => {
                assert!(matches!(
                    parse_cancel_reply(result).unwrap(),
                    CancelReply::Ack
                ));
            }
            OP_SESSION_RETRACT => {
                assert_eq!(
                    consumer(bytes, method)
                        .retract(root, "sample", "submission", Some("captured"))
                        .await
                        .unwrap(),
                    LlmRunnerRetractOutcome::NotPending
                );
            }
            _ => {
                let upload: cortexkit_role_llm_runner::attachments::UploadBeginReply =
                    consumer(bytes, method)
                        .call_typed(root, "sample", method, json!({}))
                        .await
                        .unwrap();
                assert_eq!(upload.upload_id, result["upload_id"].as_str().unwrap());
            }
        }
    }
    assert_eq!(covered, 41);
    assert_eq!(json_captures().count(), 67);
}

pub(crate) fn notice_frames() -> Vec<Value> {
    [
        "notice-delivered.before.json",
        "notice-delivered.after.json",
    ]
    .into_iter()
    .map(|path| {
        // These captures are projected event payloads, not live frames. Reuse a
        // recorded control frame solely for its framing and bound cursor.
        let mut frame: Value = serde_json::from_slice(include_bytes!(
            "../../../../../test-vectors/broca-llm-runner-0811-v1/after/subscribe.11.json"
        ))
        .unwrap();
        let mut event = raw(path);
        event["type"] = json!("notice_delivered");
        frame["event"] = event;
        frame
    })
    .collect()
}

#[test]
fn broca_contract_0821_notice_delivered_subscribe_decoder() {
    for (index, frame) in notice_frames().into_iter().enumerate() {
        let decoded =
            parse_subscription_event("sample", &serde_json::to_vec(&frame).unwrap(), false)
                .unwrap();
        assert_eq!(
            serde_json::to_value(decoded.cursor.unwrap()).unwrap(),
            frame["cursor"]
        );
        assert!(decoded.events.is_empty());
        assert!(decoded.display.is_none());
        assert!(!decoded.status_changed && !decoded.display_flush);
        assert_eq!(frame["event"]["speaks_for"], json!({"agent_id":"Ada"}));
        assert_eq!(
            frame["event"].get("delivered_as"),
            (index == 1).then_some(&json!("tool_result"))
        );
    }
}

struct DeclarationTransition {
    declared: std::sync::atomic::AtomicBool,
    unknown_first: bool,
    admitted: std::sync::Mutex<Option<Value>>,
    sends: std::sync::Mutex<Vec<Vec<u8>>>,
    refusals: std::sync::Mutex<Vec<Value>>,
}

fn mark_bytes(request: &Value) -> Vec<u8> {
    let mut marks = json!({});
    for field in ["notice", "speaks_for"] {
        if let Some(value) = request.get(field) {
            marks[field] = value.clone()
        }
    }
    serde_json::to_vec(&marks).unwrap()
}

impl RawCallTransport for DeclarationTransition {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        bytes: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            match body["method"].as_str().unwrap() {
                "role.describe" => Ok(capture(if self.declared.load(Ordering::SeqCst) {
                    "role-describe.after.json"
                } else {
                    "role-describe.before.json"
                })
                .to_vec()),
                "session.baseline" => Ok(serde_json::to_vec(
                    &json!({"result":{"state":"ready","baseline":{}}}),
                )
                .unwrap()),
                OP_SESSION_SEND => {
                    self.sends.lock().unwrap().push(bytes);
                    let request = &body["params"];
                    assert!(request.get(crate::message_marks::ALTERNATE).is_none());
                    assert!(
                        !(request.get("notice").is_some() && request.get("speaks_for").is_some())
                    );
                    let mut admitted = self.admitted.lock().unwrap();
                    if let Some(first) = admitted.as_ref() {
                        if mark_bytes(first) != mark_bytes(request) {
                            let path = if first.get("speaks_for").is_some()
                                || request.get("speaks_for").is_some()
                            {
                                "marks-speaks-for-reuse.json"
                            } else {
                                "marks-notice-reuse.json"
                            };
                            self.refusals.lock().unwrap().push(raw(path));
                            return Err(CallError::Module(
                                serde_json::from_slice(capture(path)).unwrap(),
                            ));
                        }
                    } else {
                        *admitted = Some(request.clone());
                        if self.unknown_first {
                            return Err(CallError::OutcomeUnknown(
                                "Sample lost send receipt".into(),
                            ));
                        }
                    }
                    Ok(capture("unmarked-send.json").to_vec())
                }
                method => panic!("unexpected transition request: {method}"),
            }
        })
    }
}

#[tokio::test]
async fn broca_contract_0821_retry_marks_follow_admitted_bytes_across_declaration_changes() {
    for initially_declared in [false, true] {
        for author in [None, Some("Ada")] {
            for scoped in [false, true] {
                for unknown_first in [false, true] {
                    let wire = Arc::new(DeclarationTransition {
                        declared: std::sync::atomic::AtomicBool::new(initially_declared),
                        unknown_first,
                        admitted: Default::default(),
                        sends: Default::default(),
                        refusals: Default::default(),
                    });
                    let make_consumer = || {
                        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(wire.clone())
                    };
                    let scope = subc_client_rs::ScopeSelector::new(
                        subc_protocol::Principal::Reserved {
                            module_id: CORE_MODULE_ID.into(),
                        },
                        "transition",
                        Some(1),
                    );
                    let mut request =
                        json!({"send_id":"transition", "prompt":"Sample unchanged words"});
                    if let Some(author) = author {
                        crate::message_marks::agent_words(&mut request, author)
                    }
                    let first_consumer = make_consumer();
                    let first = if scoped {
                        first_consumer
                            .scoped_raw_call(
                                Path::new("/work/repo"),
                                "transition",
                                &scope,
                                OP_SESSION_SEND,
                                request.clone(),
                            )
                            .await
                    } else {
                        first_consumer
                            .prepared_raw_call(
                                Path::new("/work/repo"),
                                "transition",
                                OP_SESSION_SEND,
                                request.clone(),
                            )
                            .await
                    };
                    assert_eq!(first.is_err(), unknown_first);
                    wire.declared.store(!initially_declared, Ordering::SeqCst);
                    // A new consumer also loses the old description cache, as after
                    // recovery. The send id and its content remain unchanged.
                    make_consumer()
                        .send_call(
                            Path::new("/work/repo"),
                            "transition",
                            scoped.then_some(&scope),
                            OP_SESSION_SEND,
                            request,
                        )
                        .await
                        .unwrap();
                    let sends = wire.sends.lock().unwrap();
                    assert_eq!(sends.len(), 3);
                    let first: Value = serde_json::from_slice(&sends[0]).unwrap();
                    let mismatch: Value = serde_json::from_slice(&sends[1]).unwrap();
                    let final_send: Value = serde_json::from_slice(&sends[2]).unwrap();
                    assert_ne!(
                        mark_bytes(&first["params"]),
                        mark_bytes(&mismatch["params"])
                    );
                    assert_eq!(
                        mark_bytes(&first["params"]),
                        mark_bytes(&final_send["params"])
                    );
                    assert_eq!(
                        sends[0], sends[2],
                        "the final retry must be byte-identical to the admitted send"
                    );
                    let refusals = wire.refusals.lock().unwrap();
                    assert_eq!(refusals.len(), 1);
                    assert_eq!(refusals[0]["code"], "send_id_reuse");
                }
            }
        }
    }
}

#[tokio::test]
async fn broca_contract_0821_double_mark_refusal_stops_after_two_sends() {
    let first: subc_protocol::ErrorBody =
        serde_json::from_slice(capture("marks-notice-reuse.json")).unwrap();
    for path in ["marks-send.before.json", "undeclared-keep.after.json"] {
        let retry: subc_protocol::ErrorBody = serde_json::from_slice(capture(path)).unwrap();
        let mut sends = Vec::new();
        let error = crate::message_marks::send_with_fallback(
            "double-refusal",
            json!({"send_id":"same", "prompt":"Sample unchanged words", "notice":true}),
            crate::message_marks::refused_field,
            crate::message_marks::both_refused,
            |request| {
                sends.push(request);
                std::future::ready(Err::<(), _>(if sends.len() == 1 {
                    first.clone()
                } else {
                    retry.clone()
                }))
            },
        )
        .await
        .unwrap_err();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0]["notice"], true);
        assert!(sends[1].get("notice").is_none());
        assert_eq!(sends[0]["send_id"], sends[1]["send_id"]);
        assert_eq!(
            error.detail.unwrap(),
            json!({"first_refusal":first, "retry_refusal":retry})
        );
    }
    let prompt_reuse: subc_protocol::ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/core-after/session.send.refused.json"
    ))
    .unwrap();
    assert!(crate::message_marks::refused_field(&prompt_reuse).is_none());
}

#[tokio::test]
async fn broca_contract_0821_false_extensions_are_omitted_before_real_refusal_checks() {
    let sender: cortexkit_role_llm_runner::delivery_order::PlanSender =
        serde_json::from_value(json!({"module":CORE_MODULE_ID,"yields":false})).unwrap();
    assert!(serde_json::to_value(sender)
        .unwrap()
        .get("yields")
        .is_none());
    let mut emitted = Vec::new();
    crate::message_marks::send_with_fallback("undeclared", json!({"send_id":"false-fields", "prompt":"Sample plain send", "keep":false, "yield":false, "plan":{"senders":[{"module":CORE_MODULE_ID, "yields":false}]}}),
        crate::message_marks::refused_field, crate::message_marks::both_refused, |request| {
            emitted.push(request.clone());
            let refused = [
                (request.get("keep").is_some(), "undeclared-keep.after.json"),
                (request.get("yield").is_some(), "undeclared-yield.after.json"),
                (request["plan"]["senders"][0].get("yields").is_some(), "undeclared-plan.senders[0].yields.after.json"),
            ].into_iter().find(|(present, _)| *present);
            std::future::ready(match refused {
                Some((_, path)) => Err(serde_json::from_slice::<subc_protocol::ErrorBody>(capture(path)).unwrap()),
                None => Ok(()),
            })
        }).await.unwrap();
    assert_eq!(
        emitted,
        [
            json!({"send_id":"false-fields", "prompt":"Sample plain send", "plan":{"senders":[{"module":CORE_MODULE_ID}]}})
        ]
    );
}
