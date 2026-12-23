//! Serve-path compatibility checks for Broca's llm-runner 0.8.11 rollout.

use super::*;
use serde_json::{json, Value};

macro_rules! captures {
    ($($directory:literal => [$($name:literal),+ $(,)?]),+ $(,)?) => {
        pub const CAPTURES: &[(&str, &[u8])] = &[$($(
            (concat!($directory, "/", $name), include_bytes!(concat!(
                "../../../../test-vectors/broca-llm-runner-0811-v1/", $directory, "/", $name
            ))),
        )+)+];
    };
}

captures!(
    "before" => [
        "role.describe.json", "session.head.json", "session.history.display.json",
        "session.history.raw.json", "session.read.default.json", "session.read.facts.json",
        "subscribe.0.json", "subscribe.1.json", "subscribe.2.json", "subscribe.3.json",
        "subscribe.4.json", "subscribe.5.json", "subscribe.6.json", "subscribe.7.json",
        "subscribe.8.json", "subscribe.9.json", "subscribe.10.json", "subscribe.11.json",
        "subscribe.12.json", "subscribe.13.json", "subscribe.14.json", "subscribe.15.json",
    ],
    "after" => [
        "role.describe.json", "session.head.json", "session.history.display.json",
        "session.history.raw.json", "session.read.default.json", "session.read.facts.json",
        "subscribe.0.json", "subscribe.1.json", "subscribe.2.json", "subscribe.3.json",
        "subscribe.4.json", "subscribe.5.json", "subscribe.6.json", "subscribe.7.json",
        "subscribe.8.json", "subscribe.9.json", "subscribe.10.json", "subscribe.11.json",
        "subscribe.12.json", "subscribe.13.json", "subscribe.14.json", "subscribe.15.json",
        "subscribe.16.json",
    ],
    "before-denied" => [
        "session.read.default.json", "session.read.facts.json",
        "live.0.json", "live.1.json", "live.2.json", "live.3.json",
    ],
    "after-denied" => [
        "session.read.default.json", "session.read.facts.json",
        "live.0.json", "live.1.json", "live.2.json", "live.3.json",
    ],
    "core-before" => [
        "run.result.json", "run.status.json", "session.read.page.0.json",
        "session.read.page.1.json", "session.send.accepted.json", "session.send.pending.json",
        "session.send.refused.json", "session.subscribe.cursor_expired.error.json",
        "session.subscribe.invalid_params.error.json",
    ],
    "core-after" => [
        "run.result.json", "run.status.json", "session.read.page.0.json",
        "session.read.page.1.json", "session.send.accepted.json", "session.send.pending.json",
        "session.send.refused.json", "session.subscribe.cursor_expired.error.json",
        "session.subscribe.invalid_params.error.json",
    ],
    "model" => ["frozen-ride-request.json", "physical-append-request.json"],
);

pub fn capture(path: &str) -> &'static [u8] {
    CAPTURES.iter().find(|(name, _)| *name == path).unwrap().1
}

pub fn reply(path: &str) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(capture(path)).unwrap()
}

#[cfg(test)]
#[test]
fn broca_contract_0811_capture_integrity() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../../test-vectors/broca-llm-runner-0811-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "bf99b83a63c0de0eb66773dc4a89b6d5cbdade4399bebe55a9c2a60b6567c5d9"
    );
    assert_eq!(CAPTURES.len(), 77);
    assert_eq!(sums.lines().count(), CAPTURES.len());
    for (path, bytes) in CAPTURES {
        let expected = format!("{:x}  {path}", Sha256::digest(bytes));
        assert_eq!(
            sums.lines().filter(|line| *line == expected).count(),
            1,
            "{path}"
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
            let bytes = if request["method"] == self.method {
                if serde_json::from_slice::<Value>(&self.bytes).unwrap()["code"].is_string() {
                    return Err(CallError::Module(
                        serde_json::from_slice(&self.bytes).unwrap(),
                    ));
                }
                self.bytes.as_slice()
            } else if request["method"] == "role.describe" {
                capture("after/role.describe.json")
            } else if request["method"] == "session.baseline" {
                return Ok(crate::broca_session_change_fixtures::envelope(
                    crate::broca_session_change_fixtures::BASELINES[0].1,
                ));
            } else {
                panic!("unexpected request: {request}");
            };
            Ok(bytes.to_vec())
        })
    }
}

pub fn consumer(bytes: &[u8], method: &'static str) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(Captured {
        bytes: bytes.to_vec(),
        method,
    }))
}

#[cfg(test)]
#[test]
fn broca_contract_0811_bound_cursor_roundtrip() {
    for directory in ["before", "after"] {
        let path = format!("{directory}/subscribe.0.json");
        let raw: Value = serde_json::from_slice(capture(&path)).unwrap();
        let decoded = parse_subscription_event("sample", capture(&path), false).unwrap();
        let cursor = decoded.cursor.unwrap();
        let stored = serde_json::to_string(&cursor).unwrap();
        let reloaded: LlmRunnerStreamCursor = serde_json::from_str(&stored).unwrap();
        assert_eq!(
            subscribe_params(LlmRunnerSubscribeFrom::After(reloaded))["from"],
            raw["cursor"]
        );

        let page =
            contract_read_reply(reply(&format!("{directory}/session.read.default.json"))).unwrap();
        let head = page.head.unwrap().into_stream_cursor().unwrap();
        assert_eq!(
            subscribe_params(LlmRunnerSubscribeFrom::After(head))["from"],
            reply(&format!("{directory}/session.read.default.json"))["head"]
        );
    }
    let old = json!({"wal_seq":7,"sub_index":2});
    let cursor: LlmRunnerStreamCursor = serde_json::from_value(old.clone()).unwrap();
    assert_eq!(serde_json::to_value(&cursor).unwrap(), old);
    assert_eq!(
        subscribe_params(LlmRunnerSubscribeFrom::After(cursor))["from"],
        old
    );
}

#[cfg(test)]
#[test]
fn broca_contract_0811_all_subscribe_frames() {
    let mut frames = 0;
    let mut notices = 0;
    for (path, bytes) in CAPTURES
        .iter()
        .filter(|(path, _)| path.contains("/subscribe.") || path.contains("/live."))
    {
        frames += 1;
        let raw: Value = serde_json::from_slice(bytes).unwrap();
        let parsed = parse_subscription_event("sample", bytes, false).unwrap();
        if raw["kind"] == "control" {
            let cursor = parsed.cursor.as_ref().expect(path);
            assert_eq!(
                serde_json::to_value(cursor).unwrap(),
                raw["cursor"],
                "{path}"
            );
        } else {
            assert!(parsed.cursor.is_none(), "{path}");
        }
        let kind = raw["unit"]["type"].as_str().unwrap_or("");
        assert_eq!(parsed.step_started, kind == "step_started", "{path}");
        assert!(!parsed.status_changed, "{path}");
        assert!(parsed.session_refresh_failed.is_none(), "{path}");
        assert_eq!(
            parsed.display_flush,
            matches!(kind, "assistant_message" | "step_finished" | "run_finished"),
            "{path}"
        );
        assert_eq!(
            parsed.display,
            (raw["event"]["type"] == "display_reset").then_some(LlmRunnerDisplayEvent::Reset),
            "{path}"
        );
        match kind {
            "run_started" => {
                assert_eq!(
                    parsed.run_started.unwrap().run_id,
                    raw["event"]["run_id"].as_str().unwrap(),
                    "{path}"
                );
                assert_eq!(
                    parsed.run_id.as_deref(),
                    raw["event"]["run_id"].as_str(),
                    "{path}"
                );
                assert_eq!(
                    parsed.run_observation,
                    Some(HarnessRunObservation::Active),
                    "{path}"
                );
                assert!(
                    matches!(parsed.events.as_slice(), [CanonicalEvent::SessionActivity { session_id }] if session_id == "sample"),
                    "{path}"
                );
            }
            "tool_call" => {
                assert!(
                    matches!(parsed.events.as_slice(), [CanonicalEvent::ToolCall { session_id, name, input, part_id, message_id }]
                    if session_id == "sample" && name == "work" && input == &json!({}) && part_id.as_deref() == Some("sample-carrying-call") && message_id.is_none()),
                    "{path}"
                );
            }
            "run_finished" => {
                assert_eq!(
                    parsed.run_id.as_deref(),
                    raw["unit"]["run_id"].as_str(),
                    "{path}"
                );
                assert_eq!(
                    parsed.run_observation,
                    Some(HarnessRunObservation::Completed),
                    "{path}"
                );
                let outcome = parsed.run_outcome.unwrap();
                assert_eq!(outcome.state, LlmRunnerLineageRunState::Completed, "{path}");
                assert_eq!(
                    outcome.run_id.as_deref(),
                    raw["unit"]["run_id"].as_str(),
                    "{path}"
                );
                assert!(outcome.cancel_origin.is_none());
                assert!(outcome.indeterminate_tool_calls.is_none());
                assert!(outcome.pause_reason.is_none());
                assert_eq!(
                    parsed.events,
                    vec![
                        CanonicalEvent::TurnEnded {
                            session_id: "sample".into(),
                            stop_reason: StopReason::Stop
                        },
                        CanonicalEvent::SessionStatus {
                            session_id: "sample".into(),
                            status: CanonicalStatus::Idle
                        },
                    ],
                    "{path}"
                );
            }
            "step_started" | "assistant_message" | "step_finished" | "tool_result" => {
                assert!(
                    matches!(parsed.events.as_slice(), [CanonicalEvent::SessionActivity { session_id }] if session_id == "sample"),
                    "{path}"
                );
            }
            "message_boundary" | "" => assert!(parsed.events.is_empty(), "{path}"),
            _ => panic!("uncovered unit in {path}: {kind}"),
        }
        if raw["event"]["type"] == "notice_delivered" {
            notices += 1;
            assert_eq!(raw["event"]["text"], "synthetic notice ☃");
            assert_eq!(
                raw["event"]["call_key"],
                "00000000-0000-4000-8000-0000000003e8:5"
            );
            assert!(parsed.display.is_none());
            assert!(parsed.events.is_empty());
        }
    }
    assert_eq!(frames, 41);
    assert_eq!(notices, 1);
}

pub fn assert_read_fields(page: &LlmRunnerReadPage, raw: &Value, path: &str) {
    assert_eq!(
        page.messages.len(),
        raw["messages"].as_array().unwrap().len(),
        "{path}"
    );
    assert_eq!(
        page.history_version,
        raw["history_version"].as_u64(),
        "{path}"
    );
    assert_eq!(
        page.incarnation.as_deref(),
        raw["incarnation"].as_str(),
        "{path}"
    );
    assert_eq!(
        page.next_from_ordinal,
        raw["next_from_ordinal"].as_u64(),
        "{path}"
    );
    assert_eq!(
        serde_json::to_value(page.head.clone().unwrap().into_stream_cursor().unwrap()).unwrap(),
        raw["head"],
        "{path}"
    );
    for (decoded, entry) in page
        .messages
        .iter()
        .zip(raw["messages"].as_array().unwrap())
    {
        assert_eq!(
            decoded.ordinal,
            entry["ordinal"].as_u64().unwrap(),
            "{path}"
        );
        assert_eq!(decoded.mid.as_deref(), entry["mid"].as_str(), "{path}");
        assert_eq!(
            decoded.role,
            entry["message"]["role"].as_str().unwrap(),
            "{path}"
        );
        assert_eq!(
            decoded.created_at_ms,
            entry["created_at"]
                .as_i64()
                .or(entry["written_at"].as_i64()),
            "{path}"
        );
        assert_eq!(
            decoded.completed_at_ms,
            entry["completed_at"].as_i64(),
            "{path}"
        );
        let parts = entry["message"]["content"].as_array().unwrap();
        assert_eq!(decoded.parts.len(), parts.len(), "{path}");
        for (index, (part, source)) in decoded.parts.iter().zip(parts).enumerate() {
            match source["type"].as_str().unwrap() {
                "text" => assert_eq!(
                    part,
                    &LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                        text: source["text"].as_str().unwrap().into(),
                    }),
                    "{path}"
                ),
                "tool_call" => {
                    assert_eq!(
                        part,
                        &LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
                            name: "work".into(),
                            input: json!({}),
                            state: None,
                            in_flight: tool_call_mark(entry, &source["tool_call_id"]),
                            call_id: source["tool_call_id"].as_str().map(str::to_string),
                            // The page decoder takes a call's start from the entry's
                            // `tool_times` (sent with display facts), never from the step;
                            // the step-time fallback happens later, in the canonical conversion.
                            started_at: entry["tool_times"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .find(|time| time["tool_call_id"] == source["tool_call_id"])
                                .and_then(|time| time["started_at"].as_i64())
                                .filter(|at| *at > 0),
                        }),
                        "{path}"
                    );
                    assert_eq!(
                        decoded.tool_call_ids.get(&index).map(String::as_str),
                        source["tool_call_id"].as_str(),
                        "{path}"
                    );
                }
                "tool_result" => {
                    if !path.contains("denied") {
                        assert_eq!(
                            source["output"]["text"],
                            if path.starts_with("after/") { "worked" } else { "worked\n\nsynthetic notice ☃" },
                            "the application tool output must not be replaced or joined with notice facts: {path}"
                        );
                    }
                    assert_eq!(
                        part,
                        &LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
                            call_id: source["tool_call_id"].as_str().map(str::to_string),
                            content: source["output"].clone(),
                            is_error: path.contains("denied"),
                        }),
                        "{path}"
                    );
                    assert_eq!(
                        decoded.tool_call_ids.get(&index).map(String::as_str),
                        source["tool_call_id"].as_str(),
                        "{path}"
                    );
                }
                kind => panic!("uncovered read part {kind}: {path}"),
            }
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_contract_0811_all_read_decoders() {
    let root = Path::new("/work/repo");
    let mut reads = 0;
    for (path, bytes) in CAPTURES
        .iter()
        .filter(|(path, _)| path.contains("/session.read.") && !path.starts_with("core-"))
    {
        reads += 1;
        let value: Value = parse_envelope(OP_SESSION_READ, bytes).unwrap();
        let _: LlmRunnerReadEnvelope = serde_json::from_value(value.clone()).unwrap();
        let core = consumer(bytes, OP_SESSION_READ);
        for page in [
            contract_read_reply(value.clone()).unwrap(),
            read_page_from_wire_value(value.clone()).unwrap(),
            core.read_page(root, "sample", None, 100).await.unwrap(),
        ] {
            assert_read_fields(&page, &value, path);
        }
        let snapshot = read_snapshot_from_wire_value(value.clone()).unwrap();
        assert_eq!(
            snapshot.lineage_state.state,
            Some(LlmRunnerLineageRunState::Completed),
            "{path}"
        );
        assert_eq!(
            snapshot.lineage_state.last_run_id.as_deref(),
            value["lineage_state"]["last_run_id"].as_str(),
            "{path}"
        );
        assert_eq!(
            snapshot.lineage_state.reason.as_deref(),
            Some("completed"),
            "{path}"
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
            value["messages"].as_array().unwrap().len(),
            "{path}"
        );
        for (message, entry) in snapshot
            .messages
            .iter()
            .zip(value["messages"].as_array().unwrap())
        {
            assert_eq!(
                message.role,
                entry["message"]["role"].as_str().unwrap(),
                "{path}"
            );
            assert!(!message.parts.is_empty(), "{path}");
            assert_eq!(
                message.message_id.as_deref(),
                entry["mid"].as_str(),
                "{path}"
            );
            assert_eq!(
                message.seq,
                Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
                    entry["ordinal"].as_u64().unwrap()
                )),
                "{path}"
            );
            let created = entry["created_at"]
                .as_i64()
                .or(entry["written_at"].as_i64())
                .unwrap();
            let completed = entry["completed_at"].as_i64();
            assert_eq!(message.created_at, created, "{path}");
            assert_eq!(
                message.completed_at,
                completed.or_else(|| (message.role == "assistant").then_some(created)),
                "{path}"
            );
            assert!(!message.is_compaction);
            assert!(message.error.is_none());
            let mut expected: Vec<_> = entry["message"]["content"]
                .as_array()
                .unwrap()
                .iter()
                .map(|part| match part["type"].as_str().unwrap() {
                    "text" => CanonicalPart::Text {
                        text: part["text"].as_str().unwrap().into(),
                    },
                    "tool_call" => CanonicalPart::ToolCall {
                        name: "work".into(),
                        input: json!({}),
                        state: None,
                        in_flight: tool_call_mark(entry, &part["tool_call_id"]),
                        call_id: part["tool_call_id"].as_str().map(str::to_string),
                        // A call's own start from `tool_times` wins; otherwise the
                        // step's end (or creation) time stands in for it.
                        started_at: entry["tool_times"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .find(|time| time["tool_call_id"] == part["tool_call_id"])
                            .and_then(|time| time["started_at"].as_i64())
                            .filter(|at| *at > 0)
                            .or(Some(completed.unwrap_or(created))),
                    },
                    "tool_result" => CanonicalPart::ToolResult {
                        call_id: part["tool_call_id"].as_str().map(str::to_string),
                        content: part["output"].clone(),
                        is_error: path.contains("denied"),
                    },
                    kind => panic!("uncovered canonical part {kind}: {path}"),
                })
                .collect();
            if entry["mid"] == value["messages"].as_array().unwrap().last().unwrap()["mid"] {
                expected.push(CanonicalPart::TurnEnd {
                    stop_reason: StopReason::Stop,
                });
            }
            assert_eq!(message.parts, expected, "{path}");
        }
    }
    assert_eq!(reads, 8);
}

fn tool_call_mark(entry: &Value, id: &Value) -> Option<bool> {
    entry["tool_calls"]
        .as_array()?
        .iter()
        .find(|call| call["tool_call_id"] == *id)?["indeterminate"]
        .as_bool()
}

#[cfg(test)]
#[tokio::test]
async fn broca_contract_0811_describe_head_and_history() {
    let root = Path::new("/work/repo");
    for directory in ["before", "after"] {
        let path = format!("{directory}/role.describe.json");
        let core = consumer(capture(&path), "role.describe");
        let description = core.read_role_description().await.unwrap();
        assert_eq!(description, reply(&path));
        cortexkit_role_llm_runner::describe::check_describe(&description).unwrap();
        if directory == "after" {
            assert_eq!(
                description["routed_accounts"],
                json!(["oauth", "chatgpt", "apikey"])
            );
        }
        core.require_plans_admission().await.unwrap();
        let hooks = core.step_hooks_advertised().await;
        assert!(!hooks.pre_user && !hooks.pre_tool && !hooks.post_tool && !hooks.post_assistant);
        assert_eq!(
            description["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("notices")),
            directory == "after"
        );

        let path = format!("{directory}/session.head.json");
        let head = consumer(capture(&path), "session.head")
            .session_head(root, "sample")
            .await
            .unwrap();
        assert_eq!(head, reply(&path));
        assert_eq!(head["first_ordinal"], 1);
        assert_eq!(head["last_ordinal"], 4);
        assert_eq!(head["last_run_state"]["state"], "completed");
        crate::entorhinal_sessions::broca_head_finished(&head).unwrap();
        let cursor: LlmRunnerReadHead = serde_json::from_value(head["head"].clone()).unwrap();
        assert_eq!(
            subscribe_params(LlmRunnerSubscribeFrom::After(
                cursor.into_stream_cursor().unwrap()
            ))["from"],
            head["head"]
        );

        for form in ["raw", "display"] {
            let path = format!("{directory}/session.history.{form}.json");
            let history: Value = consumer(capture(&path), "session.history")
                .call_typed(root, "sample", "session.history", json!({"form":form}))
                .await
                .unwrap();
            assert_eq!(history, reply(&path), "{path}");
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_contract_0811_history_display_and_tool_diagnostics() {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};

    struct Port {
        head: &'static [u8],
        history: &'static [u8],
    }
    #[async_trait::async_trait]
    impl RunnerHeadPort for Port {
        async fn call(&self, method: &str, _: Value) -> Result<Value, subc_protocol::ErrorBody> {
            let bytes = match method {
                "session.head" => self.head,
                "session.history" => self.history,
                _ => panic!("unexpected diagnostics method: {method}"),
            };
            Ok(cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap())
        }
    }
    for directory in ["before", "after"] {
        let head_path = format!("{directory}/session.head.json");
        let history_path = format!("{directory}/session.history.display.json");
        let history = reply(&history_path);
        let display: cortexkit_role_llm_runner::display::DisplayPage =
            serde_json::from_value(history.clone()).unwrap();
        assert_eq!(display.messages.len(), 4);
        for (decoded, raw) in display
            .messages
            .iter()
            .zip(history["messages"].as_array().unwrap())
        {
            assert_eq!(decoded.mid, raw["mid"].as_str().unwrap());
            assert_eq!(decoded.ordinal, raw["ordinal"].as_u64().unwrap());
            assert_eq!(decoded.row.role, raw["row"]["role"].as_str().unwrap());
            assert_eq!(decoded.row.sender.as_deref(), raw["row"]["sender"].as_str());
        }
        assert_eq!(
            display.messages[0].row.sender.as_deref(),
            Some("sample-sender")
        );
        let port = Port {
            head: capture(&head_path),
            history: capture(&history_path),
        };
        let source = RunnerSource {
            session_id: "sample".into(),
            source_key: "runner:sample".into(),
            port: &port,
            max_bytes: 64 * 1024,
        };
        let initial = source.scan(Value::Null, 4).await.unwrap();
        assert_eq!(
            initial.cursor,
            json!({"next_ordinal":5, "history_version":history["history_version"], "incarnation":history["incarnation"]})
        );
        assert!(initial.rows.is_empty());
        let scan = source.scan(json!({"next_ordinal":0}), 4).await.unwrap();
        assert!(!scan.reset);
        assert_eq!(scan.cursor["next_ordinal"], 5);
        assert_eq!(scan.rows.len(), 1);
        assert_eq!(scan.rows[0].id, "m2:0");
        assert_eq!(scan.rows[0].tool, "work");
        assert_eq!(scan.rows[0].session_id, "sample");
        assert_eq!(
            scan.rows[0].text,
            if directory == "after" {
                "worked"
            } else {
                "worked\n\nsynthetic notice ☃"
            }
        );
    }
}

#[cfg(test)]
fn pi_recording(name: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/thalamus-pi-attachments-v1")
            .join(name),
    )
    .unwrap()
}

#[cfg(test)]
#[test]
fn pi_attachments_recording_integrity() {
    use sha2::{Digest, Sha256};
    let sums = pi_recording("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "d96e8f039f1f3d8338b63504bf2bee6585a9aec548effbec5c79658dc6d0472e"
    );
    let lines = std::str::from_utf8(&sums)
        .unwrap()
        .lines()
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 11);
    for line in lines {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(pi_recording(name))),
            digest,
            "{name}"
        );
    }
}

#[cfg(test)]
#[test]
fn pi_attachments_recorded_send_decoders() {
    let body: Value = serde_json::from_slice(&pi_recording("send.json")).unwrap();
    let response: LlmRunnerSendResponse = serde_json::from_value(body.clone()).unwrap();
    let expected = LlmRunnerSendResponse::Active {
        run_id: "run_7a95dbb1a3dca50c52973aae".into(),
    };
    assert_eq!(response, expected);
    let bytes = serde_json::to_vec(&json!({"result":body})).unwrap();
    let reply = decode_send_reply_envelope(OP_SESSION_SEND, &bytes).unwrap();
    assert_eq!(reply.response, expected);
    assert_eq!(reply.delivered, None);
}

#[cfg(test)]
#[test]
fn pi_attachments_recorded_read_pages() {
    for name in [
        "read.json",
        "read-inline.json",
        "read-descriptors.json",
        "read-blocks.json",
    ] {
        let body: Value = serde_json::from_slice(&pi_recording(name)).unwrap();
        let contract: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(body.clone()).unwrap();
        assert_eq!(contract.messages.len(), 1, "{name}");
        assert_eq!(
            contract.messages[0].message["message"]["content"][0]["text"], "Look at this photo.",
            "{name}"
        );
        let page = read_page_from_wire_value(body.clone()).unwrap();
        assert_eq!(page.messages.len(), 1, "{name}");
        assert_eq!(page.messages[0].mid.as_deref(), Some("776641af"), "{name}");
        assert_eq!(page.messages[0].role, "user", "{name}");
        assert_eq!(page.next_from_ordinal, Some(3), "{name}");
        let snapshot = read_snapshot_from_wire_value(body).unwrap();
        assert_eq!(snapshot.messages.len(), 1, "{name}");
        assert_eq!(
            snapshot.messages[0].message_id.as_deref(),
            Some("776641af"),
            "{name}"
        );
    }
}
