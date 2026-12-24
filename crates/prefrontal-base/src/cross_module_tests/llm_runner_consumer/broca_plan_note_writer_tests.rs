use crate::bus::event_cursor::core_event_filter;
use crate::llm_runner_consumer::*;
use crate::runner_head::RunnerHeadPort;
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use cortexkit_bus_naming::AccountNames;
use prefrontal_core::manager::canonical::{CanonicalEvent, CanonicalPart};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const SAMPLES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/broca-plan-note-writer-1128"
);

const SESSION: &str = "delivery";

const CALL_ID: &str = "sample-lookup";

const REFUSAL: &str = "tool 'lookup' is not in this run's capability manifest";

#[derive(Clone, Copy)]
struct Capture {
    side: &'static str,
    case: &'static str,
}

impl Capture {
    fn bytes(self, file: &str) -> Vec<u8> {
        let path = Path::new(SAMPLES)
            .join(self.side)
            .join(self.case)
            .join(file);
        std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
    }

    fn reply(self, method: &str, file: &str) -> Value {
        parse_envelope(method, &self.bytes(file)).unwrap()
    }

    fn called(self) -> bool {
        self.case == "tool-call"
    }

    fn succeeded(self) -> bool {
        self.side == "after"
    }

    fn output_text(self) -> &'static str {
        if self.succeeded() {
            "worked"
        } else {
            REFUSAL
        }
    }

    fn output(self) -> Value {
        if self.succeeded() {
            json!({"kind": "text", "text": "worked"})
        } else {
            json!({"kind": "error", "message": REFUSAL})
        }
    }
}

impl RawCallTransport for Capture {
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
            let file = match request["method"].as_str().unwrap() {
                "role.describe" => "role.describe.json",
                "run.status" => "run.status.json",
                "run.result" => "run.result.json",
                "session.head" => "session.head.json",
                "session.read" if request["params"]["limit"] == 2 => "session.read.page.json",
                "session.read" => "session.read.json",
                "session.history" if request["params"]["form"] == "raw" => {
                    "session.history.raw.json"
                }
                _ => panic!("unexpected reader request: {request}"),
            };
            Ok(self.bytes(file))
        })
    }
}

#[async_trait::async_trait]
impl RunnerHeadPort for Capture {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(method, "session.history");
        assert_eq!(params["form"], "display");
        Ok(self.reply(method, "session.history.display.json"))
    }
}

fn assert_result_part(capture: Capture, message: &LlmRunnerReadPageMessage) {
    assert_eq!(
        message.tool_call_ids.get(&0).map(String::as_str),
        Some(CALL_ID)
    );
    assert!(
        matches!(
            message.parts.as_slice(),
            [LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
                call_id: Some(id), content, is_error,
            })] if id == CALL_ID && *content == capture.output() && *is_error != capture.succeeded()
        ),
        "unexpected tool result: {message:?}"
    );
}

async fn assert_reads(capture: Capture) {
    let root = Path::new("/work/repo");
    let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(capture));
    let page = core.read_page(root, SESSION, None, 100).await.unwrap();
    let short = core.read_page(root, SESSION, None, 2).await.unwrap();
    let raw: Value = core
        .call_typed(root, SESSION, "session.history", json!({"form": "raw"}))
        .await
        .unwrap();
    let mut history = decode_read_page(raw.clone()).unwrap();
    let count = if capture.called() { 6 } else { 4 };
    let expected_roles = if capture.called() {
        &[
            "user",
            "assistant",
            "user",
            "assistant",
            "tool",
            "assistant",
        ][..]
    } else {
        &["user", "assistant", "user", "assistant"][..]
    };
    for full in [&page, &history] {
        assert_eq!(full.history_version, Some(1));
        assert_eq!(full.incarnation, page.incarnation);
        assert_eq!(
            full.messages
                .iter()
                .map(|row| row.ordinal)
                .collect::<Vec<_>>(),
            (1..=count as u64).collect::<Vec<_>>()
        );
        assert_eq!(
            full.messages
                .iter()
                .map(|row| row.role.as_str())
                .collect::<Vec<_>>(),
            expected_roles
        );
    }
    assert_eq!(
        history
            .messages
            .iter()
            .filter_map(|row| row.delivery_origin.send_id())
            .collect::<Vec<_>>(),
        ["initial", "delivery"],
    );
    assert!(page
        .messages
        .iter()
        .all(|row| row.delivery_origin.send_id().is_none()));
    for row in &mut history.messages {
        row.delivery_origin.send_id = Value::Null;
    }
    assert_eq!(history.messages, page.messages);
    assert_eq!(short.messages, page.messages[count - 2..]);
    assert_eq!(short.head, page.head);
    assert_eq!(short.history_version, page.history_version);

    let run_id = page.lineage_state.last_run_id.as_deref().unwrap();
    let final_mid = page.messages.last().unwrap().mid.as_deref().unwrap();
    let head = core.session_head(root, SESSION).await.unwrap();
    assert_eq!(head["history_version"], 1);
    assert_eq!(head["head"], serde_json::to_value(&page.head).unwrap());
    assert_eq!(head["last_ordinal"], count);
    assert_eq!(head["last_run_state"]["run_id"], run_id);
    assert_eq!(head["last_run_state"]["state"], "completed");

    let status = core
        .status_snapshot(root, SESSION, Some(run_id))
        .await
        .unwrap();
    let result = core.run_result(root, SESSION, run_id).await.unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Completed));
    assert_eq!(status.run_id.as_deref(), Some(run_id));
    assert_eq!(status.final_step_finish_reason.as_deref(), Some("stop"));
    assert!(status.error.is_none());
    assert_eq!(result.state, LlmRunnerLineageRunState::Completed);
    assert_eq!(result.run_id, run_id);
    assert!(result.error.is_none());
    assert_eq!(status.usage, result.usage);
    assert_eq!(
        result.usage.unwrap()["steps"],
        if capture.called() { 2 } else { 1 }
    );
    let final_message = result.final_message.unwrap();
    assert_eq!(final_message.mid, final_mid);
    assert_eq!(final_message.ordinal, count as u64);
    assert_eq!(final_message.text, "Second answer.");

    // Neither operation has an op-specific Prefrontal reader. Pin what comes
    // out of the same reply envelope used by the runner's typed operations.
    let plan = capture.reply("session.plan_view", "session.plan_view.json");
    assert_eq!(plan["generation"], 0);
    assert_eq!(plan["pending"]["generation"], 1);
    assert_eq!(plan["system"]["text"], "Original instructions.");
    assert_eq!(plan["newest_step"]["reply_mid"], final_mid);
    let tools = plan["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "work");

    let calls = capture.reply("run.tool_calls", "run.tool_calls.json");
    assert_eq!(calls["run_id"], run_id);
    let calls = calls["calls"].as_array().unwrap();
    assert_eq!(calls.len(), usize::from(capture.called()));

    let scan = RunnerSource {
        session_id: SESSION.into(),
        source_key: "runner:delivery".into(),
        port: &capture,
        max_bytes: 64 * 1024,
    }
    .scan(json!({"next_ordinal": 0}), count)
    .await
    .unwrap();
    assert!(!scan.reset);
    assert_eq!(scan.cursor["next_ordinal"], count + 1);
    assert_eq!(scan.rows.len(), calls.len());
    if let [call] = calls.as_slice() {
        let call_row = &page.messages[3];
        assert!(matches!(
            call_row.parts.as_slice(),
            [LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
                name, call_id: Some(id), input, ..
            })] if name == "lookup" && id == CALL_ID && *input == json!({})
        ));
        let result_row = &page.messages[4];
        assert_result_part(capture, result_row);
        assert_result_part(capture, &short.messages[0]);
        assert_eq!(call["tool_call_id"], CALL_ID);
        assert_eq!(call["name"], "lookup");
        assert_eq!(call["ordinal"], call_row.ordinal);
        assert_eq!(call["result_ordinal"], result_row.ordinal);
        let metadata = &raw["messages"][3]["tool_calls"][0];
        assert_eq!(metadata["tool_call_id"], CALL_ID);
        assert_eq!(call["call_key"], metadata["call_key"]);
        assert_eq!(call["dispatched_to"], metadata["dispatched_to"]);
        if capture.succeeded() {
            assert_eq!(call["outcome"], "succeeded");
            assert_eq!(call["dispatched_to"], "work-module");
            assert_eq!(call["result_bytes"], 90);
        } else {
            assert_eq!(call["outcome"], "refused");
            assert!(call.get("dispatched_to").is_none());
            assert!(call.get("result_bytes").is_none());
        }
        assert_eq!(
            scan.rows[0].id,
            format!("{}:0", result_row.mid.as_deref().unwrap())
        );
        assert_eq!(scan.rows[0].tool, "lookup");
        assert_eq!(scan.rows[0].text, capture.output_text());
    }

    assert_subscription(capture, run_id);
    assert_bus_steps(capture, run_id, final_mid);
}

fn assert_subscription(capture: Capture, run_id: &str) {
    let frame_count = if capture.called() { 23 } else { 15 };
    let step_count = if capture.called() { 3 } else { 2 };
    let (mut starts, mut finishes, mut steps_started, mut steps_finished) = (0, 0, 0, 0);
    let (mut calls, mut results) = (0, 0);
    for index in 0..frame_count {
        let file = format!("subscribe.frame.{index:03}.json");
        let bytes = capture.bytes(&file);
        let event = parse_subscription_event(SESSION, &bytes, true)
            .unwrap_or_else(|error| panic!("{file}: {error}"));
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(wire["seq"], index + 1);
        if index == frame_count - 1 {
            assert_eq!(event.display, Some(LlmRunnerDisplayEvent::Reset));
            assert!(event.cursor.is_none());
            assert!(event.events.is_empty());
        } else {
            assert_eq!(
                subscribe_params(LlmRunnerSubscribeFrom::After(event.cursor.unwrap()))["from"],
                wire["cursor"],
                "{file}"
            );
            assert!(event.display.is_none(), "{file}");
        }

        starts += usize::from(event.run_start);
        steps_started += usize::from(event.step_started);
        if let Some(outcome) = event.run_outcome {
            finishes += 1;
            assert_eq!(outcome.state, LlmRunnerLineageRunState::Completed, "{file}");
            if finishes == 2 {
                assert_eq!(outcome.run_id.as_deref(), Some(run_id));
            }
        }
        if wire["unit"]["type"] == "step_finished" {
            steps_finished += 1;
            assert!(event.display_flush, "{file}");
            assert!(matches!(
                event.events.as_slice(),
                [CanonicalEvent::SessionActivity { .. }]
            ));
            assert!(
                event.run_usage.is_none(),
                "a step is not accumulated run usage"
            );
        }
        for mapped in event.events {
            if let CanonicalEvent::ToolCall {
                name,
                input,
                part_id,
                ..
            } = mapped
            {
                calls += 1;
                assert_eq!(name, "lookup");
                assert_eq!(input, json!({}));
                assert_eq!(part_id.as_deref(), Some(CALL_ID));
            }
        }
        if let Some(id) = event.tool_result_id {
            results += 1;
            assert_eq!(id, CALL_ID);
            // The subscriber uses the result ID, not the output body. The
            // transcript and diagnostics assertions cover the rendered output.
            assert_eq!(wire["unit"]["result"]["output"], capture.output());
            assert_eq!(wire["unit"]["result"]["is_error"], !capture.succeeded());
        }
    }
    assert_eq!((starts, finishes), (2, 2));
    assert_eq!((steps_started, steps_finished), (step_count, step_count));
    let expected = usize::from(capture.called());
    assert_eq!((calls, results), (expected, expected));
}

fn assert_bus_steps(capture: Capture, run_id: &str, final_mid: &str) {
    let subject = String::from_utf8(capture.bytes("bus.step.finished.subject.txt")).unwrap();
    let subject = subject.trim_end();
    assert_eq!(subject, "ck.fixture.live.broca.step.finished.v1");
    let account = AccountNames::derive("fixture").unwrap();
    let filter = core_event_filter(&account).unwrap();
    assert!(filter.accepts(&account.event_subject("broca", "run.started", 1).unwrap()));
    assert!(!filter.accepts(subject));

    // The live subject is outside Core's EVENT filter. These payload checks pin
    // the capture, not a consumer for bus step bodies.
    let reasons = if capture.called() {
        &["stop", "tool_calls", "stop", "stop"][..]
    } else {
        &["stop", "stop", "stop"][..]
    };
    for (index, reason) in reasons.iter().enumerate() {
        let file = format!("bus.step.finished.{index:02}.json");
        let step: Value = serde_json::from_slice(&capture.bytes(&file)).unwrap();
        assert_eq!(step["runner"], "broca");
        assert_eq!(step["terminal_status"], "completed");
        assert_eq!(step["finish_reason"], *reason);
        if index == if capture.called() { 2 } else { 1 } {
            assert_eq!(step["run_id"], run_id);
            assert_eq!(step["message_id"], final_mid);
        }
    }
}

#[tokio::test]
async fn broca_plan_note_writer_served_samples() {
    for side in ["before", "after"] {
        for case in ["no-call", "folded-counts", "tool-call"] {
            assert_reads(Capture { side, case }).await;
        }
    }
}
