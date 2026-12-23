use crate::llm_runner_consumer::{
    broca_usage_from_value, parse_subscription_event, LlmRunnerConsumer, LlmRunnerLineageRunState,
    RawCallTransport, OP_RUN_RESULT, OP_RUN_STATUS, OP_SESSION_READ,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const ROOT: &str = "/synthetic";
const SESSION: &str = "sample";

macro_rules! capture {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/host-parity-wave1-v1/",
            $name
        ))
    };
}

macro_rules! captures {
    ($($name:literal),+ $(,)?) => {
        const CAPTURES: &[(&str, &[u8])] = &[$(($name, capture!($name))),+];
    };
}

captures!(
    "README.md",
    "claude-code-run-result.json",
    "claude-code-session-history-display-empty.json",
    "claude-code-session-read-display-empty.json",
    "opencode2-run-result-empty.json",
    "opencode2-run-result.json",
    "opencode2-session-history-display-empty.json",
    "opencode2-session-read-display-empty.json",
    "pi-run-result.json",
    "pi-run-status-provider-error.json",
    "pi-session-read-display-empty-native.json",
    "pi-step-finished-zero.json",
);

fn body(name: &str) -> Value {
    let (_, bytes) = CAPTURES.iter().find(|(file, _)| *file == name).unwrap();
    serde_json::from_slice(bytes).unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn host_parity_capture_integrity() {
    let sums = capture!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "2f84151a6740875cea669eb07f9b38a3a1a7984c0921596b4be56a08231f9318"
    );
    let lines: Vec<_> = std::str::from_utf8(sums).unwrap().lines().collect();
    assert_eq!(lines.len(), CAPTURES.len());
    for (name, bytes) in CAPTURES {
        assert!(
            lines.contains(&format!("{:x}  {name}", Sha256::digest(bytes)).as_str()),
            "{name} does not match SHA256SUMS"
        );
    }
}

struct CapturedReply {
    method: &'static str,
    body: Value,
}

impl RawCallTransport for CapturedReply {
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
                return Ok(crate::broca_contract_0748_fixtures::envelope(
                    crate::broca_contract_0748_fixtures::DESCRIBES[0].1,
                ));
            }
            assert_eq!(request["method"], self.method);
            Ok(serde_json::to_vec(&json!({"result": self.body})).unwrap())
        })
    }
}

fn consumer(method: &'static str, body: Value) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReply {
        method,
        body,
    }))
}

async fn assert_run_result(name: &str, mid: &str, ordinal: u64, text: &str, steps: u64) {
    use crate::structured_output::{ContractReply, RunReport};
    use cortexkit_role_llm_runner::structured_output::Mode;

    let raw = body(name);
    let run = raw["run_id"].as_str().unwrap().to_owned();
    let core = consumer(OP_RUN_RESULT, raw);
    let root = Path::new(ROOT);
    for decoded in [
        core.run_result(root, SESSION, &run).await,
        core.run_result_in(root, SESSION, &run, None).await,
    ] {
        let result = decoded.unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(result.run_id, run);
        assert_eq!(result.state, LlmRunnerLineageRunState::Completed);
        let message = result.final_message.expect("completed final message");
        assert_eq!(message.mid, mid);
        assert_eq!(message.ordinal, ordinal);
        assert_eq!(message.text, text);
        let usage = result.usage.unwrap();
        assert_eq!(usage["steps"], steps);
        assert_eq!(usage["unreported_steps"], steps);
        assert_eq!(usage["by_model"].as_array().unwrap().len() as u64, steps);
        assert!(broca_usage_from_value(Some(&usage)).is_none());
        let report = RunReport::from_status_member(result.structured_output.as_ref());
        assert!(report.is_none());
        assert!(matches!(
            ContractReply::from_report(report.as_ref(), Mode::SubmitTool),
            ContractReply::Text
        ));
    }
}

#[tokio::test]
async fn host_parity_claude_code_run_result() {
    assert_run_result(
        "claude-code-run-result.json",
        "thalamus-final-4a39fef7ab434d0484037547",
        3,
        "",
        0,
    )
    .await;
}

#[tokio::test]
async fn host_parity_opencode2_run_result_empty() {
    assert_run_result(
        "opencode2-run-result-empty.json",
        "thalamus-final-db163ae759dd943dd1bf6ace",
        2,
        "",
        0,
    )
    .await;
}

#[tokio::test]
async fn host_parity_opencode2_run_result() {
    assert_run_result(
        "opencode2-run-result.json",
        "m0004",
        2,
        "answer from the last step",
        1,
    )
    .await;
}

#[tokio::test]
async fn host_parity_pi_run_result() {
    assert_run_result(
        "pi-run-result.json",
        "thalamus-final-db2c4836edbc379ebbaaf0fa",
        2,
        "",
        0,
    )
    .await;
}

#[tokio::test]
async fn host_parity_pi_run_status_provider_error() {
    let name = "pi-run-status-provider-error.json";
    let core = consumer(OP_RUN_STATUS, body(name));
    let root = Path::new(ROOT);
    for status in [
        core.status_snapshot(root, SESSION, Some("sample-run"))
            .await
            .unwrap_or_else(|error| panic!("{name} (scoped run ID): {error}")),
        core.prompt_status_snapshot(root, SESSION)
            .await
            .unwrap_or_else(|error| panic!("{name} (prompt): {error:?}")),
    ] {
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
        let error = status.error.unwrap();
        assert_eq!(error["class"], "transient");
        assert_eq!(error["provider_code"], "provider_error");
        assert_eq!(error["provider_detail_code"], "rate_limit_error");
        assert_eq!(error["status"], 429);
        assert_eq!(status.usage.unwrap()["steps"], 0);
    }
}

#[test]
fn host_parity_pi_step_finished_zero() {
    let step = body("pi-step-finished-zero.json");
    assert_eq!(step["cache_write_tokens"].as_u64(), Some(0));
    assert_eq!(step["reasoning_tokens"].as_u64(), Some(0));
    let usage = broca_usage_from_value(Some(&step)).unwrap();
    assert_eq!(usage.input_tokens, 11);
    assert_eq!(usage.output_tokens, 7);
    assert_eq!(usage.cached_input_tokens, 900);
    assert_eq!(usage.cache_write_tokens, 0);
    assert_eq!(usage.reasoning_tokens, Some(0));

    // A session subscription step can update liveness but must not be booked
    // as aggregate usage. The consumer only books usage from terminal runs.
    let frame = serde_json::to_vec(&json!({
        "kind": "control", "unit": {"type": "step_finished", "usage": step}
    }))
    .unwrap();
    let event = parse_subscription_event(SESSION, &frame, true).unwrap();
    assert!(event.display_flush);
    assert!(!event.step_started);
    assert!(event.run_usage.is_none());
}

async fn assert_session_read(name: &str, mid: &str, ordinal: u64, mark: Option<&str>) {
    let raw = body(name);
    let last = raw["messages"].as_array().unwrap().last().unwrap();
    if let Some(mark) = mark {
        assert!(last.pointer(mark).is_some_and(|value| value == true));
        assert_eq!(last["message"]["content"], json!([]));
    } else {
        assert!(last["message"].get("cortexkit_runner_entry").is_none());
        assert!(last["message"]["metadata"]
            .get("cortexkit_runner_entry")
            .is_none());
        let native = &last["message"]["message"];
        assert_eq!(native["role"], "assistant");
        assert_eq!(native["content"], json!([]));
        assert_eq!(native["stopReason"], "stop");
    }
    let core = consumer(OP_SESSION_READ, raw);
    let page = core
        .read_page(Path::new(ROOT), SESSION, None, 100)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    let assistant = page.messages.last().unwrap();
    assert_eq!(assistant.mid.as_deref(), Some(mid));
    assert_eq!(assistant.ordinal, ordinal);
    assert_eq!(assistant.role, "assistant");
    assert!(!assistant.notice);
    assert!(assistant.parts.is_empty());

    let canonical = core
        .read_snapshot(Path::new(ROOT), SESSION)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"))
        .messages;
    let assistant = canonical.last().unwrap();
    assert_eq!(assistant.message_id.as_deref(), Some(mid));
    assert_eq!(assistant.role, "assistant");
    assert!(assistant.parts.is_empty());
    assert_eq!(canonical.iter().filter(|row| row.role == "user").count(), 1);
}

#[tokio::test]
async fn host_parity_claude_code_session_read_display_empty() {
    assert_session_read(
        "claude-code-session-read-display-empty.json",
        "thalamus-final-4a39fef7ab434d0484037547",
        3,
        Some("/message/cortexkit_runner_entry"),
    )
    .await;
}

#[tokio::test]
async fn host_parity_opencode2_session_read_display_empty() {
    assert_session_read(
        "opencode2-session-read-display-empty.json",
        "thalamus-final-db163ae759dd943dd1bf6ace",
        2,
        Some("/message/metadata/cortexkit_runner_entry"),
    )
    .await;
}

#[tokio::test]
async fn host_parity_pi_session_read_display_empty_native() {
    assert_session_read(
        "pi-session-read-display-empty-native.json",
        "pi-native-empty-answer",
        2,
        None,
    )
    .await;
}

async fn assert_display_history(name: &str, mid: &str, ordinal: u64, prompt: &str) {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
    use cortexkit_role_llm_runner::display::DisplayPage;

    struct History(Value);

    #[async_trait::async_trait]
    impl RunnerHeadPort for History {
        async fn call(
            &self,
            method: &str,
            params: Value,
        ) -> Result<Value, subc_protocol::ErrorBody> {
            assert_eq!(method, "session.history");
            assert_eq!(params["form"], "display");
            Ok(self.0.clone())
        }
    }

    let raw = body(name);
    let projection: DisplayPage =
        serde_json::from_value(raw.clone()).unwrap_or_else(|error| panic!("{name}: {error}"));
    let assistant = projection.messages.last().unwrap();
    assert_eq!(assistant.mid, mid);
    assert_eq!(assistant.ordinal, ordinal);
    assert_eq!(assistant.row.role, "assistant");
    assert!(assistant.row.text.is_empty());
    let row = serde_json::to_value(&assistant.row).unwrap();
    assert_eq!(row["parts"], json!([]));
    if name.starts_with("opencode2") {
        assert_eq!(row["output_refs"]["count"], 0);
        assert_eq!(row["output_refs"]["set_id"], format!("empty-reply:{mid}"));
    }
    let user_texts: Vec<_> = projection
        .messages
        .iter()
        .filter(|entry| entry.row.role == "user")
        .map(|entry| entry.row.text.as_str())
        .collect();
    assert_eq!(user_texts, [prompt]);

    let source = RunnerSource {
        session_id: SESSION.into(),
        source_key: "runner:sample".into(),
        port: &History(raw),
        max_bytes: 64 * 1024,
    };
    let scan = source.scan(json!({"next_ordinal": 1}), 10).await.unwrap();
    assert!(scan.rows.is_empty());
    assert_eq!(scan.cursor["next_ordinal"], ordinal + 1);
}

#[tokio::test]
async fn host_parity_claude_code_session_history_display_empty() {
    assert_display_history(
        "claude-code-session-history-display-empty.json",
        "thalamus-final-4a39fef7ab434d0484037547",
        3,
        "synthetic please",
    )
    .await;
}

#[tokio::test]
async fn host_parity_opencode2_session_history_display_empty() {
    assert_display_history(
        "opencode2-session-history-display-empty.json",
        "thalamus-final-db163ae759dd943dd1bf6ace",
        2,
        "hello",
    )
    .await;
}
