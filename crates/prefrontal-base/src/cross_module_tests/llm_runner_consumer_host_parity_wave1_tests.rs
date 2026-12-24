use crate::llm_runner_consumer_host_parity_wave1_tests::{body, SESSION};
use serde_json::{json, Value};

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
