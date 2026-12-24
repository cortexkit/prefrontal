use crate::llm_runner_consumer::broca_contract_0811_tests::{capture, reply};
use serde_json::{json, Value};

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
