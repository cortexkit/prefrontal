use crate::llm_runner_consumer::broca_reply_tags_tests::{assistant_texts, body, consumer};
use crate::llm_runner_consumer::*;
use serde_json::{json, Value};
use std::path::Path;

#[cfg(test)]
#[tokio::test]
async fn broca_reply_tags_head_history_and_diagnostics_cursor() {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};

    struct Port(&'static str);
    #[async_trait::async_trait]
    impl RunnerHeadPort for Port {
        async fn call(&self, method: &str, _: Value) -> Result<Value, subc_protocol::ErrorBody> {
            Ok(body(
                self.0,
                match method {
                    "session.head" => "session-head",
                    "session.history" => "session-history-display",
                    _ => panic!("unexpected method: {method}"),
                },
            ))
        }
    }

    for side in ["base", "fix"] {
        let raw = body(side, "session-head");
        let head = consumer(raw.clone(), "session.head")
            .session_head(Path::new("/work/repo"), "sample")
            .await
            .unwrap();
        assert_eq!(head, raw);
        assert_eq!(head["history_version"], u64::from(side == "fix"));
        assert!(matches!(
            crate::entorhinal_sessions::broca_head_finished(&head).unwrap(),
            crate::entorhinal_sessions::BrocaSessionEndState::Finished
        ));

        for form in ["raw", "display"] {
            let raw = body(side, &format!("session-history-{form}"));
            let history: Value = consumer(raw.clone(), "session.history")
                .call_typed(
                    Path::new("/work/repo"),
                    "sample",
                    "session.history",
                    json!({"form":form}),
                )
                .await
                .unwrap();
            assert_eq!(history, raw);
            assert_eq!(history["history_version"], u64::from(side == "fix"));
            assert_eq!(history["messages"].as_array().unwrap().len(), 8);
            if form == "display" {
                let display: cortexkit_role_llm_runner::display::DisplayPage =
                    serde_json::from_value(history).unwrap();
                let texts: Vec<_> = display
                    .messages
                    .iter()
                    .filter(|m| m.row.role == "assistant")
                    .map(|m| m.row.text.as_str())
                    .collect();
                assert_eq!(texts, assistant_texts(side));
                assert!(display
                    .messages
                    .iter()
                    .filter(|m| m.row.role == "assistant")
                    .all(
                        |m| serde_json::to_value(&m.row).unwrap()["output_refs"]["set_id"]
                            .as_str()
                            .unwrap()
                            .contains(".0/m")
                    ));
            } else {
                let page = read_page_from_wire_value(history).unwrap();
                assert_eq!(page.messages.len(), 8);
            }
        }
        let port = Port(side);
        let source = RunnerSource {
            session_id: "sample".into(),
            source_key: "runner:sample".into(),
            port: &port,
            max_bytes: 64 * 1024,
        };
        let initial = source.scan(Value::Null, 8).await.unwrap();
        assert!(initial.rows.is_empty());
        assert_eq!(initial.cursor["history_version"], u64::from(side == "fix"));
        assert_eq!(initial.cursor["next_ordinal"], 9);
        let scan = source.scan(json!({"next_ordinal":1}), 8).await.unwrap();
        assert!(!scan.reset);
        assert_eq!(scan.rows.len(), 1);
        assert_eq!(scan.rows[0].tool, "read");
        assert_eq!(scan.rows[0].text, "file contents");
        assert!(source.scan(scan.cursor, 8).await.unwrap().rows.is_empty());
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_reply_tags_diagnostics_history_version_resets_once() {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};

    struct Port {
        side: std::sync::Mutex<&'static str>,
        calls: std::sync::Mutex<Vec<Value>>,
    }
    #[async_trait::async_trait]
    impl RunnerHeadPort for Port {
        async fn call(
            &self,
            method: &str,
            params: Value,
        ) -> Result<Value, subc_protocol::ErrorBody> {
            self.calls.lock().unwrap().push(params);
            let mut reply = body(
                *self.side.lock().unwrap(),
                match method {
                    "session.head" => "session-head",
                    "session.history" => "session-history-display",
                    _ => panic!("unexpected method: {method}"),
                },
            );
            // Separate captures minted different records; hold identity constant
            // so only history_version can invalidate the saved cursor.
            reply["incarnation"] = body("base", "session-head")["incarnation"].clone();
            Ok(reply)
        }
    }
    let port = Port {
        side: std::sync::Mutex::new("base"),
        calls: Default::default(),
    };
    let source = RunnerSource {
        session_id: "sample".into(),
        source_key: "runner:sample".into(),
        port: &port,
        max_bytes: 64 * 1024,
    };
    let old = source.scan(Value::Null, 8).await.unwrap();
    *port.side.lock().unwrap() = "fix";
    let upgraded = source.scan(old.cursor, 8).await.unwrap();
    assert!(upgraded.reset);
    assert_eq!(upgraded.cursor["history_version"], 1);
    assert_eq!(upgraded.cursor["next_ordinal"], 9);
    assert_eq!(upgraded.rows.len(), 1);
    assert_eq!(
        port.calls.lock().unwrap().len(),
        3,
        "head, stale cursor, fresh history"
    );
    let next = source.scan(upgraded.cursor, 8).await.unwrap();
    assert!(!next.reset);
    assert!(next.rows.is_empty());
    assert_eq!(port.calls.lock().unwrap().len(), 4);
}
