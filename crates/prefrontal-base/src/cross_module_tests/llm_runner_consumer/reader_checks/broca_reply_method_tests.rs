use crate::llm_runner_consumer::reader_checks::broca_reply_method_tests::{reply, ASSISTANTS};
use crate::runner_head::RunnerHeadPort;
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use cortexkit_role_llm_runner::display::DisplayPage;
use cortexkit_role_llm_runner::reply_method::ReplyMethod::{Say, Text};
use serde_json::{json, Value};

struct HistoryPort(Value);

#[async_trait::async_trait]
impl RunnerHeadPort for HistoryPort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(method, "session.history");
        assert_eq!(params["form"], "display");
        assert_eq!(params["from_ordinal"], 1);
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn history_preserves_row_stamps_and_diagnostics_read_the_tool_results() {
    let name = "session.history.display.reply.json";
    let raw: Value = reply("session.history", name);
    let page: DisplayPage = reply("session.history", name);
    let stamps: Vec<_> = page
        .messages
        .iter()
        .filter_map(|entry| {
            entry
                .row
                .reply_method
                .map(|method| (entry.mid.as_str(), entry.ordinal, method))
        })
        .collect();
    assert_eq!(
        stamps,
        [(ASSISTANTS[0].0, 3, Say), (ASSISTANTS[1].0, 5, Text)]
    );
    assert_eq!(page.messages.len(), 7);
    for (mid, ordinal, text) in ASSISTANTS {
        let entry = &raw["messages"][(ordinal - 1) as usize];
        assert_eq!(entry["mid"], mid);
        assert_eq!(entry["row"]["text"], text);
    }

    let mut unstamped = raw.clone();
    for entry in unstamped["messages"].as_array_mut().unwrap() {
        entry["row"].as_object_mut().unwrap().remove("reply_method");
    }
    let mut scans = Vec::new();
    for page in [raw, unstamped] {
        let port = HistoryPort(page);
        let source = RunnerSource {
            session_id: "broca-reply-method".into(),
            source_key: "runner:broca-reply-method".into(),
            port: &port,
            max_bytes: 64 * 1024,
        };
        let scan = source.scan(json!({"next_ordinal": 1}), 8).await.unwrap();
        assert_eq!(scan.cursor["next_ordinal"], 8);
        assert!(!scan.reset);
        scans.push(scan);
    }
    let results = |scan: &crate::tool_result_diagnostics::Scan| {
        scan.rows
            .iter()
            .map(|row| (row.id.clone(), row.tool.clone(), row.text.clone()))
            .collect::<Vec<_>>()
    };
    let expected = ["g7aa3f6656575ab72.13:0", "g7aa3f6656575ab72.27:0"]
        .map(|id| (id.to_owned(), "work".to_owned(), "worked".to_owned()));
    assert_eq!(results(&scans[0]), expected);
    assert_eq!(results(&scans[1]), expected);
    assert_eq!(scans[0].cursor, scans[1].cursor);
}
