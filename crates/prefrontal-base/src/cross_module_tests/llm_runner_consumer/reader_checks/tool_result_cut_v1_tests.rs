use crate::broca_resume::broca_latest_tool_result_seq;
use crate::llm_runner_consumer::reader_checks::tool_result_cut_v1_tests::{
    cut_text, read_reply, sample, OVERSIZE,
};
use crate::llm_runner_consumer::{parse_envelope, LlmRunnerReadPagePart};
use crate::sidekick::lanes::reads;
use crate::task_lifecycle::work_delivery_items::build_completion_result_text;
use crate::task_lifecycle::work_launch_items::session_activity_since;
use crate::task_lifecycle::work_prompt_items::prior_generation_has_complete_declaration;
use crate::task_lifecycle::work_recovery_items::worker_executed_tool_call;
use crate::tool_result_diagnostics::{is_json_dump, RunnerSource, ToolResultSource};
use crate::worker_liveness::{stall_watchdog, tool_wait_diagnostics};
use cortexkit_role_llm_runner::display::DisplayPage;
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::completion_gate;
use serde_json::{json, Value};
use std::path::Path;

#[test]
fn worker_completion_delivery_review_sidekick_and_liveness_consume_the_same_rows() {
    for (case, expected_error) in [("cut-on", false), ("cut-off", true)] {
        let page = crate::llm_runner_consumer::contract_read_reply(read_reply(case)).unwrap();
        let LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
            content, is_error, ..
        }) = &page.messages[2].parts[0]
        else {
            panic!("{case}: missing tool result");
        };
        let text = cut_text();
        assert_eq!(
            reads::result_text(content, *is_error),
            (!expected_error).then_some(text.as_str()),
            "{case}"
        );
        assert!(
            reads::from_transcript(Path::new("/synthetic"), &page).is_empty(),
            "{case}: work output is not a source citation"
        );
        assert!(
            reads::refused_paths(Path::new("/synthetic"), &page).is_empty(),
            "{case}: work did not name a path"
        );

        let messages = crate::llm_runner_consumer::read_snapshot_from_page(page).messages;
        let result_only = &messages[2..3];
        assert!(!worker_executed_tool_call(&messages[..2]), "{case}");
        assert!(worker_executed_tool_call(result_only), "{case}");
        assert_eq!(
            broca_latest_tool_result_seq(&messages),
            messages[2].identity(),
            "{case}"
        );
        assert!(
            session_activity_since(result_only, messages[2].created_at),
            "{case}"
        );
        assert_eq!(
            completion_gate::compute_signals(result_only, 0),
            (true, false),
            "{case}"
        );
        let fallback = build_completion_result_text(result_only, 0).unwrap();
        let label = if expected_error {
            "tool error"
        } else {
            "tool output"
        };
        assert!(
            fallback.starts_with(&format!("(completed with {label}: ")),
            "{case}"
        );
        assert_eq!(fallback.contains(OVERSIZE), expected_error, "{case}");
        assert_eq!(
            build_completion_result_text(&messages, 0).as_deref(),
            Some("done"),
            "{case}"
        );
        assert!(
            !prior_generation_has_complete_declaration(&messages, i64::MAX),
            "{case}: tool evidence is not a declaration"
        );
        assert!(
            completion_gate::latest_assistant_error(&messages, 0).is_none(),
            "{case}: a tool outcome is not an assistant failure"
        );

        assert!(
            stall_watchdog::in_flight_tool(&messages[..2]).is_some(),
            "{case}: call before result"
        );
        let through_result = &messages[..3];
        assert!(
            stall_watchdog::in_flight_tool(through_result).is_none(),
            "{case}: the stored result closes its call"
        );
        let (outcome, detail) = tool_wait_diagnostics::transcript_outcome(Some(through_result));
        assert_eq!(outcome, "newest_call_closed_by_later_result", "{case}");
        assert!(
            detail.contains(&format!("result_is_error={expected_error}")),
            "{case}"
        );
    }
}

struct HistoryPort(Value);

#[async_trait::async_trait]
impl crate::runner_head::RunnerHeadPort for HistoryPort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(method, "session.history");
        assert_eq!(params["form"], "display");
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn display_parts_survive_the_history_envelope_and_diagnostics_pairing() {
    for (case, expected_error) in [("cut-on", false), ("cut-off", true)] {
        let part: Value = serde_json::from_slice(&sample(&format!("{case}.display.json"))).unwrap();
        let text = part["content"].as_str().unwrap();
        assert_eq!(
            part["is_error"].as_bool().unwrap_or(false),
            expected_error,
            "{case}"
        );
        if expected_error {
            assert!(text.contains(OVERSIZE), "{case}");
            assert!(part.get("cut").is_none(), "{case}");
        } else {
            assert_eq!(text, cut_text(), "{case}");
            assert_eq!(
                part["cut"],
                json!({"lines_omitted":1, "bytes_omitted":65537})
            );
        }

        // A single display part is not a session.history reply. Put it in a tool
        // row following the call it answers, using the captured read ordinals.
        let read = read_reply(case);
        let rows = read["messages"].as_array().unwrap();
        let call = &rows[1]["message"]["content"][0];
        let history = json!({
            "history_version":read["history_version"], "incarnation":read["incarnation"],
            "messages":[
                {"ordinal":rows[1]["ordinal"], "mid":rows[1]["mid"], "written_at":rows[1]["written_at"],
                 "row":{"role":"assistant", "text":"", "parts":[{
                     "type":"tool_call", "part":rows[1]["part_keys"][0], "name":call["tool_name"],
                     "tool_call_id":call["tool_call_id"], "arguments":call["input"].to_string(),
                     "call_key":rows[1]["tool_calls"][0]["call_key"],
                     "started_at":rows[1]["written_at"], "finished_at":rows[2]["written_at"]
                 }]}},
                {"ordinal":rows[2]["ordinal"], "mid":rows[2]["mid"], "written_at":rows[2]["written_at"],
                 "row":{"role":"tool", "text":"", "parts":[part]}}
            ]
        });
        let bytes = serde_json::to_vec(&json!({"result":history})).unwrap();
        let typed: DisplayPage = parse_envelope("session.history", &bytes)
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        let decoded = serde_json::to_value(&typed.messages[1].row).unwrap();
        assert_eq!(decoded["parts"][0]["type"], "tool_result", "{case}");
        assert_eq!(decoded["parts"][0]["tool_call_id"], "cut-fixture", "{case}");
        assert_eq!(decoded["parts"][0]["content"], text, "{case}");
        assert_eq!(
            decoded["parts"][0]["is_error"].as_bool().unwrap_or(false),
            expected_error,
            "{case}"
        );
        let wire: Value = parse_envelope("session.history", &bytes).unwrap();
        assert_eq!(wire["messages"][1]["row"]["parts"][0], part, "{case}");
        let port = HistoryPort(wire);
        let scan = RunnerSource {
            session_id: case.into(),
            source_key: case.into(),
            port: &port,
            max_bytes: 64 * 1024,
        }
        .scan(json!({"next_ordinal":2}), 8)
        .await
        .unwrap();
        assert_eq!(
            scan.rows.len(),
            1,
            "{case}: the diagnostics did not drop the result"
        );
        assert_eq!(scan.rows[0].tool, "work", "{case}");
        assert_eq!(scan.rows[0].text, text, "{case}");
        assert!(!is_json_dump("work", &scan.rows[0].text), "{case}");
        assert_eq!(scan.cursor["next_ordinal"], 4, "{case}");
        assert_eq!(scan.cursor["calls"], json!({}), "{case}");
    }
}
