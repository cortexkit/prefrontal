use serde_json::Value;

macro_rules! body {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/thalamus-output-limit-v1/",
            $name
        ))
    };
}

pub const RUN_ID: &str = "run_b2540148fa70a6d42bf39392";
pub const SESSION_READ: &[u8] = body!("session-read.json");
pub const TOOL_CALLS: &[u8] = body!("run-tool-calls.json");
pub const RUN_RESULTS: [(&str, &[u8]); 2] = [
    ("output_limit", body!("run-result-output-limit.json")),
    ("tool_loop", body!("run-result-tool-loop.json")),
];

pub fn answer(bytes: &[u8]) -> Value {
    crate::llm_runner_consumer::parse_envelope("Thalamus sample", bytes).unwrap()
}

pub async fn run_result(bytes: &[u8]) -> crate::llm_runner_consumer::LlmRunnerRunResult {
    crate::llm_runner_consumer::broca_service_tier_tests::consumer(bytes)
        .run_result(std::path::Path::new("/synthetic"), "sample", RUN_ID)
        .await
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm_runner_consumer::{
        read_page_from_wire_value, read_snapshot_from_wire_value, LlmRunnerLineageRunState,
    };
    use prefrontal_core::manager::canonical::CanonicalPart;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    #[test]
    fn thalamus_output_limit_sample_checksums() {
        let sums = body!("SHA256SUMS");
        let manifest = std::str::from_utf8(sums).unwrap();
        let samples = [
            ("run-result-output-limit.json", RUN_RESULTS[0].1),
            ("run-result-tool-loop.json", RUN_RESULTS[1].1),
            ("run-tool-calls.json", TOOL_CALLS),
            ("session-read.json", SESSION_READ),
        ];
        assert_eq!(manifest.lines().count(), samples.len());
        for (file, bytes) in samples {
            assert!(
                manifest.lines().any(|line| {
                    let mut fields = line.split_whitespace();
                    fields.next() == Some(&format!("{:x}", Sha256::digest(bytes)))
                        && fields.next() == Some(file)
                }),
                "{file}"
            );
        }
    }

    #[tokio::test]
    async fn thalamus_run_result_reader_preserves_permanent_endings() {
        for (code, bytes) in RUN_RESULTS {
            let result = run_result(bytes).await;
            assert_eq!(result.run_id, RUN_ID);
            assert_eq!(result.state, LlmRunnerLineageRunState::Error);
            assert_eq!(
                result.finish_member,
                (code == "output_limit").then(|| json!("length"))
            );
            let error = result.error.unwrap();
            assert_eq!(error["provider_code"], code);
            assert_eq!(error["class"], "permanent");
            assert!(result.final_message.is_none());
        }
    }

    #[tokio::test]
    async fn thalamus_run_result_enriches_terminal_status_missing_its_error() {
        use crate::llm_runner_consumer::service_items::llm_oneshot_status_outcome;
        use crate::test_support::runner::ScriptedBroca;
        use std::{path::Path, sync::Arc};

        let root = Path::new("/synthetic");
        let scope =
            subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
        let page = read_snapshot_from_wire_value(answer(SESSION_READ)).unwrap();
        for (code, bytes) in RUN_RESULTS {
            let wire = ScriptedBroca::new(Arc::new(move |_, request| {
                Box::pin(async move {
                    assert_eq!(request["params"]["run_id"], RUN_ID);
                    Ok(match request["method"].as_str().unwrap() {
                        "run.status" => json!({"run_id":RUN_ID,"state":"error"}),
                        "run.result" => answer(bytes),
                        method => panic!("unexpected reader call {method}"),
                    })
                })
            }));
            let consumer = wire.consumer();
            let unscoped = consumer
                .status_snapshot(root, "sample", Some(RUN_ID))
                .await
                .unwrap();
            let scoped = consumer
                .status_snapshot_in(root, "sample", Some(RUN_ID), Some(&scope))
                .await
                .unwrap();
            for status in [unscoped, scoped] {
                assert_eq!(status.error.as_ref(), answer(bytes).get("error"));
                let failure = llm_oneshot_status_outcome("test", &page, &status)
                    .unwrap()
                    .unwrap_err();
                assert_eq!(failure.code, code);
            }
        }
    }

    #[test]
    fn thalamus_session_transcript_counts_only_the_dispatched_tool() {
        let snapshot = read_snapshot_from_wire_value(answer(SESSION_READ)).unwrap();
        let calls: Vec<_> = snapshot
            .messages
            .iter()
            .flat_map(|message| &message.parts)
            .filter_map(|part| match part {
                CanonicalPart::ToolCall { call_id, .. } => call_id.as_deref(),
                _ => None,
            })
            .collect();
        assert_eq!(calls, ["call-2"]);
    }

    #[test]
    fn thalamus_session_transcript_displays_undispatched_calls_without_results() {
        use crate::llm_runner_consumer::{
            full_message::message_page, service_items::runner_transcript_page,
        };

        let page = read_page_from_wire_value(answer(SESSION_READ)).unwrap();
        let mut user_text_count = 0;
        let mut dispatched_count = 0;
        let mut diagnostic_count = 0;
        let transcript = runner_transcript_page(page.clone());
        for entry in transcript["messages"].as_array().unwrap() {
            for shown in entry["parts"].as_array().unwrap() {
                if shown["type"] == "text" {
                    assert_eq!(entry["ordinal"], 1);
                    assert_eq!(shown["text"], "hello");
                    assert!(entry.get("toolCalls").is_none());
                    user_text_count += 1;
                } else if shown["outcome"] == "not_executed" {
                    assert_eq!(shown["type"], "tool");
                    assert_eq!(shown["reason"], "arguments_incomplete");
                    assert!(shown.get("outputBytes").is_none());
                    assert!(entry.get("toolCalls").is_none());
                    assert_eq!(entry["blockSummaries"], json!([]));
                    diagnostic_count += 1;
                } else {
                    assert_eq!(shown["type"], "tool");
                    assert_eq!(entry["ordinal"], 4);
                    assert_eq!(shown["tool"], "bash");
                    assert_eq!(shown["arguments"], r#"{"command":"true"}"#);
                    assert!(shown["outputBytes"].as_u64().is_some_and(|n| n > 0));
                    assert_eq!(entry["toolCalls"].as_array().unwrap().len(), 1);
                    dispatched_count += 1;
                }
            }
        }
        assert_eq!(user_text_count, 1);
        assert_eq!(dispatched_count, 1);
        assert_eq!(diagnostic_count, 5);
        let incomplete = message_page(&page.messages, 2).unwrap();
        assert_eq!(
            incomplete["messages"][0]["parts"][0]["outcome"],
            "not_executed"
        );
        assert!(incomplete.get("fullContentUnavailable").is_none());
        let completed = message_page(&page.messages, 4).unwrap();
        let parts = completed["messages"][0]["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0]["content"], "ok");
        assert_eq!(parts[0]["isError"], false);
    }
}
