use super::{full_message, parse_envelope, service_items, CanonicalPart, OP_SESSION_READ};
use crate::test_support::runner::transcript_claim_consumer_for_test;
use serde_json::{json, Value};
use std::{path::Path, sync::Arc};

pub const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/broca-reader-checks/tool-result-cut-v1"
);
pub const NOTICE: &str = "[The runner cut this result: 1 more lines (65537 bytes) were left out.]";
pub const OVERSIZE: &str = "tool_result_too_large";

pub fn sample(name: &str) -> Vec<u8> {
    std::fs::read(Path::new(ROOT).join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

pub fn read_reply(case: &str) -> Value {
    parse_envelope(OP_SESSION_READ, &sample(&format!("{case}.entries.json"))).unwrap()
}

pub fn cut_text() -> String {
    format!("{}{NOTICE}", "\n".repeat(2000))
}

#[test]
fn sample_integrity() {
    use sha2::{Digest, Sha256};

    let manifest = sample("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "6e89be33b717b968df324fdf96c5ed91a00a73c28ac8c156be7df93b63db37e9"
    );
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(sample(name))),
            digest,
            "{name}"
        );
    }
}

#[tokio::test]
async fn raw_pages_keep_results_in_canonical_complete_and_exact_reads() {
    let root = Path::new("/synthetic");
    for (case, expected_error) in [("cut-on", false), ("cut-off", true)] {
        let body = read_reply(case);
        let output = body["messages"][2]["message"]["content"][0]["output"].clone();
        if expected_error {
            assert_eq!(output["kind"], "error");
            assert_eq!(output["code"], OVERSIZE);
        } else {
            assert_eq!(output, json!({"kind":"text", "text":cut_text()}));
        }
        let runner = transcript_claim_consumer_for_test(Arc::new(move |_| body.clone()));
        let (messages, gap) = runner.read_with_diagnostics(root, case).await.unwrap();
        assert_eq!(gap, None, "{case}");
        assert_eq!(
            runner.read_snapshot(root, case).await.unwrap().messages,
            messages,
            "{case}"
        );
        assert_eq!(
            messages
                .iter()
                .map(|message| message.role.as_str())
                .collect::<Vec<_>>(),
            ["user", "assistant", "tool", "assistant"],
            "{case}"
        );
        let expected = CanonicalPart::ToolResult {
            call_id: Some("cut-fixture".into()),
            content: output.clone(),
            is_error: expected_error,
        };
        assert_eq!(messages[2].parts, vec![expected.clone()], "{case}");
        assert!(
            messages.iter().all(|message| message.error.is_none()),
            "{case}"
        );

        let page = runner.read_page(root, case, None, 10).await.unwrap();
        assert_eq!(page.messages[2].parts, vec![expected.into()], "{case}");
        let text = if expected_error {
            output.to_string()
        } else {
            cut_text()
        };
        for ordinal in [2, 3] {
            let reply = full_message::broca_message(&runner, root, case, ordinal)
                .await
                .unwrap();
            let part = &reply["messages"][0]["parts"][0];
            assert_eq!(part["content"], text, "{case}, ordinal {ordinal}");
            assert_eq!(part["isError"], expected_error, "{case}, ordinal {ordinal}");
            assert!(reply.get("fullContentUnavailable").is_none(), "{case}");
        }
        let query = if expected_error { OVERSIZE } else { NOTICE };
        let matches = service_items::runner_transcript_matches(page.clone(), query, 10);
        assert_eq!(matches["messages"].as_array().unwrap().len(), 1, "{case}");
        assert_eq!(matches["messages"][0]["ordinal"], 3, "{case}");
        assert_eq!(
            matches["messages"][0]["matchingToolResultBytes"],
            text.len(),
            "{case}"
        );
        let transcript = service_items::runner_transcript_page(page);
        let chip = &transcript["messages"][1]["parts"][0];
        assert_eq!(chip["outputBytes"], text.len(), "{case}");
        assert_eq!(
            chip["isError"].as_bool().unwrap_or(false),
            expected_error,
            "{case}"
        );
    }
}

#[test]
fn provider_error_code_sibling_does_not_decide_whether_the_cut_is_an_error() {
    let mut body = read_reply("cut-on");
    let part = &mut body["messages"][2]["message"]["content"][0];
    // The pinned cut is successful. Exercise the extra sibling separately, with
    // and without the real error flag, while leaving the stored output alone.
    part["provider_error_code"] = json!("permission_denied");
    for is_error in [false, true] {
        body["messages"][2]["message"]["content"][0]["is_error"] = json!(is_error);
        let page = super::contract_read_reply(body.clone()).unwrap();
        assert_eq!(page.messages.len(), 4);
        assert_eq!(
            page.messages[2].parts,
            vec![CanonicalPart::ToolResult {
                call_id: Some("cut-fixture".into()),
                content: json!({"kind":"text", "text":cut_text()}),
                is_error,
            }
            .into()]
        );
    }
}

#[test]
fn compaction_samples_keep_string_output_and_the_terminal_status() {
    // Prefrontal does not call the compaction route. Pin this shape without
    // treating the bare page as a session.read or session.history reply.
    for (case, status) in [("cut-on", "completed"), ("cut-off", "error")] {
        let page: Value =
            serde_json::from_slice(&sample(&format!("{case}.session-entries.json"))).unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 4, "{case}");
        let part = &entries[1]["parts"][0];
        assert_eq!(part["kind"], "tool", "{case}");
        assert_eq!(part["call_id"], "cut-fixture", "{case}");
        assert_eq!(part["status"], status, "{case}");
        assert!(part.get("cut").is_none(), "{case}");
        let display: Value =
            serde_json::from_slice(&sample(&format!("{case}.display.json"))).unwrap();
        let output = part["output"].as_str().unwrap();
        assert_eq!(output, display["content"].as_str().unwrap(), "{case}");
        assert_eq!(part["output_bytes"], output.len(), "{case}");
        assert_eq!(entries[3]["parts"][0]["text"], "done", "{case}");
    }
}
