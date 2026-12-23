use super::{from_transcript, key, refused_paths, successful_calls, SourceRead};
use crate::llm_runner_consumer::read_page_from_wire_value;
use crate::thalamus_output_limit_samples::{answer, SESSION_READ};
use serde_json::{json, Value};
use std::path::Path;

const OPENCODE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/thalamus-tool-reads-v1/opencode2.json"
));
const CLAUDE_CODE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/thalamus-tool-reads-v1/claude-code.json"
));
const PI: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/thalamus-tool-reads-v1/pi.json"
));

#[test]
fn opencode2_completed_tool_part_credits_its_returned_lines() {
    assert_source_lines(OPENCODE);
}

#[test]
fn claude_code_paired_tool_result_credits_its_returned_lines() {
    assert_source_lines(CLAUDE_CODE);
}

#[test]
fn pi_paired_tool_result_credits_its_returned_lines() {
    assert_source_lines(PI);
}

#[test]
fn thalamus_output_limit_session_read_credits_only_the_dispatched_call() {
    let page = read_page_from_wire_value(answer(SESSION_READ)).unwrap();
    assert_eq!(
        successful_calls(&page),
        [("bash", &json!({"command":"true"}), "ok")]
    );
    assert_eq!(super::paired_calls(&page.messages).len(), 1);
    assert!(from_transcript(Path::new("/checkout"), &page).is_empty());
}

fn assert_source_lines(capture: &str) {
    let page = read_page_from_wire_value(serde_json::from_str(capture).unwrap()).unwrap();
    let root = Path::new("/checkout");
    let text = "167: pub struct SearchRequest {\n168:     pub query: String,\n169: }";
    // Each page also contains a failed read of missing.rs. It supplies no
    // successful result, even on hosts that record the error as text.
    assert_eq!(
        successful_calls(&page),
        [(
            "read",
            &json!({"path":"src/search.rs","startLine":167,"endLine":169}),
            text
        )]
    );
    assert_eq!(
        from_transcript(root, &page),
        [SourceRead {
            path: key(root, "src/search.rs"),
            ranges: vec![(167, 167), (168, 168), (169, 169)],
            revision: None,
            text: text.into(),
        }]
    );
}

#[test]
fn opencode2_non_completed_tool_parts_do_not_credit_lines() {
    for status in [
        json!("pending"),
        json!("running"),
        json!("error"),
        Value::Null,
    ] {
        let mut page: Value = serde_json::from_str(OPENCODE).unwrap();
        let state = &mut page["messages"][1]["message"]["content"][0]["state"];
        assert_eq!(state["status"], "completed");
        state["status"] = status.clone();
        let page = read_page_from_wire_value(page).unwrap();
        assert!(
            from_transcript(Path::new("/checkout"), &page).is_empty(),
            "{status}"
        );
    }
}

#[test]
fn opencode2_refusals_come_only_from_error_parts() {
    let scratch = prefrontal_test_support::ScratchDir::new("opencode-read-refusal");
    let mut page: Value = serde_json::from_str(OPENCODE).unwrap();
    // In-checkout relative paths do not produce a hint. Give both the captured
    // success and error absolute inputs, then check that only the error counts.
    for message in page["messages"].as_array_mut().unwrap() {
        let Some(parts) = message
            .pointer_mut("/message/content")
            .and_then(Value::as_array_mut)
        else {
            continue;
        };
        for part in parts.iter_mut().filter(|part| part["type"] == "tool") {
            let path = part["state"]["input"]["path"].as_str().unwrap();
            part["state"]["input"]["path"] = json!(scratch.join(path));
        }
    }
    let page = read_page_from_wire_value(page).unwrap();
    assert_eq!(
        refused_paths(&scratch.join("checkout"), &page),
        [scratch.join("missing.rs")]
    );
}
