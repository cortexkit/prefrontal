use crate::llm_runner_consumer::full_message::*;
use crate::test_support::full_message::rendered;
use serde_json::{json, Value};
use std::path::Path;

pub async fn assert_full_paging(page: Value, ordinal: u64, input: &Value, output: &str) {
    use crate::tool_result_pages::{fits, MAX_MODEL_VISIBLE_BYTES};

    let expected = format!("T: bash\ninput: {input}\noutput: {output}");
    let total = expected.chars().count();
    let mut offset = 0;
    let mut recovered = String::new();
    while offset < total {
        let text = rendered(page.clone(), ordinal, offset).await;
        assert!(fits(&text, MAX_MODEL_VISIBLE_BYTES));
        let (header, content) = text.split_once('\n').unwrap();
        let (chunk, continuation) = content
            .rsplit_once("\ncontinue with ")
            .map_or((content, None), |(chunk, next)| (chunk, Some(next)));
        let end = offset + chunk.chars().count();
        assert!(end > offset && end <= total);
        assert_eq!(
            header,
            format!("[{ordinal}] assistant · characters {offset}-{end} of {total}")
        );
        if end < total {
            assert_eq!(continuation.unwrap(), format!("transcript_message={ordinal}, offset={end}: work(action=\"show\", id=\"wi_x\", transcript_message={ordinal}, offset={end})"));
        } else {
            assert!(offset > 0, "oversized text did not paginate");
            assert!(continuation.is_none());
        }
        recovered.push_str(chunk);
        offset = end;
    }
    assert_eq!(recovered, expected);
}

#[cfg(test)]
#[tokio::test]
async fn broca_exact_message_reads_arguments_and_matching_results_across_capped_pages() {
    let input = json!({"command":format!("{}INPUT-END", "é".repeat(49_000))});
    let output = format!("{}OUTPUT-END", "o".repeat(4096));
    let source_input = input.clone();
    let source_output = output.clone();
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = requests.clone();
    let consumer = crate::test_support::runner::transcript_claim_consumer_for_test(
        std::sync::Arc::new(move |params| {
            captured.lock().unwrap().push(params.clone());
            assert_eq!(params["max_bytes"], 2 * 1024 * 1024);
            match params["from_ordinal"].as_u64().unwrap() {
                203 => {
                    json!({"history_version":1,"incarnation":"full-message-record","lineage_state":{}, "messages":[{"ordinal":203,"mid":"m203","message":{"role":"assistant","content":[{"type":"tool_call","tool_name":"bash","tool_call_id":"call","input":source_input}]}}],"next_from_ordinal":204})
                }
                204 => {
                    json!({"history_version":1,"incarnation":"full-message-record","lineage_state":{}, "messages":[{"ordinal":204,"mid":"m204","message":{"role":"tool","content":[{"type":"tool_result","tool_call_id":"unrelated","output":"WRONG RESULT"},{"type":"tool_result","tool_call_id":"call","output":source_output}]}}]})
                }
                other => panic!("unexpected source ordinal {other}"),
            }
        }),
    );
    let page = broca_message(&consumer, Path::new("/work/repo"), "worker", 203)
        .await
        .unwrap();
    assert_eq!(requests.lock().unwrap().len(), 2);
    assert!(page.get("fullContentUnavailable").is_none());
    assert_full_paging(page, 203, &input, &output).await;
}

#[cfg(test)]
#[tokio::test]
async fn missing_tool_result_is_explicit_not_an_honest_looking_full_message() {
    let message = crate::llm_runner_consumer::read_page_from_wire_value(json!({"history_version":1,"incarnation":"full-message-record","lineage_state":{},"messages":[{"ordinal":187,"mid":"m187","message":{"role":"assistant","content":[{"type":"tool_call","tool_name":"bash","input":{"command":"missing"}}]}}]})).unwrap();
    let page = message_page(&message.messages, 187).unwrap();
    let text = rendered(page, 187, 0).await;
    assert!(text.contains("full content unavailable: matching tool result not retained or not yet recorded for bash; showing the summary"), "{text}");
}
