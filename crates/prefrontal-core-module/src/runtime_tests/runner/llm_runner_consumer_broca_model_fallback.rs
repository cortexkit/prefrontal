use crate::broca_model_fallback_samples as samples;
use crate::llm_runner_consumer::{
    full_message, parse_envelope, read_page_from_wire_value, read_snapshot_from_wire_value,
};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

#[test]
fn broca_model_fallback_canonical_pages_and_full_messages() {
    for name in samples::READS {
        let mut projections = Vec::new();
        let mut full = Vec::new();
        for version in ["before", "after"] {
            let body = samples::body(version, name);
            let page = read_page_from_wire_value(body.clone()).unwrap();
            let snapshot = read_snapshot_from_wire_value(body).unwrap();
            assert_eq!(page.messages.len(), 4, "{version}/{name}");
            let projection = samples::messages(&snapshot.messages);
            let texts: Vec<_> = snapshot
                .messages
                .iter()
                .map(|m| {
                    m.parts
                        .iter()
                        .filter_map(|p| match p {
                            CanonicalPart::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(
                texts,
                vec![
                    vec!["answer"],
                    vec!["claude-opus-4-8 is only text here."],
                    vec!["answer"],
                    vec!["The fallback answer."]
                ]
            );
            samples::assert_text_only(&projection);
            projections.push(projection);
            let replies: Vec<_> = (1..=4)
                .map(|ordinal| full_message::message_page(&page.messages, ordinal).unwrap())
                .collect();
            assert_eq!(
                replies[3]["messages"][0]["parts"],
                json!([{"type":"text","text":"The fallback answer."}])
            );
            for reply in &replies {
                samples::assert_text_only(reply);
            }
            full.push(replies);
        }
        assert_eq!(projections[0], projections[1], "{name}");
        assert_eq!(full[0], full[1], "{name}");
    }
}

#[test]
fn broca_model_fallback_transcript_page() {
    for name in samples::READS {
        let mut parts = Vec::new();
        for version in ["before", "after"] {
            let page = read_page_from_wire_value(samples::body(version, name)).unwrap();
            let mapped = crate::manager_runtime::runner_transcript_page(page);
            let messages = mapped["messages"].as_array().unwrap();
            assert_eq!(messages.len(), 4);
            let message_parts: Vec<_> = messages.iter().map(|m| m["parts"].clone()).collect();
            assert_eq!(
                message_parts[3],
                json!([{"type":"text","text":"The fallback answer."}])
            );
            samples::assert_text_only(&json!(message_parts));
            parts.push(message_parts);
        }
        assert_eq!(parts[0], parts[1], "{name}");
    }
}

#[test]
fn broca_model_fallback_display_history_raw_relay() {
    let mut texts = Vec::new();
    for version in ["before", "after"] {
        let body = samples::body(version, "session-history.json");
        let encoded = serde_json::to_vec(&json!({"result": body})).unwrap();
        let history: Value = parse_envelope("session.history", &encoded).unwrap();
        let rows = history["messages"].as_array().unwrap();
        assert_eq!(rows.len(), 4);
        let quoted: Vec<_> = rows.iter().map(|row| row["row"]["text"].clone()).collect();
        assert_eq!(
            quoted,
            vec![
                json!("answer"),
                json!("claude-opus-4-8 is only text here."),
                json!("answer"),
                json!("The fallback answer.")
            ]
        );
        samples::assert_text_only(&json!(quoted));
        if version == "after" {
            assert_eq!(
                rows[3]["row"]["model_fallback"],
                json!({"requested":"stub/m", "answered":"stub/claude-opus-4-8"})
            );
        }
        texts.push(quoted);
    }
    assert_eq!(texts[0], texts[1]);
}

#[tokio::test]
async fn broca_model_fallback_complete_message_reads() {
    for name in samples::READS {
        let mut outputs = Vec::new();
        for version in ["before", "after"] {
            let body = samples::body(version, name);
            let consumer =
                crate::runtime_tests::runner::llm_runner_consumer::transcript_claim_consumer_for_test(Arc::new(move |_| body.clone()));
            let root = Path::new("/synthetic");
            let page = consumer.read_page(root, "sample", None, 200).await.unwrap();
            let snapshot = consumer.read_snapshot(root, "sample").await.unwrap();
            let complete = consumer.read(root, "sample").await.unwrap();
            assert_eq!(page.messages.len(), 4);
            assert_eq!(
                samples::messages(&snapshot.messages),
                samples::messages(&complete)
            );
            let output = samples::messages(&complete);
            samples::assert_text_only(&output);
            outputs.push(output);
        }
        assert_eq!(outputs[0], outputs[1], "{name}");
    }
}
