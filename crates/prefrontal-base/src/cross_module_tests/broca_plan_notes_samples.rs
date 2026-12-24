use crate::broca_plan_notes_samples::{envelope, READ_AFTER_NOTES};
use serde_json::Value;

#[tokio::test]
async fn broca_plan_notes_transcript_readers() {
    use crate::llm_runner_consumer::{full_message, RawCallTransport};
    use prefrontal_core::manager::canonical::CanonicalPart;
    use std::{path::Path, sync::Arc};
    use subc_client_rs::{CallError, CallOptions};
    use subc_protocol::{BindIdentity, RouteTarget};

    struct CapturedRead;
    impl RawCallTransport for CapturedRead {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                match request["method"].as_str().unwrap() {
                    "role.describe" => {
                        Ok(crate::test_support::runner::NO_DISPLAY_FACTS_DESCRIBE.to_vec())
                    }
                    "session.read" => Ok(envelope(READ_AFTER_NOTES)),
                    method => panic!("unexpected request {method}"),
                }
            })
        }
    }

    // The pinned sample README quotes the system note; the baseline captures do not contain it.
    const SYSTEM_NOTE: &str = "Answer as a reviewer from now on.";
    let consumer =
        crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedRead));
    let root = Path::new("/synthetic");
    let page = consumer.read_page(root, "sample", None, 100).await.unwrap();
    assert_eq!(page.messages.len(), 7);
    let call = &page.messages[4];
    let result = &page.messages[5];
    assert_eq!(call.role, "assistant");
    assert!(
        matches!(&call.parts[..], [crate::llm_runner_consumer::LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { name, call_id: Some(id), .. })] if name == "read" && id == "c1")
    );
    assert_eq!(result.role, "tool");
    assert_eq!(result.tool_call_ids.get(&0).map(String::as_str), Some("c1"));
    assert!(
        matches!(&result.parts[..], [crate::llm_runner_consumer::LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult { content, is_error: true, .. })] if *content == serde_json::json!({"kind":"error", "message":"Tool \"read\" is no longer available. Do not call it."}))
    );
    let full = full_message::message_page(&page.messages, call.ordinal).unwrap();
    let part = &full["messages"][0]["parts"][0];
    assert_eq!(part["tool"], "read");
    assert_eq!(part["isError"], true);
    assert_eq!(
        serde_json::from_str::<Value>(part["content"].as_str().unwrap()).unwrap(),
        serde_json::json!({"kind":"error", "message":"Tool \"read\" is no longer available. Do not call it."})
    );
    assert!(crate::sidekick::lanes::reads::from_transcript(root, &page).is_empty());
    let snapshot = consumer.read_snapshot(root, "sample").await.unwrap();
    let transcript = consumer.read(root, "sample").await.unwrap();
    for messages in [&snapshot.messages, &transcript] {
        assert_eq!(messages.len(), 7);
        assert!(messages
            .iter()
            .filter(|m| m.role == "user" || m.role == "assistant")
            .all(|m| !format!("{:?}", m.parts).contains(SYSTEM_NOTE)));
        assert!(
            matches!(&messages[4].parts[..], [CanonicalPart::ToolCall { name, call_id: Some(id), .. }] if name == "read" && id == "c1")
        );
        assert!(
            matches!(&messages[5].parts[..], [CanonicalPart::ToolResult { content, is_error: true, .. }] if content["message"] == "Tool \"read\" is no longer available. Do not call it.")
        );
        assert!(crate::worker_liveness::stall_watchdog::in_flight_tool(messages).is_none());
    }
}
