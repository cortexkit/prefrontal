use super::{contract_read_reply, parse_envelope, LlmRunnerReadPage, LlmRunnerReadPagePart};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};

fn read_capture(bytes: &[u8]) -> LlmRunnerReadPage {
    let reply: Value = parse_envelope("session.read", bytes).unwrap();
    contract_read_reply(reply).unwrap()
}

#[test]
fn session_read_preserves_routed_tool_calls_and_results() {
    let page = read_capture(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/session_read.reply.json"
    )));
    assert_eq!(page.messages.len(), 4);
    let step = &page.messages[1];
    assert_eq!(step.parts.len(), 9);
    assert!(matches!(
        &step.parts[0],
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
            name, input, call_id: Some(id), started_at: Some(1795937812938), ..
        }) if name == "read" && id == "model-call-1"
            && *input == json!({"path": "notes.txt", "machine": "laptop"})
    ));

    let results = &page.messages[2];
    assert_eq!(results.role, "tool");
    assert_eq!(results.parts.len(), 9);
    assert_eq!(
        results.parts[0],
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
            call_id: Some("model-call-1".into()),
            content: json!({"kind":"text","text":"file contents\nRan on laptop."}),
            is_error: false,
        })
    );
    assert!(matches!(
        &results.parts[2],
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
            call_id: Some(id), content, is_error: true,
        }) if id == "maybe" && content["kind"] == "error" && content["code"] == "outcome_unknown"
    ));
}

#[test]
fn broca_tool_routes_1128_session_read_preserves_answered_remote_error() {
    let page = read_capture(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/session_read_answered_error.reply.json"
    )));
    assert_eq!(page.messages.len(), 4);
    let step = &page.messages[1];
    assert!(matches!(
        &step.parts[0],
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
            name, input, call_id: Some(id), started_at: Some(1795937813232), ..
        }) if name == "read" && id == "answered-error"
            && *input == json!({"path":"notes.txt","machine":"laptop"})
    ));
    let results = &page.messages[2];
    assert_eq!(results.role, "tool");
    assert_eq!(
        results.parts,
        [LlmRunnerReadPagePart::Canonical(
            CanonicalPart::ToolResult {
                call_id: Some("answered-error".into()),
                content: json!({
                    "kind":"error",
                    "code":"permission_denied",
                    "detail":r#"{"path":"notes.txt"}"#,
                    "module":"fed:0123456789abcdef0123456789abcdef:aft",
                    "message":"The target could not read the notes.\n\nRan on laptop."
                }),
                is_error: true,
            }
        )]
    );
}

#[test]
fn session_read_keeps_unsent_call_as_an_error_result() {
    let page = read_capture(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/interrupted_session_read.reply.json"
    )));
    assert_eq!(page.messages.len(), 3);
    let results = &page.messages[2];
    assert_eq!(results.role, "tool");
    assert_eq!(
        results.parts[1],
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
            call_id: Some("unsent-successor".into()),
            content: json!({
                "kind":"error",
                "message":"tool not run: the run was interrupted before this call was dispatched"
            }),
            is_error: true,
        })
    );
}
