use super::*;
use base64::Engine;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

fn attachment_args(contents: Vec<String>) -> serde_json::Map<String, Value> {
    serde_json::Map::from_iter([(
        "attachments".to_string(),
        Value::Array(
            contents
                .into_iter()
                .enumerate()
                .map(|(index, content_b64)| {
                    json!({
                        "title": format!("file-{index}"),
                        "mime": "application/octet-stream",
                        "contentB64": content_b64,
                    })
                })
                .collect(),
        ),
    )])
}

#[test]
fn attachment_content_reply_matches_fixture_case_2_from_a_real_row() {
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let path = prefrontal_test_support::scratch_root().join(format!(
        "ask-attachment-wire-{}-{nanos}-{}.sqlite",
        std::process::id(),
        NEXT_DB.fetch_add(1, Ordering::Relaxed),
    ));
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            "ask-attachment-wire",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .record_with_attachments(
            &RecordAskInput {
                request_id: Some("ask_fixture01".into()),
                recipient_kind: AskRecipientKind::User,
                asker_session_id: "ses_fixture".into(),
                task_id: None,
                parent_session_id: None,
                owner_instance_id: None,
                question: "Ship the staged config or hold?".into(),
                context: None,
                why_it_matters: None,
                reversibility: None,
                scope: None,
                material_damage: None,
                refs: None,
                default_decision: None,
                silence_policy: None,
                options: None,
                answer_kind: None,
                urgency: None,
                blocking: Some(false),
                asked_at: Some(1),
            },
            &[AskAttachment {
                title: "staged diff".into(),
                mime: "text/x-diff".into(),
                content_b64: "ZGlmZiAtLWdpdCBhL2Zha2UgYi9mYWtl".into(),
                byte_count: 2048,
            }],
            ASK_ATTACHMENT_TOTAL_BYTES,
        )
        .unwrap();
    // Model the transport's operator stamp for this user-addressed ask.
    let actual = dispatch::dispatch(
        "ask.attachment_content",
        json!({ "requestID": "ask_fixture01", "index": 0, "callerOperatorAuthenticated": true }),
        &store,
        None,
    )
    .unwrap();
    let fixture: Value = serde_json::from_str(include_str!(
        // The store crate's tracked copy, so this compiles in every checkout.
        "../../prefrontal-core-store/tests/fixtures/ask-ux-wire-fixture-v1.json"
    ))
    .unwrap();
    assert_eq!(actual, fixture["cases"][1]["reply"]);
    let _ = std::fs::remove_file(path);
}

#[test]
fn ask_attachment_caps_fail_before_recording() {
    let oversized = base64::engine::general_purpose::STANDARD.encode(vec![0_u8; 300 * 1024]);
    let error = parse_tool_attachments(&attachment_args(vec![oversized])).unwrap_err();
    assert!(error.contains("total limit"));

    let large_single = base64::engine::general_purpose::STANDARD.encode(vec![0_u8; 200 * 1024]);
    assert_eq!(
        parse_tool_attachments(&attachment_args(vec![large_single]))
            .unwrap()
            .inline[0]
            .byte_count,
        200 * 1024
    );
}
