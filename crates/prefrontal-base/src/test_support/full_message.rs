use serde_json::{json, Value};

pub async fn rendered(page: Value, ordinal: u64, offset: usize) -> String {
    let result = crate::work_view_render::render_show_with_transcript(
        &json!({"value":{"item":{"id":"wi_x"},"executions":[{"sessionId":"worker"}]},"transcript_message":ordinal,"offset":offset,"now_ms":0}),
        |_| { let page = page.clone(); async move { Ok(page) } },
    ).await.unwrap();
    result["rendered_text"].as_str().unwrap().to_string()
}

pub async fn assert_unavailable_rendered(page: Value, ordinal: u64) {
    let reason = page["fullContentUnavailable"].as_str().unwrap().to_string();
    let text = rendered(page, ordinal, 0).await;
    assert!(
        text.starts_with(&format!("full content unavailable: {reason};")),
        "{text}"
    );
}
