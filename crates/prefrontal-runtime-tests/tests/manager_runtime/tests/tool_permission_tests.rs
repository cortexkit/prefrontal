use crate::test_runtime::permission_notices::{fixture, head_stamp, notice, HEAD_ASK};
use serde_json::json;

#[tokio::test]
async fn authority_permission_answer_refuses_unscoped_parent_labels() {
    let (rt, wire) = fixture();
    notice(&rt, HEAD_ASK).await;
    let params = json!({"backgroundTaskId":"acc_example","prompt":"deny","callerHarness":"opencode","callerSession":"ses_head"});
    let refused = rt
        .dispatch_with_scope(None, "manager.prompt", params.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "unauthorized_caller");
    assert!(wire.calls.lock().unwrap().is_empty());
    let stamp = head_stamp("11111111111111111111111111111111", "head-agent");
    assert_eq!(
        rt.dispatch_with_scope(Some(&stamp), "manager.prompt", params)
            .await
            .unwrap(),
        json!({"ok":true})
    );
}
