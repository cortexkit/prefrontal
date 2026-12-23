use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::{json, Value};

use super::visibility::sanitize_field;

pub const READ: &str = "awaited_work.approvals";
pub const WATCH: &str = "awaited_work.approvals_watch";
pub const OPERATOR_REQUIRED: &str = "operator_carrier_required";

pub fn handles(method: &str) -> bool {
    matches!(method, READ | WATCH)
}

pub fn rows(store: &AlfonsoCoreStore) -> Result<Vec<Value>, CoreStoreError> {
    Ok(store
        .awaited_work_approvals()?
        .into_iter()
        .map(|approval| {
            let from = match approval.worker {
                Some(worker) => {
                    let mut from = json!({"kind":"worker", "taskId":worker.task_id});
                    if let Some(id) = worker.work_item_id {
                        from["workItemId"] = json!(id);
                    }
                    from
                }
                None => json!({"kind":"head"}),
            };
            let mut row = json!({
                "job":{"module":approval.module, "key":approval.key},
                "label":sanitize_field(&approval.label),
                "cardId":approval.card_id,
                "agentId":approval.agent_id,
                "from":from,
                "openedAtMs":approval.opened_at_ms,
            });
            if let Some((harness, session)) = approval.chat {
                row["chat"] = json!({"harness":harness, "session":session});
            }
            row
        })
        .collect())
}
