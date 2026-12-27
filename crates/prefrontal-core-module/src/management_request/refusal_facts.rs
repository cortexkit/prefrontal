use serde_json::{json, Value};
use subc_protocol::ErrorBody;

pub(crate) fn fonso_state(mut error: ErrorBody, agent: &str) -> ErrorBody {
    if matches!(
        error.code.as_str(),
        "agent_held_elsewhere" | "agent_moving" | "agent_archived" | "hire_in_progress"
    ) {
        let detail = error.detail.get_or_insert_with(|| json!({}));
        if let Some(detail) = detail.as_object_mut() {
            detail.insert("fonso".into(), json!({"id": agent}));
            if let Some(holder) = detail.get("holder").and_then(Value::as_str) {
                detail.insert("on".into(), json!({"id": holder}));
            }
        }
    }
    error
}
