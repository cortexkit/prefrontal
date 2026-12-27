use crate::clock::now_ms;
use crate::op_error::ManagerOpError;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

/// Persist the host-owned attachment ceiling used by `attachment.begin`.
pub fn set_config(store: &AlfonsoCoreStore, params: Value) -> Result<Value, ManagerOpError> {
    let config = params.get("attachments").unwrap_or(&params);
    let object = config
        .as_object()
        .ok_or_else(|| ManagerOpError::invalid("attachments config must be an object"))?;
    for key in object.keys() {
        if key != "max_bytes" {
            return Err(ManagerOpError::invalid(format!(
                "unknown attachments key: {key}"
            )));
        }
    }
    if let Some(max_bytes) = object.get("max_bytes") {
        if max_bytes.as_i64().is_none_or(|value| value <= 0) {
            return Err(ManagerOpError::invalid(
                "attachments.max_bytes must be a positive integer",
            ));
        }
    }
    store
        .save_module_config("attachments", &params.to_string(), now_ms())
        .map_err(ManagerOpError::store)?;
    Ok(json!({ "ok": true }))
}
