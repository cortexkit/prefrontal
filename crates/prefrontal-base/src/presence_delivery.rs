//! The operator app's lookup of durable push destinations.

use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::op_error::ManagerOpError;

pub const OP: &str = "presence.delivery_get";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    kind: String,
    ids: Vec<String>,
}

pub fn build(store: &AlfonsoCoreStore, params: Value) -> Result<Value, ManagerOpError> {
    let request: Request = serde_json::from_value(params).map_err(|_| {
        ManagerOpError::invalid("Send kind and an ids array containing only strings.")
    })?;
    if !matches!(
        request.kind.as_str(),
        "card" | "ask" | "mention" | "notice" | "notice_summary"
    ) {
        return Err(ManagerOpError::invalid(
            "kind must be card, ask, mention, notice or notice_summary.",
        ));
    }
    if request.ids.len() > 100 {
        return Err(ManagerOpError::invalid(
            "Send no more than 100 ids at a time.",
        ));
    }
    let deliveries = store
        .presence_deliveries(&request.kind, &request.ids)
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
    Ok(json!({"deliveries": deliveries}))
}
