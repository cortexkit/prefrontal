use crate::op_error::ManagerOpError;
use prefrontal_core_store::{session_scope::SessionScopeKind, AlfonsoCoreStore};
use serde_json::{json, Value};

pub const OP: &str = "scope.describe_agent";

pub async fn describe_agent(
    store: &AlfonsoCoreStore,
    params: Value,
) -> Result<Value, ManagerOpError> {
    let agent_id = params
        .get("agent_id")
        .and_then(Value::as_str)
        .filter(|agent_id| !agent_id.trim().is_empty())
        .ok_or_else(|| ManagerOpError {
            code: "invalid_params",
            message: "scope.describe_agent takes agent_id, the id of the head whose scope to read."
                .into(),
        })?;
    let row = store
        .session_scope_for_agent(agent_id)
        .map_err(|error| ManagerOpError {
            code: "store_error",
            message: format!("Core couldn't read this head's stored scope: {error}. Retry; if it repeats, core's store needs a look."),
        })?
        .filter(|row| row.kind == SessionScopeKind::Head && row.removed_at.is_none())
        .ok_or_else(|| ManagerOpError {
            code: "not_found",
            message: "This agent has no live head scope in core: it isn't a head, or its scope has ended.".into(),
        })?;
    let owner = super::current_scope_owner().ok_or_else(|| ManagerOpError {
        code: "scope_describe_unavailable",
        message: "Core's scope owner isn't running yet, so it can't ask the daemon. Retry in a few seconds.".into(),
    })?;
    let live = owner
        .scope_metadata(row.scope_ref.clone())
        .await
        .map_err(|error| ManagerOpError {
            code: "scope_describe_failed",
            message: format!("The daemon didn't answer core's scope.describe: {error}. Nothing was changed; retry."),
        })?;
    Ok(json!({
        "agent_id": agent_id,
        "scope_ref": row.scope_ref,
        "stored_epoch": row.scope_epoch,
        "live": live,
    }))
}
