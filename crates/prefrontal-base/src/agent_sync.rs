//! Attributes host sessions and registers their bindings with the Entorhinal session registry.

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::{agent_registry::ResidenceHarness, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

pub const OP_FOR_HOST_SESSION: &str = "agent.for_host_session";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HostSessionRequest {
    harness: String,
    session: String,
}

pub fn for_host_session(store: &AlfonsoCoreStore, params: Value) -> Result<Value, ErrorBody> {
    let request: HostSessionRequest = serde_json::from_value(params)
        .map_err(|e| ErrorBody::new("invalid_request", format!("{OP_FOR_HOST_SESSION}: {e}")))?;
    if request.session.trim().is_empty() {
        return Err(ErrorBody::new(
            "invalid_request",
            "session must be non-empty",
        ));
    }
    let harness = match request.harness.as_str() {
        "pi" => ResidenceHarness::Pi,
        "opencode" => ResidenceHarness::OpenCode,
        "broca" => ResidenceHarness::Broca,
        _ => {
            return Err(ErrorBody::new(
                "invalid_request",
                "unsupported host harness",
            ))
        }
    };
    // A worker belongs to a task, not to its parent's agent. Never follow that
    // parent, even if an old residence still names the worker's session.
    let task = store
        .get_task_by_session(&request.session)
        .map_err(|e| ErrorBody::new("store_error", e.to_string()))?;
    let worker =
        task.is_some_and(|task| task.substrate.as_deref() == Some(request.harness.as_str()));
    let agent_id = if worker {
        None
    } else {
        store
            .agent_for_host_session(harness, &request.session)
            .map_err(|e| ErrorBody::new("store_error", e.to_string()))?
    };
    Ok(json!({"agent_id":agent_id}))
}
