use prefrontal_core_store::{agent_purpose::AgentPurposeError, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::op_error::ManagerOpError;

pub const OP: &str = "agent.set_purpose";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    agent_id: String,
    #[serde(deserialize_with = "Option::deserialize")]
    purpose: Option<String>,
}

pub fn set(store: &AlfonsoCoreStore, params: Value) -> Result<Value, ManagerOpError> {
    let request: Request = serde_json::from_value(params)
        .map_err(|error| ManagerOpError::invalid(format!("invalid {OP} request: {error}")))?;
    let purpose = store
        .set_agent_purpose(&request.agent_id, request.purpose.as_deref())
        .map_err(|error| match error {
            AgentPurposeError::Required => ManagerOpError {
                code: "purpose_required",
                message: "A hired Fonso needs a purpose, so it can't be cleared.".into(),
            },
            AgentPurposeError::TooLong => ManagerOpError {
                code: "purpose_too_long",
                message: "A purpose can be at most 500 characters.".into(),
            },
            AgentPurposeError::AgentNotFound => ManagerOpError {
                code: "agent_not_found",
                message: "No live Fonso has this id on this computer.".into(),
            },
            AgentPurposeError::Store(error) => ManagerOpError::store(error),
        })?;
    Ok(json!({"agent_id": request.agent_id, "purpose": purpose}))
}
