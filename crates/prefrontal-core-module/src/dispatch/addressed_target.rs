//! Registry-address decoding shared by the room operations that name a target
//! by agent name, agent id, or both. The caller supplies the name and id
//! resolvers so shared-seat and local grants can resolve against different
//! registries; the conflict rule stays in one place.

use super::*;

pub(super) fn decode_registry_address<T>(
    params: &Value,
    agent: Option<&Value>,
    agent_id: Option<&Value>,
    by_name: impl FnOnce(String, Option<String>) -> Result<T, RefusalCode>,
    by_id: impl FnOnce(&str) -> Result<T, RefusalCode>,
    id_of: impl Fn(&T) -> &str,
) -> Result<T, RefusalCode> {
    let workspace_id = params
        .get("workspace_id")
        .or_else(|| params.get("workspaceId"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_string);
    match (agent, agent_id) {
        (Some(agent), Some(agent_id)) => {
            let agent = agent
                .as_str()
                .filter(|value| !value.trim().is_empty())
                .ok_or(RefusalCode::ExternalRequired)?;
            let agent_id = agent_id
                .as_str()
                .filter(|value| !value.trim().is_empty())
                .ok_or(RefusalCode::ExternalRequired)?;
            let named = by_name(agent.to_string(), workspace_id)?;
            let identified = by_id(agent_id)?;
            if id_of(&named) != id_of(&identified) {
                return Err(RefusalCode::IdentityConflict { message: None });
            }
            Ok(identified)
        }
        (Some(agent), None) => {
            let agent = agent
                .as_str()
                .filter(|value| !value.trim().is_empty())
                .ok_or(RefusalCode::ExternalRequired)?;
            by_name(agent.to_string(), workspace_id)
        }
        (None, Some(agent_id)) => {
            let agent_id = agent_id
                .as_str()
                .filter(|value| !value.trim().is_empty())
                .ok_or(RefusalCode::ExternalRequired)?;
            by_id(agent_id)
        }
        (None, None) => Err(RefusalCode::ExternalRequired),
    }
}
