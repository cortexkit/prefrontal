//! Seat-aware stage-grant decoding. A shared grant carries the seat address
//! that every replica can apply; local grants retain the current-residence
//! lookup for rotated members.

use super::*;

/// A shared grant carries the seat address that every replica can apply.
/// Local grants retain the current-residence lookup for rotated members.
pub(super) fn decode_grant_input(
    mut params: Value,
    store: &SharedStore,
    room_id: &str,
) -> Result<(GrantStageInput, Option<String>), OpError> {
    let uses_addressed_target = [
        "target_agent",
        "target_agent_id",
        "target_external",
        "target_session_id",
    ]
    .iter()
    .any(|key| params.get(*key).is_some());
    if !uses_addressed_target {
        return Ok((decode(params, "rooms.grant_stage")?, None));
    }
    let shared = store.room_uses_hub(room_id).map_err(room_err)?;
    let resolve_seat = |agent_id: &str| {
        let member = store
            .room_member_by_agent_id(room_id, agent_id)
            .map_err(|error| RefusalCode::DeliveryError {
                delivery_code: error.to_string(),
            })?
            .ok_or(RefusalCode::UnknownRecipient { message: None })?;
        Ok(crate::agent_registry_ops::AddressedAgent {
            agent_id: agent_id.into(),
            name: member.display_name.unwrap_or_else(|| agent_id.into()),
            identity: member.identity,
        })
    };
    if params
        .get("target_session_id")
        .and_then(Value::as_str)
        .is_some_and(|value| !value.trim().is_empty())
    {
        if params.get("target_agent").is_some()
            || params.get("target_agent_id").is_some()
            || params.get("target_external").is_some()
        {
            return Err(invalid(
                "target_session_id cannot be combined with another target",
            ));
        }
        // Session-id addressing is retired; callers name the registry target.
        return Err(invalid(
            "target_session_id is retired; use target_agent, target_agent_id, or target_external.",
        ));
    }
    let mut address = params.clone();
    if let Some(value) = params.get("target_agent") {
        address["agent"] = value.clone();
    }
    if let Some(value) = params.get("target_agent_id") {
        address["agent_id"] = value.clone();
    }
    if let Some(value) = params.get("target_external") {
        address["external"] = value.clone();
    }
    let decoded = if shared {
        decode_addressed_target_with(
            store,
            &address,
            ("agent", "agent_id", Some("external")),
            |name, workspace| {
                let agent =
                    crate::agent_registry_ops::resolve_agent_target_name(store, name, workspace)
                        .map_err(registry_refusal)?;
                resolve_seat(&agent.agent_id)
            },
            resolve_seat,
        )
    } else {
        decode_addressed_target(store, &address, "agent", "agent_id", Some("external"))
    };
    let target =
        decoded.map_err(|refusal| invalid(format!("stage target refused: {:?}", refusal)))?;
    let identity = target.identity().ok_or_else(|| {
        invalid(format!(
            "stage target refused: {}",
            target.no_session_message()
        ))
    })?;
    params["target"] = to_value(identity)?;
    Ok((decode(params, "rooms.grant_stage")?, None))
}
