//! Decoding room invitees: the address forms a create or invite accepts, and
//! the per-invitee outcomes attached to the reply.

use super::*;
use crate::agent_registry_ops::ResolvedAgentTarget;
use prefrontal_core::rooms::{RoomInviteeInput, PENDING_ROOM_SEAT_HARNESS};

fn registry_target(store: &SharedStore, value: &Value) -> Result<ResolvedAgentTarget, RefusalCode> {
    decode_registry_address(
        value,
        value.get("agent"),
        value.get("agent_id"),
        |name, workspace| {
            crate::agent_registry_ops::resolve_agent_target_name(store, name, workspace)
                .map_err(registry_refusal)
        },
        |id| {
            crate::agent_registry_ops::resolve_agent_target_id(store, id).map_err(registry_refusal)
        },
        |agent| &agent.agent_id,
    )
}

fn remote_invite_unavailable() -> RefusalCode {
    RefusalCode::RemoteInviteUnavailable {
        message: "This Fonso lives on another computer, and which computer holds it isn't known yet. Try the invite again in a minute.".into(),
    }
}

fn room_invite_target(
    store: &SharedStore,
    value: &Value,
    shared: bool,
) -> Result<crate::agent_registry_ops::AddressedAgent, RefusalCode> {
    let ResolvedAgentTarget {
        agent_id,
        name,
        identity,
    } = registry_target(store, value)?;
    let claim =
        store
            .entorhinal_residence(&agent_id)
            .map_err(|error| RefusalCode::DeliveryError {
                delivery_code: error.to_string(),
            })?;
    let identity = if let Some(claim) = claim
        .as_ref()
        .filter(|claim| claim.status == "held_elsewhere")
    {
        if !shared {
            return Err(RefusalCode::RemoteInviteRequiresSharedRoom {
                message: "This Fonso lives on another computer, and this room is kept on this computer only, so it can't join. Use a room shared across your computers.".into(),
            });
        }
        if claim.epoch <= 0
            || !claim.holder_box.as_deref().is_some_and(|id| {
                prefrontal_core_store::fed_handoff::valid_box(&id.to_ascii_lowercase())
            })
        {
            return Err(remote_invite_unavailable());
        }
        RoomIdentity::new(PENDING_ROOM_SEAT_HARNESS, &agent_id)
    } else {
        if claim.is_some_and(|claim| claim.status != "held_here") {
            return Err(remote_invite_unavailable());
        }
        identity.ok_or_else(remote_invite_unavailable)?
    };
    Ok(crate::agent_registry_ops::AddressedAgent {
        agent_id,
        name,
        identity,
    })
}

pub(super) fn invitee_reference(value: &Value) -> String {
    value.to_string()
}

pub(super) fn invitee_role(value: &Value) -> Result<RoomMemberRole, RefusalCode> {
    match value
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("member")
    {
        "member" => Ok(RoomMemberRole::Member),
        "human" => Ok(RoomMemberRole::Human),
        _ => Err(RefusalCode::ExternalRequired),
    }
}

/// The operator's device may add registry agents to a room, by `agent` name
/// or `agent_id`, and nothing else: a person or an outside session cannot be
/// seated from the phone. Each refused form has its own code so the app can
/// say which one it was.
pub(super) fn refuse_operator_invitee_form(value: &Value) -> Result<(), OpError> {
    if value.get("role").and_then(Value::as_str) == Some("human") {
        return Err(OpError {
            detail: None,
            code: "operator_cannot_invite_human",
            message: "Only agents can be added to a room from the app. A person can't be \
                  invited this way."
                .into(),
            retry_after_ms: None,
        });
    }
    if ["identity", "external", "session_id", "sessionId"]
        .iter()
        .any(|key| value.get(*key).is_some())
    {
        return Err(OpError {
            detail: None,
            code: "operator_cannot_invite_external",
            message: "Only registered agents can be added to a room from the app. Name the \
                  agent, not a session."
                .into(),
            retry_after_ms: None,
        });
    }
    Ok(())
}

/// Turn one agent-first invitee object into the existing room-store input.
/// The legacy `identity` object remains only for already-shipped clients;
/// new session_id fields are deliberately not interpreted as an identity.
pub(super) fn decode_invitee(
    store: &SharedStore,
    value: &Value,
    shared: bool,
) -> Result<(RoomInviteeInput, String), InviteeOutcome> {
    let reference = invitee_reference(value);
    if value.get("identity").is_some() {
        return match serde_json::from_value::<RoomInviteeInput>(value.clone()) {
            Ok(input) if !input.identity.is_pending_seat() => Ok((input, reference)),
            _ => Err(InviteeOutcome::refused(
                reference,
                RefusalCode::ExternalRequired,
            )),
        };
    }
    if value.get("session_id").is_some() || value.get("sessionId").is_some() {
        return Err(InviteeOutcome::refused(
            reference,
            RefusalCode::ExternalRequired,
        ));
    }
    let target = room_invite_target(store, value, shared)
        .map_err(|refusal| InviteeOutcome::refused(reference.clone(), refusal))?;
    let display_name = value
        .get("display_name")
        .or_else(|| value.get("displayName"))
        .and_then(Value::as_str)
        .filter(|name| !name.trim().is_empty())
        .map(str::to_string)
        .or(Some(target.name));
    let role = invitee_role(value)
        .map_err(|refusal| InviteeOutcome::refused(reference.clone(), refusal))?;
    Ok((
        RoomInviteeInput {
            identity: target.identity,
            agent_id: Some(target.agent_id),
            display_name,
            role,
            last_route: None,
        },
        reference,
    ))
}

/// Decode all create invitees before beginning the room transaction. A bad
/// address is a per-invitee refusal, not a reason to strand every valid seat.
pub(super) fn decode_create_input(
    mut params: Value,
    store: &SharedStore,
    caller: &RoomIdentity,
) -> Result<(CreateRoomInput, Vec<InviteeOutcome>), OpError> {
    let shared = params["mode"] != "board";
    let Some(invitees) = params.get_mut("invitees").and_then(Value::as_array_mut) else {
        return decode(params, "rooms.create").map(|input| (input, Vec::new()));
    };
    let mut outcomes = Vec::new();
    let mut decoded = Vec::new();
    let mut seen = HashSet::new();
    for value in invitees.iter() {
        let is_addressed = value.get("identity").is_none();
        match decode_invitee(store, value, shared) {
            Ok((invitee, reference)) => {
                // Preserve legacy duplicate handling in the room store. Only
                // the new addressed forms have per-invitee already-present
                // replies instead of the old transaction-wide error.
                if !is_addressed {
                    decoded.push(invitee);
                    continue;
                }
                let durable_key = invitee.agent_id.clone().expect("resolved registry agent");
                if invitee.identity == *caller || !seen.insert(durable_key) {
                    outcomes.push(InviteeOutcome {
                        reference,
                        seated: SeatingOutcome::AlreadyMember,
                        notice: InviteNoticeOutcome::Skipped,
                    });
                    continue;
                }
                if is_addressed {
                    outcomes.push(InviteeOutcome {
                        reference,
                        seated: SeatingOutcome::Seated,
                        notice: InviteNoticeOutcome::Queued,
                    });
                }
                decoded.push(invitee);
            }
            Err(outcome) => outcomes.push(outcome),
        }
    }
    *invitees = decoded
        .into_iter()
        .map(|invitee| to_value(invitee))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((decode(params, "rooms.create")?, outcomes))
}

pub(super) fn attach_invitee_outcomes(
    value: &mut Value,
    outcomes: &[InviteeOutcome],
    singular: bool,
) -> Result<(), OpError> {
    if outcomes.is_empty() {
        return Ok(());
    }
    let _ = singular;
    value["invitees"] = to_value(outcomes)?;
    Ok(())
}
