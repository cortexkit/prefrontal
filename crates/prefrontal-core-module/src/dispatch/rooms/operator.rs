use super::*;
use prefrontal_core_store::{OperatorRoomCaller, OperatorRoomMutationAction};

fn refusal(code: &'static str, message: impl Into<String>) -> OpError {
    OpError {
        detail: None,
        code,
        message: message.into(),
        retry_after_ms: None,
    }
}

fn reply(envelope: Value) -> Result<RoomDispatchResult, OpError> {
    if let Some(error) = envelope.get("error") {
        // The JSON envelope owns its strings; OpError uses the shared, static
        // protocol vocabulary instead of retaining a borrowed receipt value.
        let codes = [
            "not_found",
            "already_exists",
            "forbidden",
            "invalid_state",
            "terminal",
            "unknown_member",
            "payload_too_large",
            "rate_limited",
            "driver_cap_exceeded",
            "quarantined",
            "invalid_request",
            "validation",
            "storage_error",
            "wrong_kind",
            "join_policy_denied",
            "title_empty",
            "title_too_long",
            "operator_cannot_invite_human",
            "operator_cannot_invite_external",
            "name_unknown",
            "name_ambiguous",
            "unknown_recipient",
            "identity_conflict",
            "agent_disposed",
            "agent_unknown",
            "delivery_error",
            "external_harness_unsupported",
            "external_required",
            "invalid_role",
            "remote_invite_requires_shared_room",
            "remote_invite_unavailable",
        ];
        let code = codes
            .into_iter()
            .find(|code| Some(*code) == error["code"].as_str())
            .unwrap_or("storage_error");
        return Err(OpError {
            detail: error
                .get("detail")
                .filter(|detail| !detail.is_null())
                .cloned(),
            code,
            message: error["message"]
                .as_str()
                .unwrap_or("The room operation was refused.")
                .into(),
            retry_after_ms: error["retryAfterMs"].as_i64(),
        });
    }
    Ok(RoomDispatchResult {
        value: envelope["reply"].clone(),
        retire_hint: None,
    })
}

fn registry_invitee(
    store: &SharedStore,
    value: &Value,
    shared: bool,
) -> Result<prefrontal_core::rooms::types::RoomInviteeInput, OpError> {
    refuse_operator_invitee_form(value)?;
    let (mut invitee, _) = decode_invitee(store, value, shared).map_err(|outcome| {
        let invitee = value;
        let value = serde_json::to_value(outcome).expect("invitee outcome serializes");
        let refused = &value["seated"]["refusal"];
        let message = match refused["code"].as_str() {
            Some("agent_unknown" | "name_unknown" | "external_required") => "Only registry agents can be invited, by agent name or agent id.",
            Some("identity_conflict") => "The name and the id name different Fonsos. Send one of them.",
            Some("delivery_error") if refused["delivery_code"] == "residence_unavailable" => {
                "This Fonso has no running chat right now, so it can't be seated. Start it and invite it again."
            }
            Some("delivery_error") => "Where this Fonso runs couldn't be read just now. Try the invite again in a minute.",
            _ => refused["message"].as_str().unwrap_or(
                "This Fonso couldn't be invited with that address. Invite it by name or id.",
            ),
        };
        let mut envelope = json!({"error": {"code": refused["code"], "message": message}});
        if refused["delivery_code"] == "residence_unavailable" {
            envelope["error"]["detail"] = json!({"delivery_code": "residence_unavailable"});
        }
        if matches!(refused["code"].as_str(), Some("remote_invite_requires_shared_room" | "remote_invite_unavailable" | "delivery_error")) {
            if let Some(id) = invitee["agent_id"].as_str() {
                envelope["error"]["detail"]["fonso"] = json!({"id": id});
            }
        }
        reply(envelope).unwrap_err()
    })?;
    if invitee.agent_id.is_none() {
        return Err(refusal(
            "unknown_recipient",
            "Only registry agents can be invited, by agent name or agent id.",
        ));
    }
    // An operator invite always seats a registry agent, never another human or a
    // second chair, even if the app sends a role in its invitee object.
    invitee.role = RoomMemberRole::Member;
    Ok(invitee)
}

/// Refusal for `rooms.remove` from anything but the operator's own device route.
const REMOVE_OPERATOR_ROUTE_REFUSAL: &str =
    "Only the user's paired device can remove a member from a room.";

/// Decode the member a phone removal names. Only a registry agent, by
/// `agent` name or `agent_id`, can be removed. A form naming the operator's
/// own room identity becomes an identity target so the store gives its
/// self-removal refusal; every other form (a person, an outside session) is
/// refused here.
fn decode_removal_target(
    store: &SharedStore,
    params: &Value,
) -> Result<prefrontal_core_store::RoomMemberTarget, OpError> {
    use prefrontal_core_store::RoomMemberTarget;
    let member = params
        .get("member")
        .filter(|member| member.is_object())
        .ok_or_else(|| invalid("missing member"))?;
    let person = || OpError {
        detail: Some(json!({"who": "person"})),
        code: "forbidden",
        message: prefrontal_core_store::REMOVE_PERSON_REFUSAL.into(),
        retry_after_ms: None,
    };
    let text = |value: Option<&Value>| {
        value
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    for key in ["identity", "external"] {
        if let Some(identity) = member.get(key) {
            let named = RoomIdentity::new(
                text(identity.get("harness")).unwrap_or_default(),
                text(
                    identity
                        .get("sessionId")
                        .or_else(|| identity.get("session_id")),
                )
                .unwrap_or_default(),
            );
            if named == prefrontal_core_store::operator_identity() {
                return Ok(RoomMemberTarget::Identity(named));
            }
            return Err(person());
        }
    }
    if member.get("role").and_then(Value::as_str) == Some("human")
        || member.get("session_id").is_some()
        || member.get("sessionId").is_some()
    {
        return Err(person());
    }
    let agent_id = text(member.get("agent_id").or_else(|| member.get("agentId")));
    let by_name = match text(member.get("agent")) {
        Some(name) => {
            let workspace_id = text(
                member
                    .get("workspace_id")
                    .or_else(|| member.get("workspaceId")),
            );
            Some(
                crate::agent_registry_ops::resolve_agent_target_name(store, name, workspace_id)
                    .map_err(|error| OpError {
                        detail: None,
                        code: error.code,
                        message: error.message,
                        retry_after_ms: None,
                    })?
                    .agent_id,
            )
        }
        None => None,
    };
    match (by_name, agent_id) {
        (Some(by_name), Some(agent_id)) if by_name != agent_id => Err(OpError {
            detail: None,
            code: "identity_conflict",
            message: "agent and agent_id name different agents".into(),
            retry_after_ms: None,
        }),
        (Some(agent_id), _) | (None, Some(agent_id)) => Ok(RoomMemberTarget::AgentId(agent_id)),
        (None, None) => Err(person()),
    }
}

pub(super) fn remove(
    params: &Value,
    store: &SharedStore,
    caller: &RoomIdentity,
    last_route: Option<&str>,
    operator: Option<&OperatorRoomCaller>,
) -> Result<RoomDispatchResult, OpError> {
    let Some(operator) = operator else {
        return Err(OpError {
            detail: None,
            code: "forbidden",
            message: REMOVE_OPERATOR_ROUTE_REFUSAL.into(),
            retry_after_ms: None,
        });
    };
    let room_id = room_id_param(params)?;
    let target = decode_removal_target(store, params)?;
    let input = prefrontal_core_store::RemoveRoomMemberInput {
        target,
        send_id: params
            .get("sendId")
            .and_then(Value::as_str)
            .map(str::to_string),
        now: None,
    };
    hub_writes::state_with_request(
        store,
        &room_id,
        caller,
        last_route,
        HubRoomCommand::Remove {
            target: input.target.clone(),
            operator: operator.clone(),
        },
        input.send_id.as_deref(),
        || store.remove_member_with_operator(&room_id, &input, operator),
    )
    .map_err(|mut error| {
        if error.code == "unknown_member" {
            if let prefrontal_core_store::RoomMemberTarget::AgentId(id) = &input.target {
                let detail = error.detail.get_or_insert_with(|| json!({}));
                detail["fonso"] = json!({"id": id});
            }
        }
        error
    })
}

pub(super) fn repair_or_dismiss(
    dismiss: bool,
    params: Value,
    store: &SharedStore,
    operator: Option<&OperatorRoomCaller>,
) -> Result<RoomDispatchResult, OpError> {
    if operator.is_none() {
        let message = if dismiss {
            crate::rooms_admission::DISMISS_REJECTED_OPERATOR_ONLY
        } else {
            crate::rooms_admission::REPAIR_OPERATOR_ONLY
        };
        return Err(refusal("operator_route_required", message));
    }
    if dismiss {
        return dismiss_rejected(&params, store);
    }
    let room_id = room_id_param(&params)?;
    let now = prefrontal_base::bus::time::now_ms();
    let disposition = store
        .hub_room_repair(&room_id, now)
        .map_err(|error| refusal(error.code, error.message))?;
    Ok(RoomDispatchResult {
        value: json!({"roomId": room_id, "outcome": disposition}),
        retire_hint: None,
    })
}

fn dismiss_rejected(params: &Value, store: &SharedStore) -> Result<RoomDispatchResult, OpError> {
    let id = |key: &str| {
        params[key]
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                refusal(
                    "invalid_params",
                    crate::rooms_admission::DISMISS_REJECTED_INVALID_PARAMS,
                )
            })
    };
    let dismissed = store
        .dismiss_operator_room_rejection(id("roomId")?, id("sendId")?)
        .map_err(room_err)?;
    Ok(RoomDispatchResult {
        value: json!({"dismissed": dismissed}),
        retire_hint: None,
    })
}

pub(super) fn dispatch(
    op: Op,
    mut params: Value,
    store: &SharedStore,
    operator: &OperatorRoomCaller,
    last_route: Option<&str>,
) -> Result<RoomDispatchResult, OpError> {
    let operation = op.row().name.trim_start_matches("rooms.");
    let send_id = match params.get("sendId") {
        None => None,
        Some(Value::String(id)) if !id.trim().is_empty() => Some(id.clone()),
        _ => {
            return Err(refusal(
                "invalid_request",
                "The room operation was refused.",
            ))
        }
    };
    let shared = if op == Op::RoomsCreate {
        params.get("mode").and_then(Value::as_str) != Some("board")
    } else if let Ok(room) = room_id_param(&params) {
        store.room_uses_hub(&room).map_err(room_err)?
    } else {
        false
    };
    if let Some(id) = send_id.as_deref() {
        if let Some(stored) = store
            .operator_room_reply(operation, id)
            .map_err(|e| store_err(e.to_string()))?
        {
            return reply(stored);
        }
    }
    let result = (|| {
        let room_id;
        let create;
        let invite;
        let adjourn;
        let action = match op {
            Op::RoomsCreate => {
                let title = params
                    .get("title")
                    .and_then(Value::as_str)
                    .ok_or_else(|| refusal("invalid_request", "The room operation was refused."))?
                    .trim()
                    .to_string();
                if title.is_empty() {
                    return Err(refusal("title_empty", "A room title can't be empty."));
                }
                const MOST_TITLE_CHARS: usize = 120;
                if title.chars().count() > MOST_TITLE_CHARS {
                    return Err(OpError {
                        detail: Some(json!({"most": MOST_TITLE_CHARS})),
                        ..refusal(
                            "title_too_long",
                            "A room title can have at most 120 characters.",
                        )
                    });
                }
                params["title"] = json!(title);
                if params.get("mode").is_none() {
                    params["mode"] = json!("channel");
                }
                if let Some(value) = params.get("join_policy").cloned() {
                    params["joinPolicy"] = value;
                }
                let mut decoded = Vec::new();
                let mut seen = HashSet::new();
                if let Some(values) = params.get("invitees") {
                    for value in values.as_array().ok_or_else(|| {
                        refusal("invalid_request", "The room operation was refused.")
                    })? {
                        let invitee = registry_invitee(store, value, shared)?;
                        if seen.insert(invitee.agent_id.clone()) {
                            decoded.push(to_value(invitee)?);
                        }
                    }
                }
                params["invitees"] = json!(decoded);
                for key in [
                    "roomId",
                    "room_id",
                    "chairAgentId",
                    "chair_agent_id",
                    "chairDisplayName",
                    "chair_display_name",
                    "chairLastRoute",
                    "chair_last_route",
                    "createdBy",
                    "created_by",
                ] {
                    params
                        .as_object_mut()
                        .expect("admitted object params")
                        .remove(key);
                }
                create = {
                    let mut input: CreateRoomInput = decode(params.clone(), "rooms.create")?;
                    input.now = None;
                    input.chair_agent_id = None;
                    input.chair_display_name = Some(operator.display_name.clone());
                    input.chair_last_route = last_route.map(str::to_string);
                    input
                };
                OperatorRoomMutationAction::Create(&create)
            }
            Op::RoomsInvite => {
                room_id = room_id_param(&params)?;
                let value = params
                    .get("invitee")
                    .ok_or_else(|| refusal("invalid_request", "The room operation was refused."))?;
                // The retry fingerprint uses the resolved invitee. A stale
                // address can be refused here while the original rejection
                // is still visible to the sender in the room's pending list.
                let invitee = registry_invitee(store, value, shared)?;
                invite = if send_id.is_none() {
                    // Older apps can use requestID instead of sendId.
                    params["invitee"] = to_value(invitee)?;
                    let mut input: InviteRoomInput = decode(params.clone(), "rooms.invite")?;
                    input.now = None;
                    input
                } else {
                    InviteRoomInput {
                        invitee,
                        request_id: None,
                        now: None,
                    }
                };
                OperatorRoomMutationAction::Invite(&room_id, &invite)
            }
            Op::RoomsLeave => {
                room_id = room_id_param(&params)?;
                OperatorRoomMutationAction::Leave(&room_id)
            }
            Op::RoomsAdjourn => {
                room_id = room_id_param(&params)?;
                adjourn = decode(params.clone(), "rooms.adjourn")?;
                OperatorRoomMutationAction::Adjourn(&room_id, &adjourn)
            }
            _ => unreachable!(),
        };
        store
            .mutate_operator_room(action, send_id.as_deref(), operator)
            .map_err(|e| store_err(e.to_string()))
    })();
    let envelope = match result {
        Ok(envelope) => envelope,
        Err(error) if shared && op != Op::RoomsCreate => return Err(error),
        Err(error) => {
            let mut envelope = json!({"error": {"code": error.code, "message": error.message, "retryAfterMs": error.retry_after_ms}});
            if let Some(detail) = error.detail {
                envelope["error"]["detail"] = detail;
            }
            store
                .remember_operator_room_refusal(operation, send_id.as_deref(), envelope)
                .map_err(|e| store_err(e.to_string()))?
        }
    };
    reply(envelope)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rooms_operator_receipt_reply_preserves_message_and_default() {
        let error = reply(
            json!({"error": {"code": "join_policy_denied", "message": "The original refusal."}}),
        )
        .unwrap_err();
        assert_eq!(error.code, "join_policy_denied");
        assert_eq!(error.message, "The original refusal.");
        let error = reply(json!({"error": {"code": "join_policy_denied"}})).unwrap_err();
        assert_eq!(error.message, "The room operation was refused.");
    }
}
