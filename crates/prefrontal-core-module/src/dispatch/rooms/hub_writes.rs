use super::*;
use prefrontal_core::rooms::types::{framed_room_effect_id, RoomEventKind, RoomRsvp, RoomState};
use prefrontal_core_store::room_hub::{
    HubRoomCommand, HubWriteReply, HubWriteState, RoomPostAdmission,
};

pub(super) fn reply(value: HubWriteReply) -> Result<RoomDispatchResult, OpError> {
    Ok(RoomDispatchResult {
        value: to_value(value)?,
        retire_hint: None,
    })
}

fn local_reply(
    store: &SharedStore,
    outcome: &prefrontal_core::rooms::RoomMutationOutcome,
    kind: RoomEventKind,
    send_id: Option<&str>,
) -> Result<RoomDispatchResult, OpError> {
    let event = outcome
        .events
        .iter()
        .find(|event| {
            event.kind == kind
                && (kind != RoomEventKind::Leave
                    || event.body["reason"] == prefrontal_core_store::REMOVED_BY_OPERATOR_REASON)
        })
        .or_else(|| {
            (kind == RoomEventKind::Joined)
                .then(|| {
                    outcome.events.iter().find(|event| {
                        event.kind == RoomEventKind::Enter
                            && event.author.as_member_key()
                                == Some(prefrontal_core_store::operator_identity())
                    })
                })
                .flatten()
        });
    if let Some(event) = event {
        return reply(HubWriteReply::local(event));
    }
    if let Some(send_id) = send_id.filter(|id| !id.is_empty()) {
        if let Some(receipt) = store
            .operator_replayed_room_write(&outcome.snapshot.room.room_id, kind, send_id)
            .map_err(room_err)?
        {
            return reply(receipt);
        }
    }
    Err(store_err(
        "This room write was saved, but its event can't be found, so its receipt can't be rebuilt. Read the room to see its current state.",
    ))
}

fn creating_text(room: &str, event: &str) -> String {
    format!("Room {room} is being created and shared with your other computers (event {event}). Invites and posts you send now go out once it exists.")
}

pub(super) fn render_mutation(
    value: &Value,
    lines: &[String],
    action: &str,
    room_tool_store: Option<&SharedStore>,
) -> Result<String, OpError> {
    if let (Some(state @ ("sending" | "committed" | "rejected")), Some(room), Some(event)) = (
        value["state"].as_str(),
        value["roomId"].as_str(),
        value["eventId"].as_str(),
    ) {
        if state == "sending"
            && matches!(action, "create" | "post")
            && room_tool_store.is_some_and(|store| {
                matches!(
                    store.room_hub_unavailable().as_deref(),
                    Some("unreachable" | "moving")
                )
            })
        {
            return Ok(if action == "create" {
                format!("Room {room} is saved on this computer, but your other computers can't be reached right now (event {event}). It is shared with them when the link is back; nothing to resend.")
            } else {
                format!("Queued: your other computers can't be reached right now, so this post to room {room} (event {event}) goes out when the link is back. Nothing to resend.")
            });
        }
        return Ok(if action == "create" && state == "sending" {
            creating_text(room, event)
        } else if action == "join" && state == "sending" {
            format!("Join sent to room {room} (event {event}); it isn't applied yet. The room is shared between computers, so your seat is added once the hub confirms it. If the room refuses the join, a notice tells you why.")
        } else if action == "leave" && state == "sending" {
            format!("Leave sent to room {room} (event {event}); it isn't applied yet.")
        } else if state == "rejected" {
            format!("Not applied: room {room} rejected this {action}. Read the room to see its current state.")
        } else {
            // A write that later fails to reach the other computers notifies its
            // author, so the reply needs no confirmation detail.
            match action {
                "post" => "Sent.",
                "invite" => "Invited.",
                "join" => "Joined.",
                "leave" => "Left.",
                _ => "Done.",
            }
            .to_string()
        });
    }
    rooms_render::render_mutation(value, lines).map_err(|error| invalid(error.message))
}

pub(super) fn pending_wait(
    store: &SharedStore,
    room: &str,
    caller: &RoomIdentity,
    meeting: bool,
) -> Result<Option<RoomDispatchResult>, OpError> {
    Ok(store.pending_room_create(room, caller, meeting.then_some(RoomKind::Meeting)).map_err(room_err)?.map(|pending| RoomDispatchResult {
        value: json!({"rendered_text": creating_text(room, &pending.event_id), "selected_ids": [], "emitted_effects": []}),
        retire_hint: None,
    }))
}

pub(super) fn require_created(
    operation: Op,
    params: &Value,
    store: &SharedStore,
    caller: &RoomIdentity,
) -> Result<(), OpError> {
    if matches!(
        operation,
        Op::RoomsAck | Op::RoomsMarkRead | Op::RoomsGrantStage
    ) {
        let room = room_id_param(params)?;
        if store
            .pending_room_create(&room, caller, None)
            .map_err(room_err)?
            .is_some()
        {
            return Err(OpError {
                detail: None,
                code: "room_create_pending",
                message: format!(
                    "Room {room} is still being created; retry this in a moment, once it exists."
                ),
                retry_after_ms: Some(250),
            });
        }
    }
    Ok(())
}

pub(super) fn prepare_tool_post(
    store: &SharedStore,
    room_id: &str,
    caller: &RoomIdentity,
    params: &Value,
    route_project_root: Option<&Path>,
    last_route: Option<String>,
) -> Result<Option<i64>, OpError> {
    match store.room_mode(room_id).map_err(room_err)? {
        Some(RoomKind::Meeting) => Ok(store
            .get_room(room_id)
            .map_err(|error| store_err(error.to_string()))?
            .and_then(|snapshot| {
                snapshot
                    .stage
                    .filter(|stage| stage.holder == *caller)
                    .map(|stage| stage.generation)
            })),
        Some(RoomKind::Channel) => {
            // Only load a snapshot for a pending invitation, not for every channel post.
            let Some(member) = store
                .resolve_room_member(room_id, caller)
                .map_err(room_err)?
                .filter(|member| member.rsvp == RoomRsvp::Invited)
            else {
                return Ok(None);
            };
            let should_enter = store
                .get_room(room_id)
                .map_err(room_err)?
                .is_some_and(|snapshot| {
                    snapshot.room.state == RoomState::Active
                        && !snapshot.entered_members.contains(&member.identity)
                });
            if should_enter
                && !store
                    .room_member_has_left(room_id, &member)
                    .map_err(room_err)?
            {
                let mut enter = Map::new();
                nested_caller_params(caller, params, &mut enter);
                enter.insert("roomId".into(), json!(room_id));
                if let Some(id) = params["logicalCallId"].as_str().filter(|id| !id.is_empty()) {
                    // Deduplicate retries while the shared Enter write is still pending.
                    enter.insert(
                        "sendId".into(),
                        json!(framed_room_effect_id("post_enter", &[id])),
                    );
                }
                // Use the same enter operation as room_wait. For shared rooms,
                // the outbox orders this enter ahead of the post on the hub.
                invoke(
                    Op::RoomsEnter,
                    Value::Object(enter),
                    store,
                    route_project_root,
                    last_route,
                )?;
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

pub(super) fn post(
    store: &SharedStore,
    room_id: &str,
    caller: &RoomIdentity,
    last_route: Option<&str>,
    input: &RoomPostInput,
    urgent: bool,
    operator: Option<&prefrontal_core_store::OperatorRoomCaller>,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<RoomDispatchResult, OpError> {
    let caller_agent_id = current_agent_id(store, caller)?;
    refresh_route(store, caller, Some(room_id), last_route)?;
    match store
        .admit_room_post(room_id, caller, input, urgent, operator, verified)
        .map_err(room_mutation_err)?
    {
        RoomPostAdmission::Committed(outcome) => {
            if operator.is_some() && outcome.snapshot.room.mode != RoomKind::Board {
                return local_reply(
                    store,
                    &outcome,
                    RoomEventKind::Post,
                    input.send_id.as_deref(),
                );
            }
            let member =
                resolved_caller_member(&outcome.snapshot, caller, caller_agent_id.as_deref());
            Ok(RoomDispatchResult {
                value: mutation_value(
                    &outcome.snapshot,
                    &outcome.events,
                    outcome.grant.as_ref(),
                    member,
                )?,
                retire_hint: None,
            })
        }
        RoomPostAdmission::Pending { event_id } => reply(HubWriteReply {
            room_id: room_id.into(),
            event_id,
            state: HubWriteState::Sending,
            reason: None,
        }),
        RoomPostAdmission::Echoed(outcome) => reply(outcome),
    }
}

pub(super) fn state(
    store: &SharedStore,
    room_id: &str,
    caller: &RoomIdentity,
    last_route: Option<&str>,
    command: HubRoomCommand,
    run: impl FnOnce() -> prefrontal_core::rooms::store::RoomMutationResult,
) -> Result<RoomDispatchResult, OpError> {
    state_with_request(store, room_id, caller, last_route, command, None, run)
}

pub(super) fn state_with_request(
    store: &SharedStore,
    room_id: &str,
    caller: &RoomIdentity,
    last_route: Option<&str>,
    command: HubRoomCommand,
    send_id: Option<&str>,
    run: impl FnOnce() -> prefrontal_core::rooms::store::RoomMutationResult,
) -> Result<RoomDispatchResult, OpError> {
    if let Some(outcome) = store
        .admit_room_state_with_request(room_id, command.clone(), now_ms() as i64, send_id)
        .map_err(room_err)?
    {
        return reply(outcome);
    }
    let effect = match &command {
        HubRoomCommand::Join {
            input,
            operator: Some(_),
            ..
        } => Some((RoomEventKind::Joined, input.send_id.as_deref())),
        HubRoomCommand::Signal {
            input,
            operator: Some(_),
            ..
        } => Some((RoomEventKind::Signal, input.send_id.as_deref())),
        HubRoomCommand::Remove { .. } => Some((RoomEventKind::Leave, send_id)),
        _ => None,
    };
    let local = if let Some((kind, send_id)) = effect {
        refresh_route(store, caller, Some(room_id), last_route)?;
        run()
            .map_err(room_mutation_err)
            .and_then(|outcome| local_reply(store, &outcome, kind, send_id))
    } else {
        mutating_snapshot(store, room_id, caller, last_route, run)
    };
    // The flip may commit after admission saw local mode. The local writer
    // refuses that race rather than appending a row behind the switched snapshot.
    if local
        .as_ref()
        .err()
        .is_some_and(|error| error.code == "invalid_state")
    {
        if let Some(outcome) = store
            .admit_room_state_with_request(room_id, command, now_ms() as i64, send_id)
            .map_err(room_err)?
        {
            return reply(outcome);
        }
    }
    local
}
