use super::*;
use crate::management_request::store::StoreContext;
use crate::operations::Op;
use prefrontal_core_store::bus_outbox::{with_room_announce_context, RoomAnnounceContext};
mod hub_writes;
mod invitees;
mod recent_list;
use invitees::*;
mod auto_rsvp;
mod operator;
pub(crate) mod room_ids;
mod stage_grant;
mod wait_reads;
use prefrontal_core_store::room_hub::{HubRoomCommand, RoomPostAdmission};
pub(crate) use room_ids::canonical_room_id;
use stage_grant::decode_grant_input;

fn room_err(e: RoomStoreError) -> OpError {
    OpError {
        detail: e.detail,
        code: e.code.as_str(),
        message: e.message,
        retry_after_ms: e.retry_after_ms,
    }
}

/// Events a failed mutation still committed (driver transitions, a
/// quarantine cancel) were announced in their own transaction, so the
/// error carries no delivery of its own.
fn room_mutation_err(e: prefrontal_core::rooms::store::RoomMutationError) -> OpError {
    room_err(e.error)
}

fn string_alias(params: &Value, keys: &[&str]) -> Result<String, OpError> {
    for key in keys {
        if let Some(value) = params
            .get(*key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            return Ok(value.to_string());
        }
    }
    Err(invalid(format!("missing string param '{}'", keys[0])))
}

fn room_id_param(params: &Value) -> Result<String, OpError> {
    string_alias(params, &["roomId", "room_id"])
}

fn unknown_keys<'a>(op: Op, params: &'a Value) -> Vec<&'a str> {
    let Some(op_keys) = op.row().room_params else {
        return Vec::new();
    };
    let common_keys = [
        "harness",
        "sessionId",
        "sessionID",
        "session_id",
        "callerDirectory",
        "callerOperatorAuthenticated",
        "callerOperatorDevice",
    ];
    params
        .as_object()
        .into_iter()
        .flatten()
        .map(|(key, _)| key.as_str())
        .filter(|key| !common_keys.contains(key) && !op_keys.contains(key))
        .collect()
}

fn log_unknown_keys(op: Op, params: &Value) {
    let keys = unknown_keys(op, params);
    if !keys.is_empty() {
        tracing::debug!(
            operation = op
                .row()
                .name
                .strip_prefix("rooms.")
                .unwrap_or(op.row().name),
            unknown_keys = keys.len(),
            "rooms decoder ignored unknown parameters"
        );
    }
}

fn caller(params: &Value) -> Result<RoomIdentity, OpError> {
    if params["callerOperatorAuthenticated"] == true {
        return Ok(prefrontal_core_store::operator_identity());
    }
    let caller = RoomIdentity::new(
        string_alias(params, &["harness"])?,
        string_alias(params, &["sessionId", "sessionID", "session_id", "session"])?,
    );
    if caller == prefrontal_core_store::operator_identity() {
        return Err(OpError {
            detail: None,
            code: "unknown_member",
            message: "the operator member requires an attested operator route".into(),
            retry_after_ms: None,
        });
    }
    if caller.is_pending_seat() {
        return Err(OpError { detail: None, code: "unknown_member",
        message: "This Fonso is invited but not seated yet: its own computer seats it when that computer applies the invite. Until then it can't post, acknowledge or take the stage."
            .into(),
        retry_after_ms: None, });
    }
    Ok(caller)
}

fn caller_directory(params: &Value, _route_project_root: Option<&Path>) -> Result<String, OpError> {
    string_param(params, "callerDirectory")
}

fn normalize_last_route(last_route: Option<String>, caller_directory: &str) -> Option<String> {
    let route = last_route?;
    let Ok(mut value) = serde_json::from_str::<Value>(&route) else {
        return Some(route);
    };
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "callerDirectory".to_string(),
            Value::String(caller_directory.to_string()),
        );
        Some(value.to_string())
    } else {
        Some(route)
    }
}

fn current_agent_id(
    store: &SharedStore,
    identity: &RoomIdentity,
) -> Result<Option<String>, OpError> {
    store
        .find_live_agent_id_by_residence_session(&identity.harness, &identity.session_id)
        .map_err(|error| store_err(error.to_string()))
}

fn resolved_caller_member<'a>(
    snapshot: &'a RoomSnapshot,
    caller: &RoomIdentity,
    caller_agent_id: Option<&str>,
) -> Option<&'a RoomMemberRecord> {
    if let Some(agent_id) = caller_agent_id {
        if let Some(member) = snapshot
            .members
            .iter()
            .find(|member| member.agent_id.as_deref() == Some(agent_id))
        {
            return Some(member);
        }
    }
    snapshot
        .members
        .iter()
        .find(|member| member.agent_id.is_none() && member.identity == *caller)
}

fn refresh_route(
    store: &SharedStore,
    caller: &RoomIdentity,
    room_id: Option<&str>,
    last_route: Option<&str>,
) -> Result<(), OpError> {
    if let Some(last_route) = last_route {
        store
            .refresh_room_member_route(caller, room_id, last_route, now_ms())
            .map_err(room_err)?;
    }
    Ok(())
}

fn snapshot_value(
    snapshot: &RoomSnapshot,
    caller_member: Option<&RoomMemberRecord>,
) -> Result<Value, OpError> {
    let board = snapshot
        .board
        .iter()
        .map(|(identity, cell)| {
            Ok(json!({
                "identity": to_value(identity)?,
                "cell": to_value(cell)?,
            }))
        })
        .collect::<Result<Vec<_>, OpError>>()?;
    let open_poll = match &snapshot.open_poll {
        Some(open) => {
            let votes = open
                .votes
                .iter()
                .map(|(member, option)| {
                    Ok(json!({
                        "member": to_value(member)?,
                        "option": option,
                    }))
                })
                .collect::<Result<Vec<_>, OpError>>()?;
            json!({
                "pollId": open.poll_id,
                "question": open.question,
                "options": open.options,
                "openedSeq": open.opened_seq,
                "votes": votes,
            })
        }
        None => Value::Null,
    };
    let mut value = json!({
        "room": to_value(&snapshot.room)?,
        "members": to_value(&snapshot.members)?,
        "enteredMembers": to_value(&snapshot.entered_members)?,
        "headSeq": snapshot.head_seq,
        "board": board,
        "stage": to_value(&snapshot.stage)?,
        "leaseGeneration": snapshot.lease_generation,
        "openPoll": open_poll,
        "raiseQueue": to_value(&snapshot.raise_queue)?,
        "minutes": to_value(&snapshot.minutes)?,
        "unservedAtAdjourn": to_value(&snapshot.unserved_at_adjourn)?,
    });
    if let Some(caller_member) = caller_member {
        value["callerMember"] = to_value(caller_member)?;
    }
    Ok(value)
}

use read_wire::{mutation_value, read_event_value, read_value};
pub(crate) mod read_wire;

fn committed_ack_cursor(out: &RoomDispatchResult, caller: &RoomIdentity) -> i64 {
    if let Some(cursor) = out.value["snapshot"]["callerMember"]["ackCursor"].as_i64() {
        return cursor;
    }
    out.value["snapshot"]["members"]
        .as_array()
        .and_then(|members| {
            members.iter().find(|member| {
                member["identity"]["harness"].as_str() == Some(caller.harness.as_str())
                    && member["identity"]["sessionId"].as_str() == Some(caller.session_id.as_str())
            })
        })
        .and_then(|member| member["ackCursor"].as_i64())
        .unwrap_or(0)
}

fn mutating_snapshot(
    store: &SharedStore,
    room_id: &str,
    caller: &RoomIdentity,
    last_route: Option<&str>,
    run: impl FnOnce() -> prefrontal_core::rooms::store::RoomMutationResult,
) -> Result<RoomDispatchResult, OpError> {
    let caller_agent_id = current_agent_id(store, caller)?;
    refresh_route(store, caller, Some(room_id), last_route)?;
    let outcome = run().map_err(room_mutation_err)?;
    let snapshot = outcome.snapshot;
    let events = outcome.events;
    let grant = outcome.grant;
    let caller_member = resolved_caller_member(&snapshot, caller, caller_agent_id.as_deref());
    Ok(RoomDispatchResult {
        value: mutation_value(&snapshot, &events, grant.as_ref(), caller_member)?,
        retire_hint: None,
    })
}

// Unit tests can invoke room dispatch without runtime configuration.
#[cfg(test)]
pub fn dispatch(
    op: Op,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    last_route: Option<String>,
) -> Result<RoomDispatchResult, OpError> {
    invoke(op, params, store, route_project_root, last_route)
}

/// Refusal for a meeting action from a head whose persona doesn't select
/// the meetings tool group.
pub(crate) const MEETINGS_NOT_SELECTED: &str =
    "Meetings aren't available to this Fonso: its persona doesn't include the meetings tool group.";

fn tool_error(message: impl Into<String>) -> RoomDispatchResult {
    RoomDispatchResult {
        value: json!({ "rendered_text": format!("Error: {}", message.into()) }),
        retire_hint: None,
    }
}

/// Nested room operations act as the caller `caller()` already resolved for
/// the tool call, written in the one spelling the nested decoder reads.
/// Copying the raw request keys instead dropped a caller whose session
/// arrived as `sessionID`, `session_id` or `session`, and the nested
/// operation then refused with a missing session.
fn nested_caller_params(caller: &RoomIdentity, source: &Value, target: &mut Map<String, Value>) {
    target.insert("harness".to_string(), json!(caller.harness));
    target.insert("sessionId".to_string(), json!(caller.session_id));
    if let Some(value) = source.get("callerDirectory") {
        target.insert("callerDirectory".to_string(), value.clone());
    }
}

fn floored(value: Option<&Value>) -> Option<i64> {
    value.and_then(|value| {
        value
            .as_i64()
            .or_else(|| value.as_f64().map(|number| number.floor() as i64))
    })
}

fn encoded_resource_id(prefix: &str, call_id: Option<&str>) -> Option<String> {
    let call_id = call_id.map(str::trim).filter(|value| !value.is_empty())?;
    let mut encoded = String::new();
    for byte in call_id.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
            )
        {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    Some(format!("{prefix}_{encoded}"))
}

const ROOM_ACTIONS: &str = "create, invite, join, post, leave, adjourn, list";
const MEETING_ACTIONS: &str = "create, signal, poll_open, poll_vote, poll_close, grant_stage, release_stage, agenda_advance, adjourn";

fn tool_parameters(tool: &str, action: &str) -> Option<&'static str> {
    match (tool, action) {
        ("room", "create") => Some("title, invitees"),
        ("room", "invite") => Some("room_id, invitees"),
        ("room", "join" | "leave" | "adjourn") => Some("room_id"),
        ("room", "post") => Some("room_id, text, reply_to_seq, urgent, attest"),
        ("room", "list") => Some("all"),
        ("meeting", "create") => {
            Some("title, chair_display_name, invitees, agenda, min_quorum, start_policy, deadlines")
        }
        ("meeting", "signal") => Some("room_id, kind, note"),
        ("meeting", "poll_open") => Some("room_id, question, options, poll_id"),
        ("meeting", "poll_vote") => Some("room_id, poll_id, option"),
        ("meeting", "poll_close") => Some("room_id, poll_id"),
        ("meeting", "grant_stage") => {
            Some("room_id, target_agent, target_agent_id, target_external")
        }
        ("meeting", "release_stage") => Some("room_id, reason"),
        ("meeting", "agenda_advance") => Some("room_id, item"),
        ("meeting", "adjourn") => Some("room_id, minutes"),
        _ => None,
    }
}

fn tool_dispatch(
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    last_route: Option<String>,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<RoomDispatchResult, OpError> {
    let tool_caller = caller(&params)?;
    let input = params
        .get("input")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("rooms.tool requires input"))?;
    let action = input
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("rooms.tool requires input.action"))?;
    // An old bundle has no discriminator. Infer only its meeting actions;
    // its ordinary create and channel calls remain usable with meetings off.
    let explicit_tool = params.get("tool").and_then(Value::as_str);
    let tool = explicit_tool.unwrap_or_else(|| match action {
        "poll_open" | "poll_vote" | "poll_close" | "grant_stage" | "release_stage"
        | "agenda_advance" => "meeting",
        "signal"
            if matches!(
                input.get("kind").and_then(Value::as_str),
                Some("REQUEST_STAGE" | "RAISE_WITHDRAW")
            ) =>
        {
            "meeting"
        }
        "create" if input.get("mode").and_then(Value::as_str) == Some("meeting") => "meeting",
        _ => "room",
    });
    if !matches!(tool, "room" | "meeting") {
        return Ok(tool_error(format!("unknown room tool {tool}.")));
    }
    let meetings = params.get("meetings").and_then(Value::as_bool) == Some(true);
    if tool == "meeting" && !meetings {
        return Ok(tool_error(MEETINGS_NOT_SELECTED));
    }
    let Some(parameters) = tool_parameters(tool, action) else {
        let actions = if tool == "meeting" {
            MEETING_ACTIONS
        } else {
            ROOM_ACTIONS
        };
        return Ok(tool_error(format!(
            "unknown {tool} action {action}. Actions: {actions}."
        )));
    };
    if let Some(key) = input.keys().find(|key| {
        matches!(
            key.as_str(),
            "join_policy" | "joinPolicy" | "member_cap" | "memberCap"
        ) || (explicit_tool.is_some()
            && key.as_str() != "action"
            && !parameters
                .split(", ")
                .any(|allowed| allowed == key.as_str()))
    }) {
        return Ok(tool_error(format!(
            "{tool} does not take {key}. {action} takes: {parameters}"
        )));
    }
    if matches!(action, "create" | "invite") {
        let allowed = "agent, agent_id, display_name, role";
        let invitees = input.get("invitees").and_then(Value::as_array);
        let legacy_invitee = (explicit_tool.is_none() && action == "invite" && invitees.is_none())
            .then(|| input.get("invitee"))
            .flatten();
        if let Some(key) = invitees
            .into_iter()
            .flatten()
            .chain(legacy_invitee)
            .filter_map(Value::as_object)
            .flat_map(|item| item.keys())
            .find(|key| !allowed.split(", ").any(|field| field == key.as_str()))
        {
            return Ok(tool_error(format!(
                "{tool} invitees item does not take {key}. An item takes: {allowed}"
            )));
        }
    }
    if tool == "meeting"
        && action == "signal"
        && input
            .get("kind")
            .is_some_and(|kind| !matches!(kind.as_str(), Some("REQUEST_STAGE" | "RAISE_WITHDRAW")))
    {
        return Ok(tool_error(
            "meeting signal kind takes: REQUEST_STAGE, RAISE_WITHDRAW.",
        ));
    }
    if action != "create" && action != "list" {
        if let Some(room_id) = input.get("room_id").and_then(Value::as_str) {
            if let Some(mode) = store
                .room_mode(&canonical_room_id(room_id))
                .map_err(room_err)?
            {
                if tool == "meeting" && mode != RoomKind::Meeting {
                    return Ok(tool_error(format!(
                        "meeting {action} requires a meeting room."
                    )));
                }
                if tool == "room" && mode == RoomKind::Meeting {
                    if !meetings {
                        return Ok(tool_error(MEETINGS_NOT_SELECTED));
                    }
                    if action == "adjourn" {
                        return Ok(tool_error(
                            "room adjourn on a meeting room requires meeting adjourn.",
                        ));
                    }
                }
            }
        }
    }
    let call_id = params.get("logicalCallId").and_then(Value::as_str);
    let mut wire = Map::new();
    nested_caller_params(&tool_caller, &params, &mut wire);
    let required_room = |action: &str| -> Result<String, RoomDispatchResult> {
        input
            .get("room_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(canonical_room_id)
            .ok_or_else(|| tool_error(format!("{tool} {action} requires room_id.")))
    };
    let (operation, render_operation, lines_after_header) = match action {
        "create" => {
            let Some(title) = input
                .get("title")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
            else {
                return Ok(tool_error(format!("{tool} create requires title.")));
            };
            let Some(invitees) = input.get("invitees").and_then(Value::as_array) else {
                return Ok(tool_error(format!(
                    "{tool} create requires invitees (use [] for chair-only)."
                )));
            };
            wire.insert(
                "roomId".to_string(),
                json!(encoded_resource_id("rm", call_id)
                    .unwrap_or_else(|| format!("rm_{}", uuid_like_nonce()))),
            );
            wire.insert("title".to_string(), json!(title));
            wire.insert(
                "mode".to_string(),
                json!(if tool == "meeting" {
                    "meeting"
                } else {
                    "channel"
                }),
            );
            let chair_name = input
                .get("chair_display_name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty());
            // Without an explicit chair name the member row falls back to the
            // chair's registry agent name (or its raw session identity).
            // Bundles built before this change still send the configured
            // agent_name as `configuredAgentName`; it is accepted and
            // ignored. Nothing to remove once every host runs a bundle built
            // from this change, which no longer sends it.
            if let Some(value) = chair_name {
                wire.insert("chairDisplayName".to_string(), json!(value));
            }
            if let Some(value) = input.get("agenda") {
                wire.insert("agendaJson".to_string(), value.clone());
            }
            wire.insert("invitees".to_string(), Value::Array(invitees.clone()));
            if let Some(value) = floored(input.get("min_quorum")) {
                wire.insert("minQuorum".to_string(), json!(value));
            }
            if let Some(value) = input.get("start_policy") {
                wire.insert("startPolicy".to_string(), value.clone());
            }
            if let Some(deadlines) = input.get("deadlines").and_then(Value::as_object) {
                for (source, target) in [
                    ("start_deadline_ms", "startDeadlineMs"),
                    ("entry_grace_ms", "entryGraceMs"),
                    ("stage_timeout_ms", "stageTimeoutMs"),
                    ("adjourn_deadline_ms", "adjournDeadlineMs"),
                    ("max_meeting_lifetime_ms", "maxMeetingLifetimeMs"),
                ] {
                    if let Some(value) = floored(deadlines.get(source)) {
                        wire.insert(target.to_string(), json!(value));
                    }
                }
            }
            (
                Op::RoomsCreate,
                "mutation",
                vec![format!("created: {}", wire["roomId"].as_str().unwrap())]
                    .into_iter()
                    .chain(input.get("agenda").map(|_| {
                        "Agenda is visible on entry but wakes nobody - post to notify members."
                            .to_string()
                    }))
                    .collect::<Vec<_>>(),
            )
        }
        "invite" => {
            let room_id = match required_room("invite") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            let invitees = input
                .get("invitees")
                .and_then(Value::as_array)
                .cloned()
                .or_else(|| {
                    explicit_tool
                        .is_none()
                        .then(|| input.get("invitee").cloned().map(|item| vec![item]))
                        .flatten()
                });
            let Some(invitees) = invitees else {
                return Ok(tool_error("room invite requires invitees."));
            };
            let mut lines = Vec::new();
            let mut stopped = false;
            let mut retire_hint = None;
            for (index, invitee) in invitees.into_iter().enumerate() {
                if stopped {
                    lines.push(format!("{index}: not attempted"));
                    continue;
                }
                let mut item_wire = wire.clone();
                item_wire.insert("roomId".into(), json!(room_id));
                item_wire.insert("invitee".into(), invitee);
                if let Some(call_id) = call_id {
                    item_wire.insert("requestID".into(), json!(format!("{call_id}:{index}")));
                }
                match invoke(
                    Op::RoomsInvite,
                    Value::Object(item_wire),
                    store,
                    route_project_root,
                    last_route.clone(),
                ) {
                    Ok(outcome) if outcome.value.get("snapshot").is_some() => {
                        let invited = outcome
                            .value
                            .get("events")
                            .and_then(Value::as_array)
                            .is_some_and(|events| {
                                events.iter().any(|event| event["kind"] == "invite")
                            });
                        lines.push(format!(
                            "{index}: {}",
                            if invited { "invited" } else { "already member" }
                        ));
                        retire_hint = outcome.retire_hint;
                    }
                    Ok(outcome) if outcome.value.get("state").is_some() => {
                        lines.push(hub_writes::render_mutation(
                            &outcome.value,
                            &[],
                            "invite",
                            None,
                        )?);
                    }
                    Ok(outcome) => {
                        let reason = rooms_render::render(&json!({"operation": "invite_refusal", "invitees": outcome.value["invitees"]})).map_err(|error| invalid(error.message))?;
                        lines.push(format!("{index}: refused: {reason}"));
                        stopped = true;
                    }
                    Err(error) => {
                        lines.push(format!("{index}: refused: room invite: {}", error.message));
                        stopped = true;
                    }
                }
            }
            return Ok(RoomDispatchResult {
                value: json!({"rendered_text": lines.join("\n")}),
                retire_hint,
            });
        }
        "join" | "leave" => {
            let room_id = match required_room(action) {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            wire.insert("roomId".to_string(), json!(room_id));
            if action == "join" {
                if let Some(call_id) = call_id {
                    wire.insert("sendId".to_string(), json!(call_id));
                }
            }
            (
                if action == "join" {
                    Op::RoomsJoin
                } else {
                    Op::RoomsLeave
                },
                "mutation",
                Vec::new(),
            )
        }
        "post" => {
            let room_id = match required_room("post") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            let Some(text) = input
                .get("text")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
            else {
                return Ok(tool_error("room post requires text."));
            };
            wire.insert("roomId".to_string(), json!(room_id));
            wire.insert("text".to_string(), json!(text));
            for (source, target) in [("reply_to_seq", "replyToSeq"), ("urgent", "urgent")] {
                if let Some(value) = input.get(source) {
                    wire.insert(target.to_string(), value.clone());
                }
            }
            if let Some(value) = hub_writes::prepare_tool_post(
                store,
                &room_id,
                &tool_caller,
                &params,
                route_project_root,
                last_route.clone(),
            )? {
                wire.insert("leaseGeneration".to_string(), json!(value));
            }
            if let Some(call_id) = call_id {
                wire.insert("sendId".to_string(), json!(call_id));
            }
            (Op::RoomsPost, "mutation", Vec::new())
        }
        "signal" => {
            let room_id = match required_room("signal") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            let Some(kind) = input.get("kind") else {
                return Ok(tool_error("meeting signal requires kind."));
            };
            wire.insert("roomId".to_string(), json!(room_id));
            wire.insert("kind".to_string(), kind.clone());
            if let Some(value) = input.get("note") {
                wire.insert("note".to_string(), value.clone());
            }
            if let Some(call_id) = call_id {
                wire.insert("sendId".to_string(), json!(call_id));
            }
            (Op::RoomsSignal, "mutation", Vec::new())
        }
        "poll_open" => {
            let room_id = match required_room("poll_open") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            let Some(question) = input
                .get("question")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
            else {
                return Ok(tool_error("meeting poll_open requires question."));
            };
            let Some(options) = input
                .get("options")
                .and_then(Value::as_array)
                .filter(|values| (2..=8).contains(&values.len()))
            else {
                return Ok(tool_error("meeting poll_open requires 2 to 8 options."));
            };
            wire.insert("roomId".to_string(), json!(room_id));
            wire.insert("question".to_string(), json!(question));
            wire.insert("options".to_string(), Value::Array(options.clone()));
            let poll_id = input
                .get("poll_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .or_else(|| encoded_resource_id("pl", call_id))
                .unwrap_or_else(|| format!("pl_{}", uuid_like_nonce()));
            wire.insert("pollId".to_string(), json!(poll_id));
            (Op::RoomsPollOpen, "mutation", Vec::new())
        }
        "poll_vote" => {
            let room_id = match required_room("poll_vote") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            let Some(poll_id) = input
                .get("poll_id")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
            else {
                return Ok(tool_error("meeting poll_vote requires poll_id."));
            };
            let Some(option) = input
                .get("option")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
            else {
                return Ok(tool_error("meeting poll_vote requires option."));
            };
            wire.insert("roomId".to_string(), json!(room_id));
            wire.insert("pollId".to_string(), json!(poll_id));
            wire.insert("option".to_string(), json!(option));
            if let Some(call_id) = call_id {
                wire.insert("sendId".to_string(), json!(call_id));
            }
            (Op::RoomsPollVote, "mutation", Vec::new())
        }
        "poll_close" => {
            let room_id = match required_room("poll_close") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            let Some(poll_id) = input
                .get("poll_id")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
            else {
                return Ok(tool_error("meeting poll_close requires poll_id."));
            };
            wire.insert("roomId".to_string(), json!(room_id));
            wire.insert("pollId".to_string(), json!(poll_id));
            (Op::RoomsPollClose, "mutation", Vec::new())
        }
        "grant_stage" => {
            let room_id = match required_room("grant_stage") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            wire.insert("roomId".to_string(), json!(room_id));
            for key in ["target_agent", "target_agent_id", "target_external"] {
                if let Some(value) = input.get(key) {
                    wire.insert(key.to_string(), value.clone());
                }
            }
            let lease = store
                .get_room(&room_id)
                .map_err(|error| store_err(error.to_string()))?
                .map(|snapshot| snapshot.lease_generation)
                .unwrap_or(0);
            wire.insert("expectedLeaseGeneration".to_string(), json!(lease));
            if let Some(call_id) = call_id {
                wire.insert("sendId".to_string(), json!(call_id));
            }
            (Op::RoomsGrantStage, "mutation", Vec::new())
        }
        "release_stage" => {
            let room_id = match required_room("release_stage") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            wire.insert("roomId".to_string(), json!(room_id));
            wire.insert(
                "reason".to_string(),
                json!(input.get("reason").and_then(Value::as_str).unwrap_or("")),
            );
            let expected = store
                .get_room(&room_id)
                .map_err(|error| store_err(error.to_string()))?
                .and_then(|snapshot| snapshot.stage.map(|stage| stage.generation));
            if let Some(value) = expected {
                wire.insert("expectedGeneration".to_string(), json!(value));
            }
            (Op::RoomsReleaseStage, "mutation", Vec::new())
        }
        "agenda_advance" => {
            let room_id = match required_room("agenda_advance") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            wire.insert("roomId".to_string(), json!(room_id));
            if let Some(value) = input.get("item") {
                wire.insert("item".to_string(), value.clone());
            }
            if let Some(call_id) = call_id {
                wire.insert("sendId".to_string(), json!(call_id));
            }
            (Op::RoomsAgendaAdvance, "mutation", Vec::new())
        }
        "adjourn" => {
            let room_id = match required_room("adjourn") {
                Ok(value) => value,
                Err(error) => return Ok(error),
            };
            wire.insert("roomId".to_string(), json!(room_id));
            if let Some(minutes) = input.get("minutes").and_then(Value::as_object) {
                let mut normalized = minutes.clone();
                if let Some(value) = normalized.remove("action_items") {
                    normalized.insert("actionItems".to_string(), value);
                }
                if let Some(value) = normalized.remove("open_questions") {
                    normalized.insert("openQuestions".to_string(), value);
                }
                if let Some(items) = normalized
                    .get_mut("actionItems")
                    .and_then(Value::as_array_mut)
                {
                    for item in items {
                        if let Some(object) = item.as_object_mut() {
                            if let Some(value) = object.remove("work_item_id") {
                                object.insert("workItemId".to_string(), value);
                            }
                        }
                    }
                }
                if let Some(decisions) = normalized
                    .get_mut("decisions")
                    .and_then(Value::as_array_mut)
                {
                    for decision in decisions {
                        if let Some(object) = decision.as_object_mut() {
                            if let Some(value) = object.remove("poll_id") {
                                object.insert("pollId".to_string(), value);
                            }
                        }
                    }
                }
                wire.insert("minutes".to_string(), Value::Object(normalized));
            }
            (Op::RoomsAdjourn, "mutation", Vec::new())
        }
        "list" => (Op::RoomsList, "list", Vec::new()),
        other => return Ok(tool_error(format!("unknown {tool} action {other}."))),
    };
    let mut outcome = super::dispatch_room_with_attestation(
        operation,
        Value::Object(wire),
        store,
        route_project_root,
        last_route,
        verified,
    )
    .map_err(|mut error| {
        error.message = format!("{tool} {action}: {}", error.message);
        error
    })?;
    let rendered_text = if render_operation == "mutation" {
        hub_writes::render_mutation(
            &outcome.value,
            &lines_after_header,
            action,
            (tool == "room").then_some(store),
        )?
    } else {
        recent_list::render(&outcome.value, input, &params, store)?
    };
    if tool == "room" {
        let room_id = outcome.value["snapshot"]["room"]["roomId"]
            .as_str()
            .or_else(|| outcome.value["roomId"].as_str());
        prefrontal_core_module::forwarding_provider::tool_display::note_room(room_id, || {
            if action != "post" {
                return None;
            }
            outcome.value["events"]
                .as_array()
                .and_then(|events| events.iter().find(|event| event["kind"] == "post"))
                .and_then(|event| event["seq"].as_i64())
                .or_else(|| {
                    // A replay returns only newly committed events, not its original post.
                    store
                        .room_post_seq_for_send(room_id?, &tool_caller, call_id?)
                        .ok()
                        .flatten()
                })
        });
    }
    outcome.value = json!({ "rendered_text": rendered_text });
    Ok(outcome)
}

fn wait_effect(operation: &str, id: String, params: Value) -> Value {
    json!({ "id": id, "operation": operation, "params": params })
}

/// First line of a `room_wait` reply to a member who left the room.
const LEFT_ROOM_READ_NOTICE: &str = "You left this room, so this read didn't re-enter you. Use room(action=\"join\") to take part again.";

fn with_left_room_notice(has_left: bool, rendered: String) -> String {
    if has_left {
        format!("{LEFT_ROOM_READ_NOTICE}\n{rendered}")
    } else {
        rendered
    }
}

fn wait_step_dispatch(params: Value, store: &SharedStore) -> Result<RoomDispatchResult, OpError> {
    let meeting_wait = params.get("tool").and_then(Value::as_str) == Some("meeting");
    if meeting_wait && params.get("meetings").and_then(Value::as_bool) != Some(true) {
        return Ok(tool_error(MEETINGS_NOT_SELECTED));
    }
    let room_id = string_param(&params, "roomId")?;
    let caller = caller(&params)?;
    if let Some(pending) = hub_writes::pending_wait(store, &room_id, &caller, meeting_wait)? {
        return Ok(pending);
    }
    let caller_agent_id = current_agent_id(store, &caller)?;
    let now = params
        .get("nowMs")
        .and_then(Value::as_i64)
        .unwrap_or_else(now_ms);
    let snapshot = store.require_room_snapshot(&room_id).map_err(room_err)?;
    if meeting_wait && snapshot.room.mode != RoomKind::Meeting {
        return Ok(tool_error("meeting_wait requires a meeting room."));
    }
    let member = resolved_caller_member(&snapshot, &caller, caller_agent_id.as_deref())
        .cloned()
        .ok_or_else(|| OpError {
            detail: None,
            code: "forbidden",
            message: "caller is not a room member".to_string(),
            retry_after_ms: None,
        })?;
    let snapshot_wire = snapshot_value(&snapshot, Some(&member))?;
    let member_wire = to_value(&member)?;
    // A member who left reads the room without coming back: no enter, no
    // RSVP and no acknowledgement. Only room(action="join") re-enters them.
    // Auto-enter is for invited members who have not entered yet.
    let has_left = store
        .room_member_has_left(&room_id, &member)
        .map_err(room_err)?;
    let pending = params
        .get("continuation")
        .and_then(|value| value.get("pendingEvents"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let attempted = params
        .get("continuation")
        .and_then(|value| value.get("attemptedLiveAutoEnter"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let has_waited = params
        .get("continuation")
        .and_then(|value| value.get("hasWaited"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // An explicit start sequence pages an older range instead of reading
    // the unread tail.
    let page_from = params
        .get("sinceSeq")
        .and_then(Value::as_i64)
        .map(|seq| seq.max(1));
    let offset = params["offset"].as_u64().unwrap_or(0);
    // The scan never starts behind the ack cursor. The pass that emits an
    // ack effect hands back a continuation minted before the ack landed;
    // resuming from it re-served the whole acknowledged window, so an
    // ack never shrank the next read.
    let scan_cursor = match page_from {
        Some(from) => from - 1,
        None => params
            .get("continuation")
            .and_then(|value| value.get("scanCursor"))
            .and_then(Value::as_i64)
            .unwrap_or(member.ack_cursor)
            .max(member.ack_cursor),
    };
    let mut pending: Vec<Value> = if page_from.is_some() {
        Vec::new()
    } else {
        pending
            .into_iter()
            .filter(|event| {
                event
                    .get("seq")
                    .and_then(Value::as_i64)
                    .is_some_and(|seq| seq > member.ack_cursor)
            })
            .collect()
    };
    store
        .project_room_event_identities(&room_id, &mut pending)
        .map_err(|error| OpError {
            detail: None,
            code: RoomStoreErrorCode::Storage.as_str(),
            message: error.to_string(),
            retry_after_ms: None,
        })?;
    if params
        .get("interrupted")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        let retained = pending
            .last()
            .and_then(|event| event.get("seq"))
            .and_then(Value::as_i64);
        let rendered = rooms_render::render_interrupted_values(
            &snapshot_wire,
            &member_wire,
            retained,
            meeting_wait,
        )
        .map_err(|error| invalid(error.message))?;
        let rendered = with_left_room_notice(has_left, rendered);
        return Ok(RoomDispatchResult {
            value: json!({ "rendered_text": rendered, "selected_ids": [], "emitted_effects": [] }),
            retire_hint: None,
        });
    }
    let mut effects = Vec::new();
    let mut selected_ids = Vec::new();
    // The store grants an acknowledgement only up to what the member has
    // been served, so the step asks for that bound. Asking for the caller's
    // raw value re-emitted the same effect on every pass for a seat whose
    // served cursor trailed its request, until the caller's loop gave up;
    // a seat that had fallen behind could then neither read nor acknowledge.
    if let Some(ack) = params
        .get("ackThrough")
        .and_then(Value::as_i64)
        .map(|ack| ack.min(member.served_seq))
        .filter(|ack| *ack > member.ack_cursor && !has_left && offset == 0)
    {
        let id = format!("ack:{room_id}:{ack}");
        let mut effect_params = json!({ "roomId": room_id, "ackSeq": ack });
        if member.role == RoomMemberRole::Chair {
            effect_params["watermarkSeq"] = json!(ack);
        }
        selected_ids.push(id.clone());
        effects.push(wait_effect("rooms.ack", id, effect_params));
    }
    if page_from.is_none()
        && !has_left
        && snapshot.room.mode == RoomKind::Meeting
        && snapshot.room.state == prefrontal_core::rooms::types::RoomState::Convened
        && member.rsvp == prefrontal_core::rooms::types::RoomRsvp::Invited
    {
        let rsvp = auto_rsvp::AutoRsvpWait {
            store,
            room_id: &room_id,
            caller: &caller,
            member: &member,
            now,
        };
        if let Some(text) = rsvp.step(&mut selected_ids, &mut effects)? {
            let value = json!({ "rendered_text": text, "selected_ids": [], "emitted_effects": [], "snapshot": snapshot_wire, "member": member_wire });
            return Ok(RoomDispatchResult {
                value,
                retire_hint: None,
            });
        }
    } else if page_from.is_none()
        && !has_left
        && !attempted
        && matches!(
            snapshot.room.state,
            prefrontal_core::rooms::types::RoomState::Starting
                | prefrontal_core::rooms::types::RoomState::Active
        )
    {
        let id = format!(
            "auto_enter:{room_id}:{}:{}",
            member.identity.harness, member.identity.session_id
        );
        selected_ids.push(id.clone());
        effects.push(wait_effect("rooms.enter", id, json!({ "roomId": room_id })));
    }
    let attempted_after = attempted
        || effects
            .iter()
            .any(|effect| effect.get("operation").and_then(Value::as_str) == Some("rooms.enter"));
    let suppress_starting = has_waited && !attempted && attempted_after;
    if !effects.is_empty() {
        return Ok(RoomDispatchResult {
            value: json!({
                "selected_ids": selected_ids,
                "emitted_effects": effects,
                "snapshot": snapshot_wire,
                "member": member_wire,
                "continuation": {
                    "scanCursor": scan_cursor,
                    "pendingEvents": pending,
                    "attemptedLiveAutoEnter": attempted_after,
                    "hasWaited": has_waited,
                    "suppressStarting": suppress_starting,
                }
            }),
            retire_hint: None,
        });
    }
    let mut all_events = pending;
    let mut cursor = scan_cursor;
    let mut latest_snapshot = snapshot;
    let mut member_served_seq = member.served_seq;
    let immediate = page_from.is_some()
        || params
            .get("immediate")
            .and_then(Value::as_bool)
            .unwrap_or(false);
    let unread_tail = immediate && page_from.is_none();
    let mut page_info = None;
    if let Some(from) = page_from {
        let page = wait_reads::read_wait_page(store, &room_id, &caller, from, offset)?;
        (all_events, latest_snapshot, member_served_seq) = page.read;
        page_info = Some((page.more_posts, page.hub_copy));
    }
    let mut tail_events = None;
    if unread_tail {
        let read = store
            .read_room_wait_tail(&room_id, &caller, rooms_render::PAGE_POST_CAP)
            .map_err(room_err)?;
        member_served_seq = read.served_seq;
        latest_snapshot = read.snapshot;
        tail_events = Some(read.events);
    }
    if !immediate {
        (all_events, latest_snapshot, member_served_seq, cursor) = wait_reads::scan_wait_events(
            store,
            &room_id,
            &caller,
            all_events,
            latest_snapshot,
            member_served_seq,
            cursor,
        )?;
    }
    all_events.sort_by_key(|event| event.get("seq").and_then(Value::as_i64).unwrap_or(0));
    let latest_member =
        resolved_caller_member(&latest_snapshot, &caller, caller_agent_id.as_deref())
            .cloned()
            .unwrap_or(member);
    let (addressed_seqs, tail) = if let Some(events) = tail_events {
        let (selected, addressed, tail) =
            wait_reads::select_unread_tail(store, &latest_snapshot, &latest_member, events)?;
        all_events = selected;
        cursor = tail.covered_through;
        (addressed, Some(tail))
    } else if page_from.is_some() {
        (Vec::new(), None)
    } else {
        (
            wait_reads::addressed_post_seqs(store, &latest_snapshot, &latest_member, &all_events)?,
            None,
        )
    };
    let latest_snapshot_wire = snapshot_value(&latest_snapshot, Some(&latest_member))?;
    let latest_member_wire = to_value(&latest_member)?;
    let finish = params
        .get("finish")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let inherited_suppression = params
        .get("continuation")
        .and_then(|value| value.get("suppressStarting"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let retained_through = all_events
        .last()
        .and_then(|event| event.get("seq"))
        .and_then(Value::as_i64);
    let (more_available, posts_behind, hub_copy) = if let Some((more_posts, hub_copy)) = page_info {
        (more_posts, None, hub_copy)
    } else {
        let cursor_after = tail
            .as_ref()
            .map(|tail| tail.covered_through)
            .or(retained_through)
            .unwrap_or(latest_member.ack_cursor)
            .max(latest_member.ack_cursor);
        let posts_behind = store
            .room_wait_post_stats(&room_id, cursor_after, latest_snapshot.head_seq, &[])
            .map_err(room_err)?
            .map_or(0, |(count, _, _)| count);
        (cursor < latest_snapshot.head_seq, Some(posts_behind), false)
    };
    let context_events = if unread_tail && !all_events.is_empty() {
        wait_reads::context_posts(store, &latest_snapshot, latest_member.ack_cursor)?
    } else {
        Vec::new()
    };
    let render_input = json!({
        "operation": "wait",
        "budget_ms": params.get("budgetMs").and_then(Value::as_i64).unwrap_or(0),
        "view": {
            "snapshot": latest_snapshot_wire,
            "meeting_wait": meeting_wait,
            "member": latest_member_wire,
            "events": all_events,
            "more_available": more_available,
            "served_seq": page_from.is_none().then_some(member_served_seq),
            "immediate": immediate,
            "finish": finish,
            "suppress_starting": inherited_suppression,
            "retained_through": retained_through,
            "context_events": context_events,
            "caught_up_after": unread_tail.then_some(latest_member.ack_cursor),
            "page_from": page_from,
            "offset": offset,
            "prefix": if has_left { format!("{LEFT_ROOM_READ_NOTICE}\n") } else { String::new() },
            "hub_copy": hub_copy,
            "addressed_seqs": addressed_seqs,
            "unread_tail": tail,
            "posts_behind": posts_behind,
        }
    });
    let selection =
        rooms_render::wait_selection(&render_input).map_err(|error| invalid(error.message))?;
    let rendered = selection
        .get("rendered_text")
        .and_then(Value::as_str)
        .unwrap_or("");
    let deadline = params
        .get("deadlineMs")
        .and_then(Value::as_i64)
        .unwrap_or(now);
    let domain_deadline =
        rooms_render::next_deadline_ms(&latest_snapshot_wire, &latest_member_wire)
            .map_err(|error| invalid(error.message))?;
    let wait_until = domain_deadline
        .unwrap_or(i64::MAX)
        .min(now.saturating_add(30_000))
        .min(deadline);
    let value = if rendered.is_empty() {
        json!({
            "selected_ids": selection["selected_ids"],
            "emitted_effects": [],
            "wait_until_ms": wait_until,
            "snapshot": latest_snapshot_wire,
            "member": latest_member_wire,
            "continuation": {
                "scanCursor": cursor,
                "pendingEvents": render_input["view"]["events"],
                "attemptedLiveAutoEnter": attempted_after,
                "hasWaited": has_waited,
                "suppressStarting": false,
            }
        })
    } else {
        let rendered = with_left_room_notice(has_left, rendered.to_string());
        json!({ "rendered_text": rendered, "selected_ids": selection["selected_ids"], "emitted_effects": [], "snapshot": latest_snapshot_wire, "member": latest_member_wire })
    };
    Ok(RoomDispatchResult {
        value,
        retire_hint: (page_from.is_none() && selection["limited"] != true).then_some(
            RoomHintRetire {
                member: caller,
                room_id,
                watermark_seq: member_served_seq,
            },
        ),
    })
}

fn uuid_like_nonce() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    nonce_at(nanos)
}

/// The clock alone cannot tell apart two calls in the same tick (macOS
/// reports microseconds), so a process-wide sequence number follows it.
fn nonce_at(nanos: u128) -> String {
    static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{nanos:x}-{sequence:x}")
}

fn invoke(
    op: Op,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    last_route: Option<String>,
) -> Result<RoomDispatchResult, OpError> {
    super::dispatch_room_with_attestation(op, params, store, route_project_root, last_route, &[])
}

fn operator_room_caller(
    params: &Value,
    store: &SharedStore,
) -> Result<Option<prefrontal_core_store::OperatorRoomCaller>, OpError> {
    if params["callerOperatorAuthenticated"] != true {
        return Ok(None);
    }
    let display_name = store
        .room_person_display_name()
        .map_err(|error| store_err(error.to_string()))?;
    Ok(Some(prefrontal_core_store::OperatorRoomCaller {
        display_name,
        device: decode(params["callerOperatorDevice"].clone(), "operator device")?,
    }))
}

fn preflight(
    params: &Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<(), OpError> {
    require_resolved_attestation(params.get("attest"), context.verified)?;
    reject_archived(store, room_id_param(params).ok())
}

fn reject_archived(store: &SharedStore, target: Option<String>) -> Result<(), OpError> {
    if let Some(room_id) = target {
        store
            .reject_archived_board_room(&room_id)
            .map_err(room_err)?;
    }
    Ok(())
}

pub(crate) fn tool(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    let result = (|| {
        require_resolved_attestation(
            params.get("input").and_then(|input| input.get("attest")),
            context.verified,
        )?;
        reject_archived(
            store,
            params["input"]["room_id"].as_str().map(canonical_room_id),
        )?;
        let label = match params["input"]["action"].as_str() {
            Some("create") => "rooms.tool:create",
            Some("invite") => "rooms.tool:invite",
            Some("join") => "rooms.tool:join",
            Some("post") => "rooms.tool:post",
            Some("leave") => "rooms.tool:leave",
            Some("adjourn") => "rooms.tool:adjourn",
            Some("list") => "rooms.tool:list",
            Some("signal") => "rooms.tool:signal",
            Some("poll_open") => "rooms.tool:poll_open",
            Some("poll_vote") => "rooms.tool:poll_vote",
            Some("poll_close") => "rooms.tool:poll_close",
            Some("grant_stage") => "rooms.tool:grant_stage",
            Some("release_stage") => "rooms.tool:release_stage",
            Some("agenda_advance") => "rooms.tool:agenda_advance",
            _ => "rooms.tool",
        };
        prefrontal_core::write_ledger::with_store_label(label, || {
            tool_dispatch(
                params.clone(),
                store,
                context.route_project_root,
                context.room_last_route.map(str::to_owned),
                context.verified,
            )
        })
    })();
    result.map_err(|error| room_ids::explain(room_ids::without_app_facts(error), &params, store))
}

pub(crate) fn wait_step(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    preflight(&params, store, context)?;
    wait_step_dispatch(params, store)
}

fn with_admission(
    op: Op,
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
    run: impl FnOnce(
        Value,
        RoomIdentity,
        Option<prefrontal_core_store::OperatorRoomCaller>,
        Option<&str>,
        String,
    ) -> Result<RoomDispatchResult, OpError>,
) -> Result<RoomDispatchResult, OpError> {
    preflight(&params, store, context)?;
    if op == Op::RoomsCreate && params.get("memberCap").is_some() {
        return Err(invalid("rooms.create does not take memberCap"));
    }
    log_unknown_keys(op, &params);
    let caller = caller(&params)?;
    let operator = operator_room_caller(&params, store)?;
    let caller_directory = caller_directory(&params, context.route_project_root)?;
    let last_route = normalize_last_route(
        context.room_last_route.map(str::to_owned),
        &caller_directory,
    );
    let last_route = last_route.as_deref();
    // Every event a room operation appends is announced with this caller,
    // which invite notices need when core's ROOM consumer delivers them.
    let announce_context = RoomAnnounceContext {
        caller: caller.clone(),
        caller_directory: caller_directory.clone(),
    };
    if let Some(operator) = operator.as_ref() {
        if matches!(
            op,
            Op::RoomsCreate | Op::RoomsInvite | Op::RoomsLeave | Op::RoomsAdjourn
        ) {
            return with_room_announce_context(&announce_context, || {
                operator::dispatch(op, params, store, operator, last_route)
            });
        }
    }
    let invitees = params.get("invitees").and_then(Value::as_array);
    if (op == Op::RoomsCreate
        && invitees
            .into_iter()
            .flatten()
            .any(|invitee| invitee.get("external").is_some()))
        || (op == Op::RoomsInvite && params["invitee"].get("external").is_some())
    {
        return Err(invalid(format!(
            "{} invitees do not take external",
            op.row().name
        )));
    }
    hub_writes::require_created(op, &params, store, &caller)?;
    with_room_announce_context(&announce_context, move || {
        run(params, caller, operator, last_route, caller_directory)
    })
}

pub(crate) fn create(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsCreate,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let (mut input, invitee_outcomes) = decode_create_input(params, store, &caller)?;
            input.now = None;
            input.chair_last_route = last_route.map(str::to_string).or(input.chair_last_route);
            // The stored member row carries stable identity separately from the
            // harness and session preserved in create events and historic room bodies.
            input.chair_agent_id = current_agent_id(store, &caller)?;
            let outcome = match store
                .admit_room_create(&caller, &input)
                .map_err(room_mutation_err)?
            {
                RoomPostAdmission::Committed(outcome) => outcome,
                RoomPostAdmission::Echoed(outcome) => return hub_writes::reply(outcome),
                RoomPostAdmission::Pending { .. } => {
                    unreachable!("create admission returns room and event ids together")
                }
            };
            let snapshot = outcome.snapshot;
            let events = outcome.events;
            let grant = outcome.grant;
            let caller_member =
                resolved_caller_member(&snapshot, &caller, input.chair_agent_id.as_deref());
            let mut value = mutation_value(&snapshot, &events, grant.as_ref(), caller_member)?;
            attach_invitee_outcomes(&mut value, &invitee_outcomes, false)?;
            Ok(RoomDispatchResult {
                value,
                retire_hint: None,
            })
        },
    )
}

pub(crate) fn invite(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsInvite,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let invitee_value = params
                .get("invitee")
                .cloned()
                .ok_or_else(|| invalid("missing invitee"))?;
            if invitee_value.get("identity").is_some() {
                let mut input: InviteRoomInput = decode(params, "rooms.invite")?;
                if input.invitee.identity.is_pending_seat() {
                    return Err(invalid(
                    "That identity is a placeholder for a Fonso on another computer, not a chat. Invite it by agent or agent_id.",
                ));
                }
                input.now = None;
                return hub_writes::state(
                    store,
                    &room_id,
                    &caller,
                    last_route,
                    HubRoomCommand::Invite {
                        caller: caller.clone(),
                        input: input.clone(),
                        operator: None,
                    },
                    || store.invite_with_events(&room_id, &caller, &input),
                );
            }
            let shared = store.room_uses_hub(&room_id).map_err(room_err)?;
            let (invitee, reference) = match decode_invitee(store, &invitee_value, shared) {
                Ok(decoded) => decoded,
                Err(outcome) => {
                    return Ok(RoomDispatchResult {
                        value: json!({ "invitees": [outcome] }),
                        retire_hint: None,
                    })
                }
            };
            let mut addressed_params = params;
            addressed_params["invitee"] = to_value(invitee)?;
            let mut input: InviteRoomInput = decode(addressed_params, "rooms.invite")?;
            input.now = None;
            let mut out = hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::Invite {
                    caller: caller.clone(),
                    input: input.clone(),
                    operator: None,
                },
                || store.invite_with_events(&room_id, &caller, &input),
            )?;
            if out.value.get("state").is_some() {
                return Ok(out);
            }
            let seated = if out
                .value
                .get("events")
                .and_then(Value::as_array)
                .is_some_and(|events| events.iter().any(|event| event["kind"] == "invite"))
            {
                SeatingOutcome::Seated
            } else {
                SeatingOutcome::AlreadyMember
            };
            let notice = if matches!(seated, SeatingOutcome::Seated) {
                InviteNoticeOutcome::Queued
            } else {
                InviteNoticeOutcome::Skipped
            };
            attach_invitee_outcomes(
                &mut out.value,
                &[InviteeOutcome {
                    reference,
                    seated,
                    notice,
                }],
                true,
            )?;
            Ok(out)
        },
    )
}

pub(crate) fn rsvp(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsRsvp,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let send_id = params["sendId"].as_str().map(str::to_owned);
            let mut input: RsvpRoomInput = decode(params, "rooms.rsvp")?;
            input.now = None;
            hub_writes::state_with_request(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::Rsvp {
                    caller: caller.clone(),
                    input: input.clone(),
                },
                send_id.as_deref(),
                || store.rsvp_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn enter(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsEnter,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: EnterRoomInput = decode(params, "rooms.enter")?;
            input.now = None;
            input.last_route = last_route.map(str::to_string).or(input.last_route);
            current_agent_id(store, &caller)?;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::Enter {
                    caller: caller.clone(),
                    input: input.clone(),
                },
                || store.enter_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn join(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsJoin,
        params,
        store,
        context,
        |params, caller, operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: EnterRoomInput = decode(params, "rooms.enter")?;
            input.now = None;
            input.last_route = last_route.map(str::to_string).or(input.last_route);
            let caller_agent_id = current_agent_id(store, &caller)?;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::Join {
                    caller: caller.clone(),
                    agent_id: caller_agent_id.clone(),
                    input: input.clone(),
                    operator: operator.clone(),
                },
                || {
                    store.join_with_operator(
                        &room_id,
                        &caller,
                        caller_agent_id.as_deref(),
                        &input,
                        operator.as_ref(),
                    )
                },
            )
        },
    )
}

pub(crate) fn leave(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsLeave,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: LeaveRoomInput = decode(params, "rooms.leave")?;
            input.now = None;
            let agent_id = current_agent_id(store, &caller)?;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::Leave {
                    caller: caller.clone(),
                    agent_id,
                    operator: None,
                },
                || store.leave_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn remove(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsRemove,
        params,
        store,
        context,
        |params, caller, operator, last_route, _caller_directory| {
            operator::remove(&params, store, &caller, last_route, operator.as_ref())
        },
    )
}

pub(crate) fn post(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsPost,
        params,
        store,
        context,
        |params, caller, operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let urgent = params
                .get("urgent")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mut input: RoomPostInput = decode(params, "rooms.post")?;
            input.now = None;
            hub_writes::post(
                store,
                &room_id,
                &caller,
                last_route,
                &input,
                urgent,
                operator.as_ref(),
                context.verified,
            )
        },
    )
}

pub(crate) fn signal(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsSignal,
        params,
        store,
        context,
        |params, caller, operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: RoomSignalInput = decode(params, "rooms.signal")?;
            input.now = None;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::signal(&caller, &input, operator.as_ref()),
                || store.signal_with_operator(&room_id, &caller, &input, operator.as_ref()),
            )
        },
    )
}

pub(crate) fn poll_open(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsPollOpen,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: PollOpenInput = decode(params, "rooms.poll_open")?;
            input.now = None;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::PollOpen {
                    caller: caller.clone(),
                    input: input.clone(),
                },
                || store.poll_open_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn poll_vote(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsPollVote,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: PollVoteInput = decode(params, "rooms.poll_vote")?;
            input.now = None;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::PollVote {
                    caller: caller.clone(),
                    input: input.clone(),
                },
                || store.poll_vote_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn poll_close(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsPollClose,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: PollCloseInput = decode(params, "rooms.poll_close")?;
            input.now = None;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::PollClose {
                    caller: caller.clone(),
                    input: input.clone(),
                },
                || store.poll_close_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn grant_stage(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsGrantStage,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let (mut input, deprecation) = decode_grant_input(params, store, &room_id)?;
            input.now = None;
            let mut out = hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::GrantStage {
                    caller: caller.clone(),
                    input: input.clone(),
                },
                || store.grant_stage_with_events(&room_id, &caller, &input),
            )?;
            if out.value.get("state").is_some() {
                return Ok(out);
            }
            out.value["addressing"] = to_value(GrantStageAddressOutcome::Granted)?;
            if let Some(deprecation) = deprecation {
                out.value["deprecation"] = Value::String(deprecation);
            }
            if input.ack_seq.is_some() {
                out.retire_hint = Some(RoomHintRetire {
                    member: caller.clone(),
                    room_id: room_id.clone(),
                    watermark_seq: committed_ack_cursor(&out, &caller),
                });
            }
            Ok(out)
        },
    )
}

pub(crate) fn release_stage(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsReleaseStage,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: ReleaseStageInput = decode(params, "rooms.release_stage")?;
            input.now = None;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::ReleaseStage {
                    caller: caller.clone(),
                    input: input.clone(),
                },
                || store.release_stage_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn agenda_advance(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsAgendaAdvance,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: AgendaAdvanceInput = decode(params, "rooms.agenda_advance")?;
            input.now = None;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::AgendaAdvance {
                    caller: caller.clone(),
                    input: input.clone(),
                },
                || store.agenda_advance_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn adjourn(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsAdjourn,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: AdjournRoomInput = decode(params, "rooms.adjourn")?;
            input.now = None;
            hub_writes::state(
                store,
                &room_id,
                &caller,
                last_route,
                HubRoomCommand::Adjourn {
                    chair: caller.clone(),
                    input: input.clone(),
                },
                || store.adjourn_with_events(&room_id, &caller, &input),
            )
        },
    )
}

pub(crate) fn ack(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsAck,
        params,
        store,
        context,
        |params, caller, operator, last_route, _caller_directory| {
            let room_id = room_id_param(&params)?;
            let mut input: AckRoomInput = decode(params, "rooms.ack")?;
            input.now = None;
            let mut out = mutating_snapshot(store, &room_id, &caller, last_route, || {
                store.ack_with_operator(&room_id, &caller, &input, operator.as_ref())
            })?;
            let committed_cursor = committed_ack_cursor(&out, &caller);
            out.retire_hint = Some(RoomHintRetire {
                member: caller,
                room_id,
                watermark_seq: committed_cursor,
            });
            Ok(out)
        },
    )
}

pub(crate) fn mark_read(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsMarkRead,
        params,
        store,
        context,
        |params, _caller, operator, _last_route, _caller_directory| {
            if operator.is_none() {
                return Err(OpError {
                    detail: None,
                    code: "observer_carrier_required",
                    message: "marking the person's room read requires an operator route".into(),
                    retry_after_ms: None,
                });
            }
            // The person's read position, shared by the phone and the desktop
            // app so a room read on one device is read on the other. It is
            // kept apart from rooms.ack: acknowledging changes delivery state,
            // reading a room never does. The reply is plain data, not a room
            // snapshot, because no room event is appended.
            let room_id = room_id_param(&params)?;
            let input: MarkRoomReadInput = decode(params, "rooms.mark_read")?;
            let outcome = store
                .mark_room_read(&room_id, input.through_seq)
                .map_err(room_err)?;
            Ok(RoomDispatchResult {
                value: to_value(outcome)?,
                retire_hint: None,
            })
        },
    )
}

pub(crate) fn repair(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsRepair,
        params,
        store,
        context,
        |params, _caller, operator, _last_route, _caller_directory| {
            operator::repair_or_dismiss(false, params, store, operator.as_ref())
        },
    )
}

pub(crate) fn dismiss_rejected(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsDismissRejected,
        params,
        store,
        context,
        |params, _caller, operator, _last_route, _caller_directory| {
            operator::repair_or_dismiss(true, params, store, operator.as_ref())
        },
    )
}

pub(crate) fn read(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsRead,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            // Reading the room through the caller's own member cursor needs the
            // agent a live registry session resolves to, for the member projection.
            let room_id = room_id_param(&params)?;
            let caller_agent_id = current_agent_id(store, &caller)?;
            refresh_route(store, &caller, Some(&room_id), last_route)?;
            let input: ReadRoomInput = decode(params, "rooms.read")?;
            let read: RoomRead = store.read(&room_id, &caller, &input).map_err(room_err)?;
            let served_seq = read.served_seq;
            Ok(RoomDispatchResult {
                value: {
                    let caller_member =
                        resolved_caller_member(&read.snapshot, &caller, caller_agent_id.as_deref())
                            .cloned();
                    let mut value = read_value(read, caller_member.as_ref())?;
                    let pending = store
                        .room_pending_writes(&room_id, &caller)
                        .map_err(room_err)?;
                    if !pending.is_empty() {
                        value["pending"] = to_value(pending)?;
                    }
                    value
                },
                retire_hint: Some(RoomHintRetire {
                    member: caller,
                    room_id,
                    watermark_seq: served_seq,
                }),
            })
        },
    )
}

// Observer reads leave the member's route and delivery cursor untouched.
pub(crate) fn read_for_user(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsReadForUser,
        params,
        store,
        context,
        |params, caller, operator, _last_route, _caller_directory| {
            read_wire::app_read(params, store, &caller, operator.is_some())
        },
    )
}

pub(crate) fn list(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsList,
        params,
        store,
        context,
        |params, caller, _operator, last_route, _caller_directory| {
            refresh_route(store, &caller, None, last_route)?;
            let kind = match params.get("kind").and_then(Value::as_str) {
                Some(value) => Some(
                    RoomKind::parse(value)
                        .ok_or_else(|| invalid(format!("bad room kind '{value}'")))?,
                ),
                None => None,
            };
            Ok(RoomDispatchResult {
                value: to_value(
                    store
                        .list_rooms_for_member_kind(&caller, kind)
                        .map_err(room_err)?,
                )?,
                retire_hint: None,
            })
        },
    )
}

pub(crate) fn list_for_user(
    params: Value,
    store: &SharedStore,
    context: &StoreContext<'_>,
) -> Result<RoomDispatchResult, OpError> {
    with_admission(
        Op::RoomsListForUser,
        params,
        store,
        context,
        |params, caller, operator, _last_route, _caller_directory| {
            // USER-scoped fleet-wide listing for observer surfaces (the user's
            // phone): no membership requirement and no route refresh, mirroring
            // ask.list_pending_for_user's scoping. Access control is the
            // operator route check in CoreHandler, before dispatch.
            let kind = match params.get("kind").and_then(Value::as_str) {
                Some(value) => Some(
                    RoomKind::parse(value)
                        .ok_or_else(|| invalid(format!("bad room kind '{value}'")))?,
                ),
                None => None,
            };
            Ok(RoomDispatchResult {
                value: read_wire::app_list_value(store, kind, &caller, operator.is_some())?,
                retire_hint: None,
            })
        },
    )
}

#[cfg(test)]
mod tests;
