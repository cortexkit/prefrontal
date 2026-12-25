use super::*;
use prefrontal_core::rooms::types::RoomEventKind;
use prefrontal_core_store::{AppRoomRead, RoomPostComputer};
use std::collections::BTreeMap;

fn app_watch_caller(
    params: &Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<(RoomIdentity, bool), OpError> {
    require_resolved_attestation(params.get("attest"), &[])?;
    if let Ok(room_id) = room_id_param(params) {
        store
            .reject_archived_board_room(&room_id)
            .map_err(room_err)?;
    }
    let caller = caller(params)?;
    let operator = operator_room_caller(params, store)?.is_some();
    caller_directory(params, route_project_root)?;
    Ok((caller, operator))
}

/// Render events on demand from the snapshot that supplied the notice's room state.
pub(crate) fn dispatch_room_posts_read<T>(
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    read: impl FnOnce(
        Value,
        &[RoomMemberRecord],
        &mut dyn Iterator<Item = Result<Value, OpError>>,
    ) -> Result<T, OpError>,
) -> Result<T, OpError> {
    let (caller, operator) = app_watch_caller(&params, store, route_project_root)?;
    let room_id = room_id_param(&params)?;
    let input: ReadRoomInput = decode(params, "rooms.read_for_user")?;
    store
        .with_room_posts_for_app(&room_id, &caller, &input, operator, |room, rows| {
            let state = app_posts_state(store, room.permissions, room.pending, room.hub_room)?;
            let mut events = rows.map(|row| {
                let post = row.map_err(room_err)?;
                event_value_with_id(
                    room.mode,
                    &room.members,
                    post.event,
                    post.event_id.as_deref(),
                    post.computer.as_ref(),
                    Some(&post.seat_agent_names),
                )
            });
            read(state, &room.members, &mut events)
        })
        .map_err(room_err)?
}

/// `rooms.read_for_user`: the app's read of a room, snapshot included.
pub(super) fn app_read(
    params: Value,
    store: &SharedStore,
    caller: &RoomIdentity,
    operator: bool,
) -> Result<RoomDispatchResult, OpError> {
    let room_id = room_id_param(&params)?;
    let input: ReadRoomInput = decode(params, "rooms.read_for_user")?;
    let app = store
        .read_room_for_app(&room_id, caller, &input, operator)
        .map_err(room_err)?;
    Ok(RoomDispatchResult {
        value: app_read_value(store, app)?,
        retire_hint: None,
    })
}

pub(super) fn read_event_value(mode: RoomKind, event: RoomEventRecord) -> Result<Value, OpError> {
    let actionable = room_event_is_actionable_in_mode(mode, event.kind);
    let target_seq = if event.kind == RoomEventKind::Signal {
        event.body["targetSeq"].as_i64()
    } else {
        None
    };
    let mut value = to_value(event)?;
    value["actionable"] = Value::Bool(actionable);
    if let Some(seq) = target_seq {
        value["targetSeq"] = json!(seq);
    }
    Ok(value)
}

// Events carry backend-determined actionability, and the snapshot carries
// the backend-resolved caller member.
pub(super) fn read_value(
    read: RoomRead,
    caller_member: Option<&RoomMemberRecord>,
) -> Result<Value, OpError> {
    read_value_with_ids(read, caller_member, |_| None, |_| None, None)
}

pub(super) fn app_read_value(store: &SharedStore, app: AppRoomRead) -> Result<Value, OpError> {
    let mut value = read_value_with_ids(
        app.read,
        None,
        |seq| app.event_ids.get(&seq).map(String::as_str),
        |seq| app.computers.get(&seq),
        Some(&app.seat_agent_names),
    )?;
    if !app.pending.is_empty() {
        value["pending"] = to_value(app.pending)?;
    }
    if let Some(fault) = app.hub_fault {
        value["snapshot"]["room"]["hubFault"] = to_value(fault)?;
    }
    value["canPost"] = json!(app.permissions.can_post);
    value["canAck"] = json!(app.permissions.can_ack);
    if app.hub_room {
        attach_hub_state(&mut value, store);
    }
    Ok(value)
}

fn app_posts_state(
    store: &SharedStore,
    permissions: prefrontal_core_store::RoomPermissions,
    pending: Vec<prefrontal_core_store::room_hub::RoomPendingWrite>,
    hub_room: bool,
) -> Result<Value, OpError> {
    let mut value = json!({
        "canPost": permissions.can_post,
        "canAck": permissions.can_ack,
    });
    if !pending.is_empty() {
        value["pending"] = to_value(pending)?;
    }
    if hub_room {
        attach_hub_state(&mut value, store);
    }
    Ok(value)
}

#[cfg(test)]
pub(crate) fn app_posts_value(
    store: &SharedStore,
    posts: prefrontal_core_store::AppRoomPostsRead,
) -> Result<Value, OpError> {
    let events = events_value(
        &posts.events,
        posts.mode,
        &posts.members,
        |seq| posts.event_ids.get(&seq).map(String::as_str),
        |seq| posts.computers.get(&seq),
        Some(&posts.seat_agent_names),
    )?;
    let mut value = app_posts_state(store, posts.permissions, posts.pending, posts.hub_room)?;
    value["events"] = json!(events);
    value["servedSeq"] = json!(posts.served_seq);
    Ok(value)
}

pub(super) fn app_list_value(
    store: &SharedStore,
    kind: Option<RoomKind>,
    caller: &RoomIdentity,
    operator: bool,
) -> Result<Value, OpError> {
    let (rooms, pending) = store
        .list_rooms_for_app(kind, caller, operator)
        .map_err(room_err)?;
    let rows = rooms
        .into_iter()
        .map(|(room, permissions)| app_list_row(room, &permissions))
        .collect::<Result<Vec<_>, OpError>>()?;
    let mut value = json!({"rooms": rows});
    if !pending.is_empty() {
        value["pending"] = to_value(pending)?;
    }
    attach_hub_state(&mut value, store);
    Ok(value)
}

/// One `rooms.list_for_user` row: the listing row with the caller's permissions.
fn app_list_row(
    room: prefrontal_core::rooms::UserRoomListRow,
    permissions: &prefrontal_core_store::RoomPermissions,
) -> Result<Value, OpError> {
    let mut row = to_value(room)?;
    row["canPost"] = json!(permissions.can_post);
    row["canAck"] = json!(permissions.can_ack);
    Ok(row)
}

/// One listed room for the app's room-list watch: its listing fingerprint, and
/// its `rooms.list_for_user` row when the store listed it again.
pub(crate) struct RoomListWatchEntry {
    pub(crate) room_id: String,
    pub(crate) fingerprint: blake3::Hash,
    pub(crate) row: Option<Value>,
}

/// `rooms.list_for_user` for the app's room-list watch, which keeps the rows it
/// was last served with their fingerprints (`previous`) and knows which tables
/// changed since. It makes the checks `dispatch_with_attestation` makes before
/// listing rooms for `rooms.list_for_user` (attestation references, the room,
/// the caller, an operator route's display name and device, the caller
/// directory, the kind), lists
/// again only rooms whose fingerprint moved (`room_list_watch_page`), and
/// returns the rooms as entries in the listing's order beside a value with the
/// listing's `pending` and `hub` fields.
pub(crate) fn room_list_watch_read(
    params: &Value,
    store: &SharedStore,
    previous: &std::collections::HashMap<String, blake3::Hash>,
    changed: &std::collections::BTreeSet<String>,
) -> Result<(Vec<RoomListWatchEntry>, Value), OpError> {
    let (caller, operator) = app_watch_caller(params, store, None)?;
    let kind = match params.get("kind").and_then(Value::as_str) {
        Some(value) => Some(
            RoomKind::parse(value).ok_or_else(|| invalid(format!("bad room kind '{value}'")))?,
        ),
        None => None,
    };
    let (rows, pending) = store
        .room_list_watch_page(kind, &caller, operator, previous, changed)
        .map_err(room_err)?;
    let entries = rows
        .into_iter()
        .map(|row| {
            Ok(RoomListWatchEntry {
                row: row
                    .listed
                    .map(|(room, permissions)| app_list_row(room, &permissions))
                    .transpose()?,
                room_id: row.room_id,
                fingerprint: row.fingerprint,
            })
        })
        .collect::<Result<Vec<_>, OpError>>()?;
    let mut value = json!({});
    if !pending.is_empty() {
        value["pending"] = to_value(pending)?;
    }
    attach_hub_state(&mut value, store);
    Ok((entries, value))
}

fn attach_hub_state(value: &mut Value, store: &SharedStore) {
    if let Some(state) = store.room_hub_unavailable() {
        if let Some(entries) = value.get_mut("pending").and_then(Value::as_array_mut) {
            for entry in entries {
                if entry["state"] == "sending" {
                    entry["waiting"] = json!(state);
                }
            }
        }
        value["hub"] = json!({"state": state});
    }
}

fn read_value_with_ids<'a>(
    read: RoomRead,
    caller_member: Option<&RoomMemberRecord>,
    event_id: impl Fn(i64) -> Option<&'a str>,
    computer: impl Fn(i64) -> Option<&'a RoomPostComputer>,
    seat_agent_names: Option<&BTreeMap<String, String>>,
) -> Result<Value, OpError> {
    let events = events_value(
        &read.events,
        read.snapshot.room.mode,
        &read.snapshot.members,
        event_id,
        computer,
        seat_agent_names,
    )?;
    Ok(json!({
        "snapshot": snapshot_value(&read.snapshot, caller_member)?,
        "events": events,
        "servedSeq": read.served_seq,
    }))
}

/// Each event as the reads serve it: its actionability in `mode`, its app
/// event id when it has one, the computer of a post by an agent when it is
/// known, and for a flow's post the author's member name.
fn events_value<'a>(
    events: &[RoomEventRecord],
    mode: RoomKind,
    members: &[RoomMemberRecord],
    event_id: impl Fn(i64) -> Option<&'a str>,
    computer: impl Fn(i64) -> Option<&'a RoomPostComputer>,
    seat_agent_names: Option<&BTreeMap<String, String>>,
) -> Result<Vec<Value>, OpError> {
    events
        .iter()
        .cloned()
        .map(|event| {
            let id = event_id(event.seq);
            let computer = computer(event.seq);
            event_value_with_id(mode, members, event, id, computer, seat_agent_names)
        })
        .collect()
}

fn event_value_with_id(
    mode: RoomKind,
    members: &[RoomMemberRecord],
    event: RoomEventRecord,
    event_id: Option<&str>,
    computer: Option<&RoomPostComputer>,
    seat_agent_names: Option<&BTreeMap<String, String>>,
) -> Result<Value, OpError> {
    let label = event
        .body
        .pointer("/via_flow/flow_id")
        .and_then(Value::as_str)
        .map(|flow| {
            let identity = event.author.as_member_key();
            let member = members
                .iter()
                .find(|member| Some(&member.identity) == identity.as_ref());
            let name = member
                .and_then(|member| {
                    member
                        .display_name
                        .as_deref()
                        .or(member.agent_id.as_deref())
                })
                .or_else(|| {
                    identity
                        .as_ref()
                        .map(|identity| identity.session_id.as_str())
                })
                .unwrap_or("system");
            format!("{name} (flow {flow})")
        });
    let mut value = read_event_value(mode, event)?;
    if let Some(id) = event_id {
        value["eventId"] = json!(id);
    }
    if let Some(computer) = computer {
        value["author"]["computer"] = to_value(computer)?;
    }
    if let Some(label) = label {
        value["authorLabel"] = json!(label);
    }
    if let Some(names) = seat_agent_names {
        if let Some(label) = label_seat_address(&mut value["author"], names, members) {
            value["authorLabel"] = json!(label);
        }
        if let Some(target) = value["body"].get_mut("target") {
            if let Some(label) = label_seat_address(target, names, members) {
                value["targetLabel"] = json!(label);
            }
        }
    }
    Ok(value)
}

/// Keep the stored address for app decoders. Apps can render the agent's
/// registry name instead of displaying the internal session identifier.
fn label_seat_address(
    address: &mut Value,
    names: &BTreeMap<String, String>,
    members: &[RoomMemberRecord],
) -> Option<String> {
    if address["harness"] != prefrontal_core::rooms::PENDING_ROOM_SEAT_HARNESS {
        return None;
    }
    let agent = address["sessionId"].as_str()?.to_owned();
    let label = names.get(&agent).cloned().or_else(|| {
        members
            .iter()
            .find(|member| member.agent_id.as_ref() == Some(&agent))?
            .display_name
            .clone()
    });
    address["agentId"] = json!(agent);
    label
}

pub(super) fn mutation_value(
    snapshot: &RoomSnapshot,
    events: &[RoomEventRecord],
    grant: Option<&GrantStageOutcome>,
    caller_member: Option<&RoomMemberRecord>,
) -> Result<Value, OpError> {
    let mut value = json!({
        "ok": true,
        "snapshot": snapshot_value(snapshot, caller_member)?,
        "events": to_value(events)?,
    });
    if let Some(grant) = grant {
        let grant_value = json!({
            "target": to_value(&grant.target)?,
            "generation": grant.generation,
            "grantSeq": grant.grant_seq,
            "deduped": grant.deduped,
        });
        value["grant"] = grant_value;
        value["target"] = to_value(&grant.target)?;
        value["generation"] = json!(grant.generation);
        value["grantSeq"] = json!(grant.grant_seq);
        value["deduped"] = json!(grant.deduped);
    }
    Ok(value)
}
