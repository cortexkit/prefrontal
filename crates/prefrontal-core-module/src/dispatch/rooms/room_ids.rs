//! Room ids as callers write them: the stored form of an id, and what to answer
//! a caller who gave something else, such as the room's title.

use super::*;

/// A room minted from a host call id stores that id percent-encoded, so a
/// caller holding the decoded spelling (`rm_x:1`) would miss the stored
/// `rm_x%3A1`. Encode exactly the bytes `encoded_resource_id` encodes and
/// keep existing `%XX` sequences, which leaves stored ids unchanged.
pub(crate) fn canonical_room_id(room_id: &str) -> String {
    let mut canonical = String::with_capacity(room_id.len());
    for byte in room_id.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')' | b'%'
            )
        {
            canonical.push(byte as char);
        } else {
            canonical.push_str(&format!("%{byte:02X}"));
        }
    }
    canonical
}

/// What a caller who named a room that doesn't exist needs to go on: the id of
/// its own room with that title, or where to find the ids. `None` when `given`
/// is the id of a stored room, so a refusal with another cause keeps its own
/// text. A room the caller isn't in, or has left, is never named: its title and
/// id are for its members.
pub(crate) fn message(store: &SharedStore, caller: &RoomIdentity, given: &str) -> Option<String> {
    let given = given.trim();
    let stored = store.room_mode(&canonical_room_id(given)).ok()?;
    if stored.is_some_and(|mode| mode != RoomKind::Board) {
        return None;
    }
    let titled = store
        .list_rooms_for_member(caller)
        .ok()?
        .into_iter()
        .filter(|row| row.room.title == given)
        .filter(|row| {
            store
                .room_member_has_left(&row.room.room_id, &row.member)
                .is_ok_and(|left| !left)
        })
        .collect::<Vec<_>>();
    Some(match titled.as_slice() {
        [only] => format!(
            "No room has the id \"{given}\". The room \"{}\" has the id {}.",
            only.room.title, only.room.room_id
        ),
        _ => format!(
            "No room has the id \"{given}\". room(action=\"list\") shows your rooms with their ids."
        ),
    })
}

/// [`message`] for a `room` action, whose input holds the id as the caller wrote it.
fn explain(mut error: OpError, params: &Value, store: &SharedStore) -> OpError {
    if error.code != RoomStoreErrorCode::NotFound.as_str() || params["tool"] == "meeting" {
        return error;
    }
    let explained = params["input"]["room_id"]
        .as_str()
        .zip(caller(params).ok())
        .and_then(|(given, caller)| message(store, &caller, given));
    if let Some(explained) = explained {
        error.message = explained;
    }
    error
}

pub fn dispatch_with_attestation(
    op_name: &str,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    last_route: Option<String>,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<RoomDispatchResult, OpError> {
    if op_name != "tool" {
        return dispatch_operation(
            op_name,
            params,
            store,
            route_project_root,
            last_route,
            verified,
        );
    }
    let request = params.clone();
    dispatch_operation(
        op_name,
        params,
        store,
        route_project_root,
        last_route,
        verified,
    )
    .map_err(|error| explain(without_app_facts(error), &request, store))
}

/// Store errors can carry facts for app refusals; room tools keep their
/// original details and English reply.
pub(crate) fn without_app_facts(mut error: OpError) -> OpError {
    if let Some(detail) = error.detail.as_mut().and_then(Value::as_object_mut) {
        let facts: &[&str] = match error.code {
            "invalid_state" => &["room_state"],
            "forbidden" => &["who"],
            "title_too_long" => &["most"],
            "delivery_error" => &["delivery_code", "fonso"],
            "remote_invite_requires_shared_room"
            | "remote_invite_unavailable"
            | "unknown_member"
            | "already_exists" => &["fonso"],
            _ => return error,
        };
        let mut removed = false;
        for &fact in facts {
            removed |= detail.remove(fact).is_some();
        }
        if removed && detail.is_empty() {
            error.detail = None;
        }
    }
    error
}
