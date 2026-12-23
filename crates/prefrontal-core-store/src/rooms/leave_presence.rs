//! Leave by verified agent identity, and which seated agents have left a room.

use super::*;

pub(super) fn require_leaving_member(
    conn: &Connection,
    room_id: &str,
    caller: &RoomIdentity,
    agent_id: Option<&str>,
    operator: bool,
) -> rusqlite::Result<RoomMemberRecord> {
    if operator {
        return require_member(conn, room_id, caller);
    }
    let member = if let Some(agent_id) = agent_id {
        match load_member_by_agent_id(conn, room_id, agent_id)? {
            Some(member) => Some(member),
            None => load_member_by_residence(conn, room_id, caller, true)?,
        }
    } else {
        load_member(conn, room_id, caller)?
    };
    match member {
        Some(member) if member.identity.is_pending_seat() => {
            sql_bail(RoomStoreErrorCode::UnknownMember, PENDING_SEAT_MESSAGE)
        }
        Some(member) => Ok(member),
        None => sql_bail(
            RoomStoreErrorCode::UnknownMember,
            "You have no seat in this room, so there is nothing to leave.",
        ),
    }
}

pub(super) fn fold_latest_member_presence(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
) -> rusqlite::Result<BTreeMap<String, Option<RoomIdentity>>> {
    let mut presence_keys = PresenceKeys::new(conn, room_id);
    let mut latest = BTreeMap::new();
    for event in events {
        if matches!(event.kind, RoomEventKind::Enter | RoomEventKind::Leave) {
            if let Some(author) = event.author.as_member_key() {
                let key = presence_keys.key(event, &author)?;
                latest.insert(key, (event.kind == RoomEventKind::Enter).then_some(author));
            }
        }
    }
    Ok(latest)
}

pub(crate) fn departed_room_agents(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
    members: &[RoomMemberRecord],
) -> rusqlite::Result<BTreeSet<String>> {
    let history = fold_latest_member_presence(conn, room_id, events)?;
    Ok(departed_agents(&history, members))
}

pub(super) fn departed_agents(
    history: &BTreeMap<String, Option<RoomIdentity>>,
    members: &[RoomMemberRecord],
) -> BTreeSet<String> {
    members
        .iter()
        .filter(|member| history.get(&member_key_text(member)) == Some(&None))
        .filter_map(|member| member.agent_id.clone())
        .collect()
}
