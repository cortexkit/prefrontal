use super::*;
use crate::room_residence_identity::author_agent;

/// `attested_operator` is true only for calls from the operator's own device.
pub(super) fn ensure_controller(
    room: &RoomRecord,
    member: &RoomMemberRecord,
    attested_operator: bool,
) -> rusqlite::Result<()> {
    let allowed = match room.mode {
        RoomKind::Meeting => member.role.can_control_room(),
        RoomKind::Channel => {
            member.identity == room.created_by
                || (attested_operator && member.identity == operator_identity())
        }
        RoomKind::Board => member.identity == room.created_by,
    };
    if allowed {
        Ok(())
    } else {
        sql_bail(
            RoomStoreErrorCode::Forbidden,
            match room.mode {
                RoomKind::Meeting => "only chair or human can perform this room operation",
                RoomKind::Channel => "only the channel creator can perform this operation",
                RoomKind::Board => "only the board owner can perform this operation",
            },
        )
    }
}

pub(super) fn ensure_invite_controller(
    conn: &Connection,
    room: &RoomRecord,
    member: &RoomMemberRecord,
    attested_operator: bool,
) -> rusqlite::Result<()> {
    if room.mode == RoomKind::Channel && member.role == RoomMemberRole::Chair {
        return Ok(());
    }
    match ensure_controller(room, member, attested_operator) {
        Err(_) if room.mode == RoomKind::Channel => channel_invite_refusal(conn, room),
        result => result,
    }
}

fn agent_name(
    conn: &Connection,
    room_id: &str,
    identity: &RoomIdentity,
) -> rusqlite::Result<Option<String>> {
    let Some(agent_id) = author_agent(conn, room_id, identity)? else {
        return Ok(None);
    };
    conn.query_row(
        "SELECT name FROM agent WHERE agent_id = ?1",
        [agent_id],
        |row| row.get(0),
    )
    .optional()
}

pub(super) fn channel_invite_refusal(conn: &Connection, room: &RoomRecord) -> rusqlite::Result<()> {
    let creator =
        agent_name(conn, &room.room_id, &room.created_by)?.unwrap_or_else(|| "unknown".to_string());
    let mut statement = conn.prepare("SELECT harness, session_id FROM room_members WHERE room_id = ?1 AND role = 'chair' ORDER BY harness, session_id")?;
    let chairs = statement
        .query_map([&room.room_id], |row| {
            Ok(RoomIdentity::new(
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let names = chairs
        .iter()
        .map(|chair| {
            agent_name(conn, &room.room_id, chair)
                .map(|name| name.unwrap_or_else(|| "unknown".to_string()))
        })
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let chairs = if names.is_empty() {
        "unknown".to_string()
    } else {
        names.join(", ")
    };
    sql_bail(
        RoomStoreErrorCode::Forbidden,
        format!("Only this channel's creator or its chair can invite members. Creator agent: {creator}; chair agent: {chairs}. Ask one of them to send the invite."),
    )
}

/// Probe-room admission check for local writes: runner probe metadata belongs
/// to the computer handling the call, so a replica replaying hub commands must
/// not reject a membership mix that other computers already apply.
pub(super) fn check_local_probe_room_membership(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<()> {
    // Runner probe metadata belongs to the computer handling the call. A
    // replica must not reject a hub command that other computers apply.
    if hub_apply::is_replaying() {
        return Ok(());
    }
    crate::runner_head::check_probe_room_membership(conn, Some(room_id), &[])
        .map_err(sql_room_error)
}

/// A new member starts at the room's newest post, so joining an existing room
/// delivers only what is posted from then on. Earlier posts stay readable with
/// `room_wait`, but they never arrive as wakes: starting the member at 0 used
/// to deliver a room's whole history to every newcomer as unread posts.
pub(super) fn insert_member(
    conn: &Connection,
    room_id: &str,
    input: &RoomInviteeInput,
    rsvp: RoomRsvp,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO room_members (room_id, harness, session_id, agent_id, display_name, role, rsvp, ack_cursor, signal_watermark, served_seq, last_route, created_at, updated_at, member_key)
         SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, newest, newest, newest, ?8, ?9, ?9, ?10
         FROM (SELECT COALESCE(MAX(seq), 0) AS newest FROM room_events WHERE room_id = ?1)",
        params![
            room_id,
            input.identity.harness,
            input.identity.session_id,
            input.agent_id,
            input.display_name,
            input.role.as_str(),
            rsvp.as_str(),
            input.last_route,
            now,
            seat_key(input.agent_id.as_deref(), &input.identity),
        ],
    )?;
    Ok(())
}
