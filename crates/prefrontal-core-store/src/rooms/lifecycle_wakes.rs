//! Hub-replay-aware lifecycle wakes and raised-hand obligation holder checks. On a
//! shared hub only the holder of the local inbox or chair seat creates these
//! rows, so replaying a replicated event never duplicates them. Rebuilding a
//! damaged room replays its old events too: the inbox receipt stops a second
//! notice, and an event older than the receipts are kept makes none
//! (`hub_apply::told_before`).

use super::*;

pub(super) fn insert_lifecycle_wake_intents(
    conn: &Connection,
    room_id: &str,
    event: &RoomEventRecord,
    now: i64,
) -> rusqlite::Result<()> {
    if !matches!(
        event.kind,
        RoomEventKind::Starting | RoomEventKind::Adjourn | RoomEventKind::Cancelled
    ) || hub_apply::told_before()
    {
        return Ok(());
    }

    let room = require_room(conn, room_id)?;
    for member in load_members(conn, room_id)? {
        // A shared seat can still name an old session. Use the agent id to
        // find the member's current local inbox, rather than looking up that session.
        let agent_id = if hub_apply::is_replaying() {
            let agent_id = match member.agent_id {
                Some(id) => Some(id),
                None => live_agent_id_for_residence(conn, &member.identity)?,
            };
            let Some(agent_id) = agent_id else { continue };
            if !holds_room_head(conn, &agent_id)? {
                continue;
            }
            agent_id
        } else {
            let Ok(crate::inbox::InboxTarget::Head(agent_id)) =
                crate::inbox::resolve_session_target_tx(conn, None, &member.identity.session_id)?
            else {
                continue;
            };
            agent_id
        };
        insert_member_notice(conn, &room, &agent_id, event.seq, event.kind.as_str(), now)?;
    }
    Ok(())
}

pub(super) fn insert_member_notice(
    conn: &Connection,
    room: &RoomRecord,
    agent_id: &str,
    seq: i64,
    kind: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let room_id = &room.room_id;
    let text = format!(
        "Room '{}' ({}) has a {} event at seq {}. Call rooms.read to catch up.",
        room.title, room_id, kind, seq,
    );
    crate::inbox::adopt_d::insert_lifecycle_conn(conn, room_id, agent_id, seq, text, now)?;
    Ok(())
}

fn holds_room_head(conn: &Connection, agent_id: &str) -> rusqlite::Result<bool> {
    crate::inbox::claim::residence(conn, &crate::inbox::InboxTarget::Head(agent_id.into()))
        .map(|residence| residence.is_some())
}

/// Whether the hand in the hub record being applied is news for a chair held here.
pub(super) fn tells_room_chair(conn: &Connection, room_id: &str) -> rusqlite::Result<bool> {
    if hub_apply::told_before() {
        return Ok(false);
    }
    let chair: Option<String> = conn.query_row(
        "SELECT agent_id FROM room_members WHERE room_id=?1 AND role='chair' AND agent_id IS NOT NULL",
        [room_id], |row| row.get(0),
    ).optional()?;
    match chair {
        Some(agent_id) => holds_room_head(conn, &agent_id),
        None => Ok(false),
    }
}
