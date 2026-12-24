//! Posts of shared rooms that a head has not been told when it moves here.
//!
//! This computer received them while another one held the head, so it queued
//! nothing for it. The cut says how far the head has got in each room, and the
//! rest comes from this computer's own copy of the room.

use super::super::leave_presence::departed_agents;
use super::*;

/// Queue the untold posts of every shared room that is readable here. A room
/// that is missing or incomplete keeps its mark and is caught up once it is.
pub(crate) fn catch_up(tx: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    let rooms = tx
        .prepare_cached(
            "SELECT c.room_id,c.hub_seq FROM room_hub_told c JOIN rooms r USING(room_id)
             WHERE c.agent_id=?1 AND c.catch_up=1 AND r.hub_mode='hub'",
        )?
        .query_map([agent], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<Vec<(String, i64)>>>()?;
    for (room, told) in rooms {
        catch_up_room(tx, agent, &room, told, now)?;
        tx.execute(
            "UPDATE room_hub_told SET catch_up=0 WHERE agent_id=?1 AND room_id=?2",
            params![agent, room],
        )?;
    }
    Ok(())
}

fn catch_up_room(
    tx: &Connection,
    agent: &str,
    room_id: &str,
    told: i64,
    now: i64,
) -> rusqlite::Result<()> {
    // History from before the room was shared has no number and is never told
    // on another computer.
    tx.prepare_cached(&format!(
        "WITH head AS MATERIALIZED (SELECT coalesce(max(seq),0) AS n FROM room_events
           WHERE room_id=?1 AND coalesce(hub_seq,0)<=?3 AND hub_state IS NULL)
         UPDATE room_members AS m SET {},fold_opened_at=NULL,fold_flush_at=NULL,
           digest_low_seq=NULL,digest_high_seq=NULL,digest_folded_seqs=NULL,digest_addressed_count=NULL
         FROM head WHERE m.room_id=?1 AND m.agent_id=?2",
        crate::room_hub::wakes::ADVANCE
    ))?
    .execute(params![room_id, agent, told])?;
    let untold = tx
        .prepare_cached(
            "SELECT e.seq,e.hub_seq FROM room_events e JOIN rooms r USING(room_id)
             WHERE e.room_id=?1 AND e.kind='post' AND e.hub_state IS NULL AND e.hub_seq IS NOT NULL
               AND e.seq>r.hub_history_through_seq
               AND e.seq>(SELECT min(max(ack_cursor,served_seq,inbox_delivered_seq))
                          FROM room_members WHERE room_id=?1 AND agent_id=?2)",
        )?
        .query_map(params![room_id, agent], |r| {
            Ok((r.get(0)?, crate::sql_int::get(r, 1)?))
        })?
        .collect::<rusqlite::Result<BTreeMap<i64, u64>>>()?;
    if untold.is_empty() {
        return Ok(());
    }
    let events = load_events(tx, room_id)?;
    let snapshot = snapshot_from_records(
        tx,
        require_room(tx, room_id)?,
        load_registry_named_members(tx, room_id)?,
        &events,
    )?;
    // Who had left the room is decided as of each post, as when it arrived.
    let mut presence_keys = PresenceKeys::new(tx, room_id);
    let mut presence = BTreeMap::new();
    for (index, event) in events.iter().enumerate() {
        if matches!(event.kind, RoomEventKind::Enter | RoomEventKind::Leave) {
            if let Some(author) = event.author.as_member_key() {
                let key = presence_keys.key(event, &author)?;
                presence.insert(key, (event.kind == RoomEventKind::Enter).then_some(author));
            }
        }
        if let Some(hub_seq) = untold.get(&event.seq) {
            crate::wake_delivery::enqueue_hub_room_post_for_conn(
                tx,
                &snapshot,
                &departed_agents(&presence, &snapshot.members),
                &events[..=index],
                event,
                agent,
                *hub_seq,
                now,
            )?;
        }
    }
    Ok(())
}
