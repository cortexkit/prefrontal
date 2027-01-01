//! Posts and meeting changes of shared rooms that a head missed before moving here.
//!
//! This computer received them while another one held the head, so it queued
//! nothing for it. The cut says how far the head has got in each room, and the
//! rest comes from this computer's own copy of the room.

use super::super::leave_presence::departed_agents;
use super::super::lifecycle_wakes::insert_member_notice;
use super::*;

const TRANSITIONS: &str = "e.kind IN ('starting','adjourn','cancelled') AND e.hub_state IS NULL";
const HAS_NOTICE: &str = "EXISTS(SELECT 1 FROM inbox_receipt i
    WHERE i.principal='core' AND i.delegated_source='room_lifecycle' AND i.target_kind='head'
      AND i.target_id=?3 AND i.idempotency_key='room_lifecycle:'||e.room_id||':'||e.seq||':'||?3)";

fn arrived_lifecycle(
    tx: &Connection,
    agent: &str,
    hub: Option<&str>,
) -> rusqlite::Result<BTreeMap<String, u64>> {
    let json: Option<String> = tx
        .prepare_cached(
            "SELECT CASE WHEN json_extract(c.header_json,'$.rooms_told.hub_id') IS ?2
                          AND json_extract(c.header_json,'$.cut_id')=c.cut_id
                         THEN json_extract(c.header_json,'$.rooms_told.lifecycle_through') END
             FROM agent_move_incoming i JOIN agent_move_cut c USING(cut_id)
             WHERE i.agent_id=?1 AND i.phase IN ('adopting','done')
             ORDER BY json_extract(c.header_json,'$.entorhinal_epoch') DESC LIMIT 1",
        )?
        .query_row(params![agent, hub], |r| r.get(0))
        .optional()?
        .flatten();
    json.map(|json| serde_json::from_str(&json).map_err(crate::agent_move::json_error))
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(crate) fn lifecycle_watermarks(
    tx: &Connection,
    agent: &str,
    hub: Option<&str>,
    rooms: &BTreeMap<String, u64>,
) -> rusqlite::Result<BTreeMap<String, u64>> {
    let prior = arrived_lifecycle(tx, agent, hub)?;
    let mut last = tx.prepare_cached(&format!(
        "SELECT coalesce(max(e.hub_seq),0) FROM room_events e WHERE e.room_id=?1
           AND {TRANSITIONS} AND (?2=0 OR {HAS_NOTICE})",
    ))?;
    let mut pending = tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM room_hub_told WHERE agent_id=?1 AND room_id=?2 AND catch_up=1)",
    )?;
    let mut is_meeting = tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id=?1 AND mode='meeting' AND hub_mode<>'local')",
    )?;
    let mut watermarks = BTreeMap::new();
    for room in rooms.keys() {
        let inherited = prior.get(room).copied();
        if inherited.is_none() && !is_meeting.query_row([room], |r| r.get::<_, bool>(0))? {
            continue;
        }
        // A second move can freeze before the first has caught up. Don't count
        // an event from the local transcript unless it already made a notice.
        let unfinished = inherited.is_some()
            && pending.query_row(params![agent, room], |r| r.get::<_, bool>(0))?;
        let local: u64 = last.query_row(params![room, unfinished, agent], |r| {
            crate::sql_int::get(r, 0)
        })?;
        watermarks.insert(room.clone(), local.max(inherited.unwrap_or(0)));
    }
    Ok(watermarks)
}

/// Queue the untold changes of every shared room that is readable here. A room
/// that is missing or incomplete keeps its mark and is caught up once it is.
pub(crate) fn catch_up(tx: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    let rooms = tx
        .prepare_cached(
            "SELECT c.room_id,c.hub_seq FROM room_hub_told c JOIN rooms r USING(room_id)
             WHERE c.agent_id=?1 AND c.catch_up=1 AND r.hub_mode='hub'",
        )?
        .query_map([agent], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<Vec<(String, i64)>>>()?;
    if rooms.is_empty() {
        return Ok(());
    }
    let lifecycle = arrived_lifecycle(tx, agent, crate::room_hub::current_hub_id(tx)?.as_deref())?;
    for (room, told) in rooms {
        catch_up_room(tx, agent, &room, told, now)?;
        if let Some(&through) = lifecycle.get(&room) {
            catch_up_lifecycle(tx, agent, &room, through, now)?;
        }
        tx.execute(
            "UPDATE room_hub_told SET catch_up=0 WHERE agent_id=?1 AND room_id=?2",
            params![agent, room],
        )?;
    }
    Ok(())
}

fn catch_up_lifecycle(
    tx: &Connection,
    agent: &str,
    room_id: &str,
    through: u64,
    now: i64,
) -> rusqlite::Result<()> {
    let changes = tx
        .prepare_cached(&format!(
            "SELECT e.seq,e.kind FROM room_events e JOIN rooms r USING(room_id)
          WHERE e.room_id=?1 AND e.hub_seq>?2 AND e.seq>r.hub_history_through_seq AND {TRANSITIONS}
            AND EXISTS(SELECT 1 FROM room_members WHERE room_id=?1 AND agent_id=?3)
            AND NOT {HAS_NOTICE} ORDER BY e.seq",
        ))?
        .query_map(
            params![room_id, crate::sql_int::bind(through)?, agent],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !changes.is_empty() {
        let room = require_room(tx, room_id)?;
        for (seq, kind) in changes {
            insert_member_notice(tx, &room, agent, seq, &kind, now)?;
        }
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
