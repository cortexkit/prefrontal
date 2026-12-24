use rusqlite::{params, Connection, Transaction};
use serde_json::Value;

use super::{MoveHeader, RoomsTold};

pub(crate) fn is_room(family: &str, source: &Value) -> bool {
    matches!(family, "room_post" | "room_lifecycle" | "room_fold")
        || source.get("room_fold").is_some()
}

pub(crate) fn predicate(alias: &str) -> String {
    format!("({alias}.family IN ('room_post','room_lifecycle','room_fold') OR json_type({alias}.source_json,'$.room_fold') IS NOT NULL)")
}

/// A waiting notice that a meeting in a shared room started or ended. Unlike a
/// waiting room post, which only points into this computer's copy of the room,
/// it holds its finished text, and no other computer writes one for this head.
pub(super) fn meeting_notice_predicate(alias: &str) -> String {
    format!(
        "({alias}.family='room_lifecycle' AND EXISTS(SELECT 1 FROM rooms shared
            WHERE shared.room_id=json_extract({alias}.source_json,'$.room_id') AND shared.hub_mode<>'local'))"
    )
}

pub(super) fn meeting_notice_waits(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM inbox_item i WHERE i.target_kind='head' AND i.target_id=?1
               AND i.state='pending' AND {})",
            meeting_notice_predicate("i")
        ),
        [agent],
        |r| r.get(0),
    )
}

/// How far the head has got in each shared room. Only posts that arrived count:
/// one that still waits, or was sent and never confirmed, must be told again.
pub(super) fn told(c: &Connection, agent: &str) -> rusqlite::Result<RoomsTold> {
    let through = c
        .prepare_cached(
            // A copy that lags behind the hub can hold less than the head was
            // already told on the computer it lived on before.
            "SELECT room_id,max(hub_seq) FROM (
               SELECT room_id,hub_seq FROM room_hub_told WHERE agent_id=?1
               UNION ALL
               SELECT seat.room_id,coalesce((SELECT e.hub_seq FROM room_events e
                   WHERE e.room_id=seat.room_id AND e.seq<=seat.through AND e.hub_seq IS NOT NULL
                   ORDER BY e.seq DESC LIMIT 1),0)
               FROM (SELECT m.room_id,min(max(m.ack_cursor,m.served_seq,m.inbox_delivered_seq)) AS through
                     FROM room_members m JOIN rooms r USING(room_id)
                     WHERE m.agent_id=?1 AND r.hub_mode<>'local' GROUP BY m.room_id) seat
             ) GROUP BY room_id",
        )?
        .query_map([agent], |r| Ok((r.get(0)?, crate::sql_int::get(r, 1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(RoomsTold {
        hub_id: crate::room_hub::current_hub_id(c)?,
        through,
    })
}

/// What an installed cut's room numbers are good for on this computer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoomsToldUse {
    /// The head goes on in every shared room where it stopped.
    Continues,
    /// The cut comes from a version that carries no numbers.
    Missing,
    /// The numbers belong to a hub that has been replaced since.
    OtherHub,
    /// An archive says how far the head had got when it was archived, not now.
    Archive,
}

impl RoomsToldUse {
    fn of(c: &Connection, header: &MoveHeader, cut: &str) -> rusqlite::Result<Self> {
        // An archive keeps the id of the cut it was made with.
        if header.cut_id != cut {
            return Ok(Self::Archive);
        }
        let Some(told) = &header.rooms_told else {
            return Ok(Self::Missing);
        };
        Ok(if told.hub_id == crate::room_hub::current_hub_id(c)? {
            Self::Continues
        } else {
            Self::OtherHub
        })
    }
}

/// Keep the cut's numbers until this computer sees itself hold the head. They
/// include rooms whose posts have not reached this computer yet.
pub(super) fn remember_told(
    tx: &Transaction<'_>,
    header: &MoveHeader,
    cut: &str,
) -> rusqlite::Result<RoomsToldUse> {
    let found = RoomsToldUse::of(tx, header, cut)?;
    if let (RoomsToldUse::Continues, Some(told)) = (found, &header.rooms_told) {
        let agent = &header.agent_id;
        let mut insert = tx.prepare_cached(
            "INSERT INTO room_hub_told(agent_id,room_id,hub_seq,catch_up) VALUES(?1,?2,?3,1)
             ON CONFLICT(agent_id,room_id) DO UPDATE SET hub_seq=max(hub_seq,excluded.hub_seq),catch_up=1",
        )?;
        for (room, hub_seq) in &told.through {
            insert.execute(params![agent, room, crate::sql_int::bind(*hub_seq)?])?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO room_hub_takeover(agent_id,left_generation) VALUES(?1,?2)",
            params![agent, header.entorhinal_epoch],
        )?;
    }
    Ok(found)
}

/// A meeting notice restored from another computer's archive speaks of a meeting
/// that is long over.
pub(super) fn retire_meeting_notices(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE inbox_item SET state='retired', retired_reason='obsolete', terminal_at_ms=?2
         WHERE target_kind='head' AND target_id=?1 AND state='pending' AND family='room_lifecycle'",
        params![agent, now],
    )?;
    Ok(())
}

/// Mark the released origin in the caller's release transaction. Activation
/// of a return cut deletes this marker in the same transaction as adoption.
pub fn record_move_tombstone(
    tx: &Transaction<'_>,
    agent: &str,
    cut: &str,
    destination_machine: &str,
) -> rusqlite::Result<()> {
    record_tombstone(tx, agent, cut, destination_machine, None)
}

pub(super) fn record_tombstone(
    tx: &Transaction<'_>,
    agent: &str,
    cut: &str,
    destination_machine: &str,
    archive_id: Option<&str>,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO agent_move_tombstone(agent_id,cut_id,destination_machine_id,archive_id) VALUES(?1,?2,?3,?4)
        ON CONFLICT(agent_id) DO UPDATE SET cut_id=excluded.cut_id,destination_machine_id=excluded.destination_machine_id,archive_id=excluded.archive_id",
        params![agent, cut, destination_machine, archive_id],
    )?;
    tx.execute(
        "DELETE FROM agent_move_incoming_fence WHERE agent_id=?1",
        [agent],
    )?;
    Ok(())
}

pub(super) fn retire_pending(
    tx: &Transaction<'_>,
    agent: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let room = predicate("inbox_item");
    tx.execute(
        &format!(
            "UPDATE inbox_item SET state='retired', retired_reason='obsolete', terminal_at_ms=?2
        WHERE target_kind='head' AND target_id=?1 AND state='pending' AND {room}"
        ),
        params![agent, now],
    )
}
