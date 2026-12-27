use prefrontal_core::rooms::types::RoomIdentity;
use rusqlite::Transaction;

use super::{PutToRest, Restored};
use crate::room_hub::{HubRoomPayload, HubRoomRecord};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DroppedRoomPost {
    pub room_id: String,
    pub room_title: String,
    pub author: RoomIdentity,
    pub author_agent_id: Option<String>,
    pub text: String,
    pub at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DroppedRoomWrite {
    pub room_id: String,
    pub room_title: String,
    pub kind: String,
    pub agent_id: Option<String>,
    pub invitee_name: Option<String>,
    pub at_ms: i64,
}

// Rejected writes are finished; numbered writes are already in the hub's history.
const UNNUMBERED: &str = "SELECT p.room_id,p.event_id FROM room_hub_pending p
    WHERE p.rejected=0
      AND NOT EXISTS (SELECT 1 FROM room_hub_receipt h
          WHERE h.room_id=p.room_id AND h.event_id=p.event_id AND h.hub_seq IS NOT NULL)
      AND NOT EXISTS (SELECT 1 FROM room_events e
          WHERE e.room_id=p.room_id AND e.event_id=p.event_id AND e.hub_seq IS NOT NULL)";

// A shared create usually exists only in pending. If a local copy was materialized,
// do not remove a pre-existing local room or a room with a numbered history.
const UNCREATED: &str = "SELECT d.room_id FROM dropped d JOIN room_hub_pending p USING(room_id,event_id)
    WHERE json_extract(p.payload_json,'$.payload.command.command')='create'
      AND NOT EXISTS (SELECT 1 FROM rooms r WHERE r.room_id=d.room_id AND r.hub_mode='local')
      AND NOT EXISTS (SELECT 1 FROM room_hub_subject s WHERE s.room_id=d.room_id AND s.received_through>0)
      AND NOT EXISTS (SELECT 1 FROM room_events e WHERE e.room_id=d.room_id AND e.hub_seq IS NOT NULL)
      AND NOT EXISTS (SELECT 1 FROM room_hub_receipt h WHERE h.room_id=d.room_id AND h.hub_seq IS NOT NULL)";

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    let discarded = discard_unnumbered(tx, report)?;
    let cancelled = tx.execute(
        "UPDATE rooms SET state='cancelled',state_changed_at=?1,updated_at=?1,next_driver_at=NULL
         WHERE hub_mode='local' AND state IN ('convened','starting')",
        [restored.now],
    )? as u64;
    restart_publication(tx, restored.this_computer)?;
    if restored.this_computer {
        return Ok(discarded + cancelled);
    }
    let seats = prepare_takeover(tx)?;
    tx.execute(
        "UPDATE room_hub_store SET box_id=NULL WHERE box_id IS NOT NULL",
        [],
    )?;
    Ok(discarded + seats + cancelled)
}

fn restart_publication(tx: &Transaction<'_>, this_computer: bool) -> rusqlite::Result<()> {
    if this_computer {
        // The outbox will be empty. Resume at the last acknowledged history
        // event, or start with a new seed claim if none was acknowledged.
        tx.execute("DELETE FROM room_hub_switch WHERE published_n=-1", [])?;
        tx.execute(
            "WITH history AS (
                SELECT s.room_id,s.published_n,e.seq,row_number() OVER (PARTITION BY s.room_id ORDER BY e.seq) AS n
                FROM room_hub_switch s CROSS JOIN room_events e ON e.room_id=s.room_id AND e.seq<=s.staged_through_seq
                WHERE s.published_n>0 AND s.staged_n>s.published_n
             )
             UPDATE room_hub_switch AS s SET staged_n=s.published_n,
                staged_through_seq=CASE WHEN s.published_n=0 THEN 0 ELSE (
                    SELECT seq FROM history h WHERE h.room_id=s.room_id AND h.n=h.published_n
                ) END
             WHERE staged_n>published_n",
            [],
        )?;
    } else {
        // Seed publication IDs contain the old box ID. The next publication
        // must check the actual hub head using a fresh claim, not those IDs.
        tx.execute("DELETE FROM room_hub_switch", [])?;
    }
    Ok(())
}

fn discard_unnumbered(tx: &Transaction<'_>, report: &mut PutToRest) -> rusqlite::Result<u64> {
    let dropped = format!("WITH dropped AS MATERIALIZED ({UNNUMBERED})");
    let mut stmt = tx.prepare(&format!(
        "{dropped}, described AS (
            SELECT p.*,json_extract(payload_json,'$.payload.command') AS command,
                   coalesce(json_extract(payload_json,'$.payload.author'),
                            json_extract(payload_json,'$.payload.command.caller'),
                            json_extract(payload_json,'$.payload.command.chair')) AS author
            FROM dropped JOIN room_hub_pending p USING(room_id,event_id)
         )
         SELECT p.payload_json,p.delayed_post_sender,
                coalesce(json_extract(p.command,'$.command'),json_extract(p.payload_json,'$.payload.kind')),
                p.room_id,coalesce(r.title,json_extract(p.command,'$.input.title'),p.room_id),
                coalesce(CASE WHEN p.caller_key GLOB 'agent:[0-9]*:*'
                              THEN substr(p.caller_key,7+instr(substr(p.caller_key,7),':')) END,
                         json_extract(p.command,'$.agent_id'),json_extract(p.command,'$.input.chairAgentId'),
                         CASE WHEN json_extract(p.author,'$.harness')='ck-room-seat'
                              THEN json_extract(p.author,'$.sessionId') END,
                         (SELECT m.agent_id FROM room_members m WHERE m.room_id=p.room_id
                            AND m.harness=json_extract(p.author,'$.harness')
                            AND m.session_id=json_extract(p.author,'$.sessionId') LIMIT 1),
                         (SELECT a.agent_id FROM room_residence_alias a
                            WHERE a.harness=json_extract(p.author,'$.harness')
                              AND a.session_id=json_extract(p.author,'$.sessionId'))),
                coalesce(json_extract(p.command,'$.input.invitee.displayName'),
                         (SELECT a.name FROM agent a WHERE a.agent_id=json_extract(p.command,'$.input.invitee.agentId')),
                         json_extract(p.command,'$.input.invitee.identity.sessionId')),
                json_extract(p.payload_json,'$.created_at')
         FROM described p LEFT JOIN rooms r USING(room_id) ORDER BY p.local_seq"
    ))?;
    let mut rows = stmt.query([])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let payload: String = row.get(0)?;
        let kind: String = row.get(2)?;
        if kind == "post" {
            let record: HubRoomRecord = serde_json::from_str(&payload)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let HubRoomPayload::Post {
                author,
                author_agent_id,
                input,
                ..
            } = record.payload
            else {
                return Err(rusqlite::Error::InvalidQuery);
            };
            report.dropped_room_posts.push(DroppedRoomPost {
                room_id: record.room_id,
                room_title: row.get(4)?,
                author,
                author_agent_id: author_agent_id.or(row.get(1)?).or(row.get(5)?),
                text: input.text.chars().take(200).collect(),
                at_ms: record.created_at,
            });
        } else {
            report.dropped_room_writes.push(DroppedRoomWrite {
                room_id: row.get(3)?,
                room_title: row.get(4)?,
                kind,
                agent_id: row.get(5)?,
                invitee_name: row.get(6)?,
                at_ms: row.get(7)?,
            });
        }
        count += 1;
    }
    if count == 0 {
        return Ok(0);
    }

    // Current posts are only pending until the hub numbers them. Remove any
    // corresponding events already materialized in older stores before the
    // pending rows that identify them disappear.
    let uncreated = format!("{dropped}, uncreated AS MATERIALIZED ({UNCREATED})");
    let events = "SELECT e.room_id,e.seq FROM dropped d
        JOIN room_events e ON e.room_id=d.room_id AND e.event_id=d.event_id
        JOIN rooms r ON r.room_id=e.room_id AND r.hub_mode<>'local' WHERE e.hub_seq IS NULL
        UNION ALL SELECT e.room_id,e.seq FROM uncreated u JOIN room_events e USING(room_id)";
    // Both projections can include a removed event even if their high-water
    // mark names a later event in this room.
    for table in ["room_snapshot_checkpoints", "room_person_mention_state"] {
        tx.execute(
            &format!(
                "{uncreated} DELETE FROM {table} WHERE room_id IN (SELECT room_id FROM ({events}))"
            ),
            [],
        )?;
    }
    for (table, seq) in [
        ("room_person_mention", "seq"),
        ("room_hand_obligation", "seq"),
        ("inbox_room_mandatory_post", "post_seq"),
        ("room_events", "seq"),
    ] {
        tx.execute(
            &format!("{uncreated} DELETE FROM {table} WHERE (room_id,{seq}) IN ({events})"),
            [],
        )?;
    }
    // The other local rows of a room that never existed on the hub have no
    // history to keep. Delete the repair before the subject it refers to.
    for table in [
        "room_members",
        "room_operator_read_position",
        "room_hub_repair",
        "room_hub_subject",
        "room_hub_incident",
        "room_hub_told",
        "room_hub_reseed",
        "room_quarantine_strikes",
        "rooms",
    ] {
        tx.execute(
            &format!("{uncreated} DELETE FROM {table} WHERE room_id IN uncreated"),
            [],
        )?;
    }
    tx.execute(
        &format!(
            "{dropped} DELETE FROM room_hub_request
                  WHERE outcome='sending' AND (room_id,event_id) IN dropped"
        ),
        [],
    )?;
    tx.execute(
        &format!("{dropped} DELETE FROM room_hub_pending WHERE (room_id,event_id) IN dropped"),
        [],
    )?;
    Ok(count)
}

fn prepare_takeover(tx: &Transaction<'_>) -> rusqlite::Result<u64> {
    // Preserve which posts each head was already told about, and wait for a
    // fresh local claim above the old computer's generation.
    const LOCAL_SEATS: &str = "WITH seats AS (
        SELECT m.room_id,m.agent_id,m.ack_cursor,m.served_seq,m.inbox_delivered_seq,
               max(coalesce(e.epoch,0),coalesce(h.generation,0)) AS generation
        FROM rooms r JOIN room_members m USING(room_id) JOIN agent a USING(agent_id)
        LEFT JOIN entorhinal_residence e USING(agent_id)
        LEFT JOIN room_hub_residence h USING(agent_id)
        WHERE r.hub_mode<>'local' AND a.terminal_reason IS NULL
          AND a.role IN ('assistant','head','hiree','workspace_head')
          AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=m.agent_id)
          AND coalesce(e.status,'') NOT IN ('held_elsewhere','archived')
          AND (e.status='held_here' OR a.residence_machine_id=(
               SELECT machine_id FROM machine_binding WHERE binding_kind='local')
               OR h.holder_box=(SELECT box_id FROM room_hub_store) COLLATE NOCASE)
    )";
    tx.execute(
        &format!("{LOCAL_SEATS}
         INSERT INTO room_hub_told(agent_id,room_id,hub_seq,catch_up)
         SELECT seat.agent_id,seat.room_id,coalesce((SELECT e.hub_seq FROM room_events e
                 WHERE e.room_id=seat.room_id AND e.seq<=seat.through AND e.hub_seq IS NOT NULL
                 ORDER BY e.seq DESC LIMIT 1),0),1
         FROM (SELECT agent_id,room_id,min(max(ack_cursor,served_seq,inbox_delivered_seq)) AS through
               FROM seats GROUP BY agent_id,room_id) seat WHERE true
         ON CONFLICT(agent_id,room_id) DO UPDATE SET hub_seq=max(hub_seq,excluded.hub_seq),catch_up=1"),
        [],
    )?;
    let agents = tx.execute(
        &format!("{LOCAL_SEATS}
         INSERT INTO room_hub_takeover(agent_id,left_generation)
         SELECT agent_id,max(generation) FROM seats WHERE true GROUP BY agent_id
         ON CONFLICT(agent_id) DO UPDATE SET left_generation=max(left_generation,excluded.left_generation)"),
        [],
    )?;
    Ok(agents as u64)
}
