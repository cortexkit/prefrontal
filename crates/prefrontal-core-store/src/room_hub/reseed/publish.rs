use std::sync::LazyLock;

use rusqlite::{params, Connection, OptionalExtension};

use super::super::{
    hub_room_event_id, hub_room_message_id, inbox, outbox, HubRoomCommand, HubRoomPayload,
    HubRoomRecord, HubRoomReseed,
};
use crate::{
    rooms::{self, hub_apply},
    AlfonsoCoreStore, CoreStoreError,
};

#[cfg(test)]
mod tests;

const HISTORY_BATCH: i64 = 32;
pub(in crate::room_hub) const OUTBOX_KIND: &str = "room_hub_switch";

const RESEED_READY: &str = "NOT m.claim_refused AND m.winner_box IS NULL";
const PROGRESS_READY: &str = "(s.room_id IS NULL OR s.staged_n=s.published_n)";
const PROJECTION: &str = "SELECT m.room_id,s.published_n,coalesce(s.published_hub_seq,0),
    h.reseeding_hub_id,m.previous_hub_id,m.previous_through,coalesce(m.carrying,0)";
const PROGRESS_JOINS: &str = "FROM room_hub_reseed m
    CROSS JOIN rooms r ON r.room_id=m.room_id
    LEFT JOIN room_hub_switch s USING(room_id) CROSS JOIN room_hub_store h";

static NEXT_RESEED_SQL: LazyLock<String> =
    LazyLock::new(|| format!("{} ORDER BY s.room_id IS NULL,m.room_id LIMIT 1", select()));

#[derive(Clone, PartialEq, Eq)]
struct Reseed {
    hub_id: String,
    previous_hub_id: String,
    previous_through: u64,
}

/// Acknowledged history event count and hub sequence on the replacement hub.
#[derive(PartialEq, Eq)]
pub struct HubReseedProgress {
    pub room_id: String,
    published_n: Option<i64>,
    published_hub_seq: u64,
    reseed: Reseed,
    rebuild: bool,
}

impl HubReseedProgress {
    pub fn is_new_reseed_claim(&self) -> bool {
        self.published_n.is_none()
    }

    pub fn rebuilds_copy(&self) -> bool {
        self.rebuild
    }
}

fn select() -> String {
    format!(
        "{PROJECTION} {PROGRESS_JOINS}
         WHERE r.hub_mode<>'local' AND (({RESEED_READY}) OR ({carry_ready})) AND {PROGRESS_READY}",
        carry_ready = super::CARRY_READY,
    )
}

impl AlfonsoCoreStore {
    /// Select a room whose next batch or final snapshot can be staged. A staged
    /// batch must finish publishing before another is staged for that room.
    pub fn hub_room_next_reseed(&self) -> Result<Option<HubReseedProgress>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(&NEXT_RESEED_SQL)?
                .query_row([], progress)
                .optional()
        })
    }

    /// The caller reads the room subject's last hub sequence and message ID outside the writer. Recheck the room's
    /// local progress and eligibility in the transaction that stages the batch.
    pub fn hub_room_stage_reseed(
        &self,
        candidate: &HubReseedProgress,
        last: Option<(u64, Option<&str>)>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let Some(origin) = outbox::box_id(&tx, self.local_machine_id_source(), now)? else {
                tx.commit()?;
                return Ok(false);
            };
            let current = tx
                .query_row(
                    &format!("{} AND m.room_id=?1", select()),
                    [&candidate.room_id],
                    progress,
                )
                .optional()?;
            if current.as_ref() != Some(candidate) {
                return Ok(false);
            }
            let room = candidate.room_id.as_str();
            let expected_event = candidate.published_n.map(|n| {
                if n == 0 {
                    reseed_event_id(room, &origin, "s", "seed", &candidate.reseed)
                } else {
                    reseed_event_id(room, &origin, "h", &n.to_string(), &candidate.reseed)
                }
            });
            let expected_id = expected_event.as_deref().map(hub_room_message_id);
            if last
                != expected_id
                    .as_deref()
                    .map(|id| (candidate.published_hub_seq, Some(id)))
            {
                inbox::mark_fault(
                    &tx,
                    room,
                    if last.is_some() { "collided" } else { "gapped" },
                    now,
                )?;
            } else if let Some(n) = candidate.published_n {
                stage_tail(&tx, candidate, &origin, n, now)?;
            } else {
                tx.execute("INSERT INTO room_hub_switch(room_id) VALUES (?1)", [room])?;
                stage_snapshot(&tx, candidate, &origin, now, false)?;
            }
            tx.commit()?;
            Ok(true)
        })
    }
}

fn progress(row: &rusqlite::Row<'_>) -> rusqlite::Result<HubReseedProgress> {
    Ok(HubReseedProgress {
        room_id: row.get(0)?,
        published_n: row.get(1)?,
        published_hub_seq: crate::sql_int::get(row, 2)?,
        reseed: Reseed {
            hub_id: row.get(3)?,
            previous_hub_id: row.get(4)?,
            previous_through: crate::sql_int::get(row, 5)?,
        },
        rebuild: row.get(6)?,
    })
}

fn stage_tail(
    tx: &Connection,
    candidate: &HubReseedProgress,
    origin: &str,
    published_n: i64,
    now: i64,
) -> rusqlite::Result<()> {
    let room = candidate.room_id.as_str();
    let reseed = &candidate.reseed;
    // Resume after the local seq of the acknowledged history event, not its ordinal.
    let through_seq = if published_n == 0 {
        0
    } else {
        tx.query_row(
            "SELECT staged_through_seq FROM room_hub_switch WHERE room_id=?1",
            [room],
            |r| r.get(0),
        )?
    };
    let events = {
        let mut stmt = tx.prepare_cached(
            "SELECT * FROM room_events WHERE room_id=+?1 AND seq>?2 ORDER BY seq LIMIT +?3",
        )?;
        let rows = stmt.query_map(
            params![room, through_seq, HISTORY_BATCH],
            rooms::row_to_event,
        )?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    if events.is_empty() {
        // Record the last historical event before staging the final snapshot.
        tx.execute(
            "UPDATE rooms SET hub_mode='seeding',hub_origin_box=?2,hub_history_through_seq=?3 WHERE room_id=?1",
            params![room, origin, through_seq],
        )?;
        return stage_snapshot(tx, candidate, origin, now, true);
    }
    let mut ordinal = published_n;
    let mut staged_through_seq = through_seq;
    for event in events {
        ordinal += 1;
        staged_through_seq = event.seq;
        let event_id = reseed_event_id(room, origin, "h", &ordinal.to_string(), reseed);
        let (id, agent, inert): (String, String, bool) = tx.query_row(
            "SELECT event_id,author_agent_id,coalesce(hub_state='inert',0) FROM room_events WHERE room_id=?1 AND seq=?2",
            params![room, event.seq], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        outbox::enqueue_kind(
            tx,
            &HubRoomRecord {
                event_id,
                room_id: room.to_owned(),
                origin_box: origin.to_owned(),
                created_at: event.created_at,
                payload: HubRoomPayload::History {
                    event,
                    author_agent_id: (!agent.is_empty()).then_some(agent),
                },
                reseed: Some(HubRoomReseed::History {
                    ordinal,
                    event_id: id,
                    inert,
                }),
            },
            OUTBOX_KIND,
        )?;
    }
    tx.execute(
        "UPDATE room_hub_switch SET staged_n=?2,staged_through_seq=?3 WHERE room_id=?1",
        params![room, ordinal, staged_through_seq],
    )?;
    Ok(())
}

fn stage_snapshot(
    tx: &Connection,
    candidate: &HubReseedProgress,
    origin: &str,
    now: i64,
    switched: bool,
) -> rusqlite::Result<()> {
    let room = candidate.room_id.as_str();
    let snapshot = Box::new(hub_apply::capture_snapshot(tx, room)?);
    let (name, command) = if switched {
        ("switched", HubRoomCommand::Switched { snapshot })
    } else {
        ("seed", HubRoomCommand::Seed { snapshot })
    };
    let event_id = reseed_event_id(room, origin, "s", name, &candidate.reseed);
    outbox::record_origin(tx, room, &event_id)?;
    outbox::enqueue_kind(
        tx,
        &HubRoomRecord {
            event_id,
            room_id: room.to_owned(),
            origin_box: origin.to_owned(),
            created_at: now,
            payload: HubRoomPayload::State {
                command: Box::new(command),
            },
            reseed: Some(HubRoomReseed::Snapshot {
                hub_id: candidate.reseed.hub_id.clone(),
                previous_hub_id: candidate.reseed.previous_hub_id.clone(),
                previous_through: candidate.reseed.previous_through,
            }),
        },
        OUTBOX_KIND,
    )?;
    Ok(())
}

fn reseed_event_id(
    room: &str,
    origin: &str,
    namespace: &str,
    counter: &str,
    reseed: &Reseed,
) -> String {
    hub_room_event_id(
        room,
        origin,
        &format!("{namespace}:{}", reseed.hub_id),
        counter,
    )
}

pub(in crate::room_hub) fn stamp(
    tx: &Connection,
    record: &HubRoomRecord,
    previous: u64,
    stream_seq: u64,
) -> rusqlite::Result<()> {
    let changed = match &record.payload {
        HubRoomPayload::History { .. } => {
            let ordinal = record.history_ordinal().ok_or(rusqlite::Error::InvalidQuery)?;
            tx.execute(
                "UPDATE room_hub_switch SET published_n=?2,published_hub_seq=?3
                 WHERE room_id=?1 AND published_n=?2-1 AND published_hub_seq=?4",
                params![record.room_id,ordinal,crate::sql_int::bind(stream_seq)?,crate::sql_int::bind(previous)?],
            )?
        }
        HubRoomPayload::State { command } => match command.as_ref() {
            HubRoomCommand::Seed { .. } => tx.execute(
                "UPDATE room_hub_switch SET published_n=0,published_hub_seq=?2 WHERE room_id=?1 AND published_n=-1",
                params![record.room_id,crate::sql_int::bind(stream_seq)?],
            )?,
            HubRoomCommand::Switched { snapshot } => tx.execute(
                "DELETE FROM room_hub_switch WHERE room_id=?1 AND published_n=staged_n AND published_hub_seq=?2
                   AND ?3=(SELECT hub_history_through_seq FROM rooms WHERE room_id=?1)",
                params![record.room_id,crate::sql_int::bind(previous)?,snapshot.head],
            )?,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    if changed != 1 || stream_seq <= previous {
        return Err(rusqlite::Error::InvalidQuery);
    }
    if matches!(&record.payload, HubRoomPayload::State { command } if matches!(command.as_ref(), HubRoomCommand::Switched { .. }))
        && record.reseed.is_some()
    {
        tx.execute(
            "UPDATE rooms SET hub_mode='hub' WHERE room_id=?1",
            [&record.room_id],
        )?;
        super::super::pending::release(tx, &record.room_id)?;
        super::finish(tx, &record.room_id)?;
    }
    Ok(())
}
