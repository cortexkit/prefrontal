use rusqlite::{params, Connection, OptionalExtension};

use super::{inbox, HubRoomCommand, HubRoomPayload, HubRoomRecord, HubRoomReseed};
use crate::{AlfonsoCoreStore, CoreStoreError};

mod carry;
pub(super) mod publish;
mod verify;
pub(crate) use carry::apply_post;
pub(super) use carry::carried_id;
pub(crate) use verify::intake;

pub(super) const CARRY_READY: &str = "m.carrying
    AND NOT EXISTS (SELECT 1 FROM bus_outbox b WHERE b.family='hub_room'
        AND b.object_key=m.room_id AND b.object_kind='room_hub_carry'
        AND b.published_at IS NULL AND b.quarantined_at IS NULL)
    AND NOT EXISTS (SELECT 1 FROM room_hub_repair WHERE room_id=m.room_id AND active)";

impl AlfonsoCoreStore {
    /// Call before starting either the publisher or the consumer for this connection.
    /// An older daemon that does not name its hub cannot signal a change.
    pub fn hub_room_observe_hub(
        &self,
        current: Option<(&str, u64)>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let Some((hub_id, _generation)) = current else {
            return Ok(());
        };
        if !valid_hub_id(hub_id) {
            return Err(CoreStoreError::new(
                "invalid room hub certificate pin".into(),
            ));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            match current_hub_id(&tx)? {
                None => {
                    tx.execute("UPDATE room_hub_store SET seeded_hub_id=?1", [hub_id])?;
                }
                Some(prior) if prior != hub_id => begin(&tx, &prior, hub_id, now)?,
                Some(_) => (),
            }
            tx.commit()
        })
    }

    pub fn hub_room_reseed_remaining(&self) -> Result<i64, CoreStoreError> {
        self.with_read(remaining)
    }

    pub fn hub_room_finish_carried_posts(&self, now: i64) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let room: Option<String> = tx
                .query_row(
                &format!("SELECT room_id FROM room_hub_reseed m WHERE {CARRY_READY} ORDER BY room_id LIMIT 1"),
                    [],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(room) = &room {
                super::repair::rebuild_reseed(&tx, room, now)?;
            }
            tx.commit()?;
            if let Some(room) = &room {
                self.evict_cached_room_snapshot(room);
            }
            Ok(room.is_some())
        })
    }
}

fn remaining(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row("SELECT count(*) FROM room_hub_reseed", [], |r| r.get(0))
}

pub(crate) fn health(conn: &Connection) -> rusqlite::Result<Option<String>> {
    let count = remaining(conn)?;
    Ok((count > 0).then(|| format!("seeding the new hub: {count} rooms left")))
}

pub(super) fn valid_hub_id(id: &str) -> bool {
    id.len() == 64
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) fn valid_metadata(record: &HubRoomRecord) -> bool {
    match (&record.reseed, &record.payload) {
        (None, _) => true,
        (
            Some(HubRoomReseed::Snapshot {
                hub_id,
                previous_hub_id,
                ..
            }),
            HubRoomPayload::State { command },
        ) => {
            valid_hub_id(hub_id)
                && valid_hub_id(previous_hub_id)
                && matches!(
                    command.as_ref(),
                    HubRoomCommand::Seed { .. } | HubRoomCommand::Switched { .. }
                )
        }
        (
            Some(HubRoomReseed::History {
                ordinal, event_id, ..
            }),
            HubRoomPayload::History { .. },
        ) => *ordinal > 0 && !event_id.is_empty(),
        (
            Some(HubRoomReseed::CarriedPost {
                previous_hub_id,
                event_id,
                ..
            }),
            HubRoomPayload::Post { operator: None, .. },
        ) => valid_hub_id(previous_hub_id) && !event_id.is_empty(),
        (
            Some(HubRoomReseed::OmittedState { count, differences }),
            HubRoomPayload::Post { operator: None, .. },
        ) => !differences.is_empty() && differences.len() <= *count,
        _ => false,
    }
}

/// The hub whose sequence numbers this store holds.
pub(crate) fn current_hub_id(c: &Connection) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT coalesce(reseeding_hub_id,seeded_hub_id) FROM room_hub_store",
        [],
        |r| r.get(0),
    )
}

fn begin(tx: &Connection, previous_hub_id: &str, hub_id: &str, now: i64) -> rusqlite::Result<()> {
    // A partly replayed copy is not a source for a fresh seed. An interrupted
    // local re-seed still has its source copy unless repair already discarded it.
    let incomplete = {
        let mut stmt = tx.prepare(
            "SELECT room_id FROM room_hub_repair WHERE active
             UNION SELECT room_id FROM rooms WHERE hub_mode='seeding'
             AND room_id NOT IN (SELECT room_id FROM room_hub_reseed)",
        )?;
        let rooms = stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rooms
    };
    for room in incomplete {
        tx.execute(
            "UPDATE room_hub_repair SET active=0 WHERE room_id=?1",
            [&room],
        )?;
        inbox::mark_fault(tx, &room, "gapped", now)?;
    }
    tx.execute(
        "INSERT INTO room_hub_reseed(room_id,previous_hub_id,previous_through)
         SELECT r.room_id,?1,coalesce(s.received_through,0) FROM rooms r
         LEFT JOIN room_hub_subject s USING(room_id) WHERE r.hub_mode='hub'
         ON CONFLICT(room_id) DO NOTHING",
        [previous_hub_id],
    )?;
    tx.execute("UPDATE rooms SET hub_mode='seeding' WHERE room_id IN (SELECT room_id FROM room_hub_reseed)", [])?;
    tx.execute("UPDATE room_hub_reseed SET winner_box=NULL,claim_refused=0,seen=0,compared_through=0,carrying=0,read_event_id=NULL", [])?;
    // Uncommitted live writes keep their IDs and outbox rows. A publish receipt
    // alone isn't proof the local copy contains the write that was sent.
    tx.execute(
        "UPDATE bus_outbox SET published_at=NULL,stream_seq=NULL WHERE outbox_seq IN
         (SELECT outbox_seq FROM room_hub_pending WHERE rejected=0)
         AND quarantined_at IS NULL AND published_at IS NOT NULL",
        [],
    )?;
    tx.execute("DELETE FROM bus_outbox WHERE family='hub_room' AND object_kind IN ('room_hub_switch','room_hub_carry')", [])?;
    tx.execute_batch(
        "DELETE FROM room_hub_switch;
         DELETE FROM room_hub_receipt;
         DELETE FROM room_hub_queue;
         -- A local room's mention pushes are not hub state, so they survive.
         DELETE FROM room_hub_push_intent
            WHERE room_id NOT IN (SELECT room_id FROM rooms WHERE hub_mode='local');
         DELETE FROM room_hub_recipient;
         DELETE FROM room_hub_residence;
         DELETE FROM room_hub_told;
         DELETE FROM room_hub_takeover;
         UPDATE room_hub_subject SET received_through=0,history_seen=0,numbering_json=NULL,
            repair_from_current_hub=(fault IS NOT NULL);
         UPDATE room_events SET hub_seq=NULL WHERE hub_seq IS NOT NULL;
         UPDATE room_hub_repair SET live_through=0,replay_through=0;",
    )?;
    tx.execute(
        "UPDATE room_hub_store SET received_through=0,wake_start_seq=NULL,reseeding_hub_id=?1",
        [hub_id],
    )?;
    finish_if_empty(tx)
}

pub(super) fn finish_if_empty(tx: &Connection) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE room_hub_store SET seeded_hub_id=reseeding_hub_id,reseeding_hub_id=NULL
         WHERE reseeding_hub_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM room_hub_reseed)",
        [],
    )?;
    Ok(())
}

pub(super) fn finish(tx: &Connection, room: &str) -> rusqlite::Result<()> {
    if tx.execute("DELETE FROM room_hub_reseed WHERE room_id=?1", [room])? != 0 {
        finish_if_empty(tx)?;
    }
    Ok(())
}

pub(super) fn refuse_claim(tx: &Connection, room_id: &str, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE room_hub_reseed SET claim_refused=1 WHERE room_id=?1",
        [room_id],
    )?;
    tx.execute("DELETE FROM room_hub_switch WHERE room_id=?1", [room_id])?;
    tx.execute(
        "UPDATE bus_outbox SET quarantined_at=?2,last_error='reseed_claim_refused'
         WHERE family='hub_room' AND object_kind='room_hub_switch' AND object_key=?1
         AND published_at IS NULL AND quarantined_at IS NULL",
        params![room_id, now],
    )?;
    Ok(())
}
