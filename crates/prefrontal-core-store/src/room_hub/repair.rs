use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

use super::{inbox, incidents::clear_incident};
use crate::agent_registry::LocalMachineIdSource;
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod old_notice_tests;
#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HubRepairDisposition {
    KeptLocal,
    RebuildingCopy,
}

#[derive(Debug)]
pub struct HubRepairError {
    pub code: &'static str,
    pub message: &'static str,
    pub storage_cause: Option<CoreStoreError>,
}

impl HubRepairError {
    const NOT_DAMAGED: Self = Self {
        code: "room_not_damaged",
        message: "This room isn't damaged, so there is nothing to repair.",
        storage_cause: None,
    };
    const UNKNOWN_ORIGIN: Self = Self {
        code: "room_origin_unknown",
        message: "Prefrontal can't prove which computer holds this room's original history, so it can't repair it safely.",
        storage_cause: None,
    };
    const IN_PROGRESS: Self = Self {
        code: "room_repair_in_progress",
        message: "This room's copy is already being rebuilt; wait for its notice.",
        storage_cause: None,
    };
    const STORAGE: Self = Self {
        code: "storage_error",
        message: "Prefrontal couldn't save this room's repair; nothing changed. Try again.",
        storage_cause: None,
    };
}

pub struct HubRoomRepairJob {
    pub room_id: String,
    pub subject: String,
    pub generation: i64,
    pub received_through: u64,
    live_through: u64,
}

/// A write of a room whose repair kept this computer's copy, with an unknown
/// outcome: its publish was attempted, but no acknowledgement arrived before
/// the room's fault. The room's hub subject must be read to settle it.
pub struct HubUnknownWrite {
    pub room_id: String,
    pub subject: String,
    pub event_id: String,
    /// The last hub sequence this computer applied for the room. The write's
    /// own echo, if the hub stored it, comes after it: an echo applied here
    /// would have settled the write.
    pub after: u64,
}

impl AlfonsoCoreStore {
    pub fn hub_room_repair(
        &self,
        room: &str,
        now: i64,
    ) -> Result<HubRepairDisposition, HubRepairError> {
        let result = self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let saved = tx.query_row(
                "SELECT title,origin_box,active FROM room_hub_repair WHERE room_id=?1",
                [room], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, bool>(2)?)),
            ).optional()?;
            if saved.as_ref().is_some_and(|(_, _, active)| *active) {
                return Ok(Err(HubRepairError::IN_PROGRESS));
            }
            let subject = tx.query_row(
                "SELECT fault,received_through,repair_from_current_hub FROM room_hub_subject WHERE room_id=?1",
                [room], |row| Ok((row.get::<_, Option<String>>(0)?, crate::sql_int::get::<u64>(row, 1)?, row.get::<_, bool>(2)?)),
            ).optional()?;
            let Some((Some(fault), previously_received, repair_from_current_hub)) = subject else {
                return Ok(Err(HubRepairError::NOT_DAMAGED));
            };
            if !matches!(fault.as_str(), "collided" | "gapped") {
                return Ok(Err(HubRepairError::NOT_DAMAGED));
            }
            let stored = tx.query_row(
                "SELECT title,hub_origin_box,mode IN ('channel','meeting') AND NOT is_primary
                 AND substr(room_id,1,9)<>'rm_board_' FROM rooms WHERE room_id=?1",
                [room], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, bool>(2)?)),
            ).optional()?;
            let room_present = stored.is_some();
            let (title, origin) = match (stored, saved) {
                // Every hub-created room and every incoming seed has an explicit
                // origin. A present eligible room with no origin was local here.
                (Some((title, origin, true)), _) => (title, origin),
                (None, Some((title, origin, false))) => (title, Some(origin)),
                _ => return Ok(Err(HubRepairError::UNKNOWN_ORIGIN)),
            };
            let foreign_origin = if let Some(origin) = origin {
                if origin.len() != 32 || !origin.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)) {
                    return Ok(Err(HubRepairError::UNKNOWN_ORIGIN));
                }
                let box_id: Option<String> = tx.query_row("SELECT box_id FROM room_hub_store", [], |row| row.get(0))?;
                match self.local_machine_id_source() {
                    LocalMachineIdSource::Daemon(local) if box_id.is_none_or(|id| id == local) =>
                        (repair_from_current_hub || origin != local).then_some(origin),
                    _ => return Ok(Err(HubRepairError::UNKNOWN_ORIGIN)),
                }
            } else {
                None
            };

            if !room_present && foreign_origin.is_none() {
                return Ok(Err(HubRepairError::UNKNOWN_ORIGIN));
            }
            abandon_hub_work(&tx, room, foreign_origin.is_some(), now)?;
            clear_incident(&tx, room, &fault, now)?;
            tx.execute("UPDATE room_hub_subject SET fault=NULL WHERE room_id=?1", [room])?;
            let result = if let Some(origin) = foreign_origin {
                let posts = copy_posts(&tx, room)?;
                discard_copy(&tx, room)?;
                tx.execute("UPDATE room_hub_subject SET received_through=0,history_seen=0,numbering_json=NULL WHERE room_id=?1", [room])?;
                tx.execute(
                    "INSERT INTO room_hub_repair(room_id,title,origin_box,generation,active,live_through,original_fault,copy_posts) VALUES (?1,?2,?3,1,1,?4,?5,?6)
                     ON CONFLICT(room_id) DO UPDATE SET title=excluded.title,origin_box=excluded.origin_box,
                     generation=generation+1,active=1,live_through=max(live_through,excluded.live_through),replay_through=0,
                     original_fault=excluded.original_fault,copy_posts=excluded.copy_posts",
                    params![room, title, origin, crate::sql_int::bind(previously_received)?, fault, posts],
                )?;
                HubRepairDisposition::RebuildingCopy
            } else {
                tx.execute(
                    "UPDATE rooms SET hub_mode='local',hub_kept_local=1 WHERE room_id=?1",
                    [room],
                )?;
                super::reseed::finish(&tx, room)?;
                notice(&tx, now, &format!("Room \"{title}\" was repaired: it now lives only on this computer, with all its history. Your other computers stop receiving its new posts."))?;
                HubRepairDisposition::KeptLocal
            };
            tx.commit()?;
            self.evict_cached_room_snapshot(room);
            Ok(Ok(result))
        });
        let result = result.map_err(|error| {
            tracing::warn!(room_id = room, %error, "room repair could not be saved; the room is unchanged");
            HubRepairError {
                storage_cause: Some(error),
                ..HubRepairError::STORAGE
            }
        })??;
        if result == HubRepairDisposition::KeptLocal {
            tracing::info!(
                room_id = room,
                "room repair kept the history on this computer only; other computers stop receiving the room"
            );
        }
        Ok(result)
    }

    /// The writes with an unknown outcome in rooms whose repair kept this
    /// computer's copy. That repair reads nothing from the hub, so these wait
    /// for [`Self::hub_room_settle_unknown_write`] after a read of the
    /// room's subject. A room whose copy is rebuilt settles them in its replay.
    pub fn hub_room_unknown_writes(&self) -> Result<Vec<HubUnknownWrite>, CoreStoreError> {
        self.with_read(|conn| {
            // Receipts count only deliveries applied (or refused) here; a
            // fault ignores the subject's later deliveries without one.
            let mut stmt = conn.prepare_cached(
                "SELECT p.room_id,s.subject,p.event_id,
                   coalesce((SELECT max(r.hub_seq) FROM room_hub_receipt r WHERE r.room_id=p.room_id),0)
                 FROM room_hub_pending p JOIN bus_outbox o ON o.outbox_seq=p.outbox_seq
                 JOIN rooms m ON m.room_id=p.room_id AND m.hub_kept_local AND m.hub_mode='local'
                 JOIN room_hub_subject s ON s.room_id=p.room_id AND s.fault IS NULL
                 WHERE p.rejected=0 AND o.stream_seq IS NULL AND o.attempts>0
                   AND o.quarantined_at IS NOT NULL
                 ORDER BY p.local_seq",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(HubUnknownWrite {
                    room_id: row.get(0)?,
                    subject: row.get(1)?,
                    event_id: row.get(2)?,
                    after: crate::sql_int::get(row, 3)?,
                })
            })?;
            rows.collect()
        })
    }

    /// Settle a write from [`Self::hub_room_unknown_writes`] after a complete
    /// read of its room's subject: `stored` says whether the read found the
    /// write's message. Returns false when the write was no longer waiting.
    pub fn hub_room_settle_unknown_write(
        &self,
        write: &HubUnknownWrite,
        stored: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let settled =
                inbox::settle_unknown_write(&tx, &write.room_id, &write.event_id, stored, now)?;
            tx.commit()?;
            Ok(settled)
        })
    }

    pub fn hub_room_next_repair(&self) -> Result<Option<HubRoomRepairJob>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT room_id,subject,generation,replay_through,live_through FROM room_hub_repair
             JOIN room_hub_subject USING(room_id) WHERE active=1 ORDER BY room_id LIMIT 1",
                [],
                |row| {
                    Ok(HubRoomRepairJob {
                        room_id: row.get(0)?,
                        subject: row.get(1)?,
                        generation: row.get(2)?,
                        received_through: crate::sql_int::get(row, 3)?,
                        live_through: crate::sql_int::get(row, 4)?,
                    })
                },
            )
            .optional()
        })
    }

    /// Sample the local live frontier before fetching the broker's subject head.
    pub fn hub_room_refresh_repair_frontier(
        &self,
        job: &mut HubRoomRepairJob,
    ) -> Result<bool, CoreStoreError> {
        let live_through = self.with_read(|conn| {
            conn.query_row(
                "SELECT live_through FROM room_hub_repair WHERE room_id=?1 AND generation=?2 AND active",
                params![job.room_id, job.generation],
                |row| crate::sql_int::get(row, 0),
            )
            .optional()
        })?;
        let Some(live_through) = live_through else {
            return Ok(false);
        };
        job.live_through = live_through;
        Ok(true)
    }

    /// The live consumer records every delivery skipped for this subject in the
    /// same writer as handoff. A live delivery racing this commit either is recorded
    /// as skipped (so the repair replays it) or finds the repair finished and goes
    /// through normal intake.
    pub fn hub_room_finish_repair(
        &self,
        job: &HubRoomRepairJob,
        head: u64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let room = &job.room_id;
        let result = self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let state = tx.query_row(
                "SELECT title,fault,replay_through,live_through,received_through,
                   EXISTS(SELECT 1 FROM rooms WHERE rooms.room_id=r.room_id),
                   EXISTS(SELECT 1 FROM room_hub_queue q WHERE q.room_id=r.room_id AND q.hold IN ('stuck','damaged')),
                   EXISTS(SELECT 1 FROM room_hub_queue q WHERE q.room_id=r.room_id),
                   r.copy_posts
                 FROM room_hub_repair r JOIN room_hub_subject USING (room_id)
                 WHERE r.room_id=?1 AND generation=?2 AND active=1",
                params![room, job.generation], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?,
                    crate::sql_int::get::<u64>(row, 2)?, crate::sql_int::get::<u64>(row, 3)?, crate::sql_int::get::<u64>(row, 4)?, row.get::<_, bool>(5)?,
                    row.get::<_, bool>(6)?, row.get::<_, bool>(7)?, row.get::<_, Option<i64>>(8)?)),
            ).optional()?;
            let Some((title, fault, replay_through, live_through, received, room_exists, blocked, queued, posts_before)) = state else {
                return Ok(Some((None, false)));
            };
            let carried_read: Option<Option<String>> = tx.query_row(
                "SELECT read_event_id FROM room_hub_reseed WHERE room_id=?1 AND carrying",
                [room], |r| r.get(0),
            ).optional()?;
            // A live delivery after the broker sample can raise live_through
            // above head without any loss. Only compare with the frontier
            // captured before the broker read and still current in this writer.
            let lost = live_through == job.live_through
                && (head == 0 || (head <= replay_through && replay_through < live_through));
            let why = if lost {
                discard_copy(&tx, room)?;
                Some("the hub no longer has all the messages needed to rebuild it")
            } else if fault.is_some() {
                Some("the shared history has a gap, or another computer claims the same room")
            } else if blocked {
                Some("a message in the shared history couldn't be opened or saved")
            } else if replay_through < head.max(live_through) || queued {
                return Ok(None);
            } else if !room_exists || received != replay_through {
                Some("the shared history it received was incomplete or unreadable")
            } else {
                None
            };
            if why.is_some() {
                inbox::mark_fault(&tx, room, "gapped", now)?;
                if lost {
                    super::pending::reject_unapplied_head_joins(&tx, room, false, now)?;
                }
            } else {
                // The replay read the room's whole hub subject, so a write
                // whose outcome was unknown and that it didn't settle is not
                // on the hub.
                inbox::withdraw_unknown_writes(&tx, room, now)?;
                // Replay has applied or refused every join it could find.
                super::pending::reject_unapplied_head_joins(&tx, room, false, now)?;
                if let Some(Some(event_id)) = &carried_read {
                    let read: Option<i64> = tx.query_row(
                        "SELECT e.seq FROM room_events e LEFT JOIN room_operator_read_position p USING(room_id)
                         WHERE e.room_id=?1 AND e.event_id=?2 AND e.seq>coalesce(p.read_seq,0)",
                        params![room, event_id], |r| r.get(0),
                    ).optional()?;
                    if let Some(read) = read {
                        crate::rooms::hub_apply::write_read(&tx, room, read, now)?;
                    }
                }
                tx.execute("UPDATE room_hub_subject SET repair_from_current_hub=0 WHERE room_id=?1", [room])?;
            }
            let text = match (why, carried_read.is_some()) {
                (Some(why), _) if lost => Some(removed_text(&title, why)),
                (Some(why), carried) => {
                    // The repair discarded this computer's copy before the
                    // replay that just failed, so say what the replay brought
                    // back instead of assuming the old copy is still here.
                    let rebuilt = copy_posts(&tx, room)?;
                    Some(if !room_exists {
                        removed_text(&title, why)
                    } else if posts_before.is_some_and(|before| rebuilt >= before) {
                        if carried {
                            format!("The posts of room \"{title}\" that only this computer had are carried over to the new hub, but this computer's copy of the room couldn't be rebuilt from the new hub: {why}. Its messages here are unchanged.")
                        } else {
                            format!("The copy of room \"{title}\" on this computer is still damaged: {why}. Its messages here are unchanged.")
                        }
                    } else {
                        // A repair started before the count was recorded has
                        // no count; it is not reported as unchanged either.
                        let back = match posts_before {
                            Some(before) => format!("{rebuilt} of its {before} posts are back on this computer"),
                            None => format!("{rebuilt} of its posts are back on this computer; how many it had before isn't known"),
                        };
                        if carried {
                            format!("The posts of room \"{title}\" that only this computer had are carried over to the new hub, but this computer's copy of the room was only partly rebuilt from the new hub: {why}. {back}.")
                        } else {
                            format!("The copy of room \"{title}\" on this computer was only partly rebuilt: {why}. {back}. Its other messages are no longer readable here.")
                        }
                    })
                }
                (None, false) => Some(format!("The copy of room \"{title}\" on this computer was rebuilt from the shared history.")),
                (None, true) => None,
            };
            if let Some(text) = &text {
                notice(&tx, now, text)?;
            }
            tx.execute("UPDATE room_hub_repair SET active=0,original_fault=NULL WHERE room_id=?1", [room])?;
            super::reseed::finish(&tx, room)?;
            tx.commit()?;
            Ok(Some((text, lost)))
        })?;
        if let Some((text, lost)) = &result {
            if *lost {
                self.evict_cached_room_snapshot(room);
            }
            // The person reads the notice. Its text has the room's title, so the line only
            // says that there is one.
            if text.is_some() {
                tracing::info!(
                    room_id = room,
                    posts_lost = *lost,
                    "room repair finished; a notice tells the person the result"
                );
            }
        }
        Ok(result.is_some())
    }
}

pub(super) fn rebuild_reseed(tx: &Connection, room: &str, now: i64) -> rusqlite::Result<()> {
    let (title, origin, previously_received): (String, String, u64) = tx.query_row(
        "SELECT r.title,m.winner_box,s.received_through FROM room_hub_reseed m
         JOIN rooms r USING(room_id) JOIN room_hub_subject s USING(room_id) WHERE room_id=?1",
        [room],
        |r| Ok((r.get(0)?, r.get(1)?, crate::sql_int::get(r, 2)?)),
    )?;
    let posts = copy_posts(tx, room)?;
    discard_copy(tx, room)?;
    tx.execute("DELETE FROM room_hub_queue WHERE room_id=?1", [room])?;
    tx.execute(
        "UPDATE room_hub_subject SET received_through=0,history_seen=0,numbering_json=NULL WHERE room_id=?1",
        [room],
    )?;
    tx.execute(
        "INSERT INTO room_hub_repair(room_id,title,origin_box,generation,active,live_through,copy_posts) VALUES (?1,?2,?3,1,1,?4,?5)
         ON CONFLICT(room_id) DO UPDATE SET title=excluded.title,origin_box=excluded.origin_box,
            generation=generation+1,active=1,live_through=excluded.live_through,replay_through=0,original_fault=NULL,
            copy_posts=excluded.copy_posts",
        params![room, title, origin, crate::sql_int::bind(previously_received)?, posts],
    )?;
    // Pending live writes must survive the rebuild. They remain blocked by the
    // reseed row until replay and the live consumer hand off.
    clear_incident(tx, room, "stuck", now)?;
    clear_incident(tx, room, "damaged", now)?;
    Ok(())
}

fn abandon_hub_work(
    tx: &Connection,
    room: &str,
    rebuilding: bool,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE bus_outbox SET quarantined_at=?2,last_error='room_repaired'
         WHERE family='hub_room' AND object_key=?1 AND published_at IS NULL AND quarantined_at IS NULL",
        params![room, now],
    )?;
    for table in ["room_hub_switch", "room_hub_queue", "room_hub_push_intent"] {
        tx.execute(&format!("DELETE FROM {table} WHERE room_id=?1"), [room])?;
    }
    super::pending::abandon_for_repair(tx, room, rebuilding, now)
}

/// The posts in this computer's copy of `room`. A repair records the count
/// before it discards the copy, so a replay that fails can say whether the
/// rebuilt copy holds fewer.
fn copy_posts(tx: &Connection, room: &str) -> rusqlite::Result<i64> {
    tx.query_row(
        "SELECT count(*) FROM room_events WHERE room_id=?1 AND kind='post'",
        [room],
        |row| row.get(0),
    )
}

fn removed_text(title: &str, why: &str) -> String {
    format!("The copy of room \"{title}\" on this computer couldn't be rebuilt, so it was removed: {why}.")
}

fn discard_copy(tx: &Connection, room: &str) -> rusqlite::Result<()> {
    // Keep previously emitted effect ids and the operator's audit log. They
    // are evidence of deliveries and actions, not part of the rebuilt room.
    for table in [
        "room_members",
        "room_operator_read_position",
        "room_hand_obligation",
        "room_post_fanout",
        "room_hub_receipt",
        "inbox_room_mandatory_post",
        "room_events",
        "rooms",
    ] {
        tx.execute(&format!("DELETE FROM {table} WHERE room_id=?1"), [room])?;
    }
    tx.execute(
        "UPDATE room_wake_read_revision SET revision=revision+1 WHERE singleton=1",
        [],
    )?;
    Ok(())
}

fn notice(tx: &Connection, now: i64, text: &str) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO user_notice(sender_kind,sender_id,requested_severity,delivered_severity,
            rate_limit_mark,title,created_at,updated_at)
         VALUES ('module','prefrontal','attention','attention','none',?1,?2,?2)",
        params![text, now],
    )?;
    Ok(())
}

pub(super) fn skip_live(tx: &Connection, subject: &str, seq: u64) -> rusqlite::Result<bool> {
    let skipped = tx.execute(
        "UPDATE room_hub_repair SET live_through=max(live_through,?2)
         WHERE active=1 AND room_id=(SELECT room_id FROM room_hub_subject WHERE subject=?1)",
        params![subject, crate::sql_int::bind(seq)?],
    )?;
    if skipped != 0 {
        return Ok(true);
    }
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_hub_subject JOIN rooms USING(room_id)
         WHERE subject=?1 AND hub_kept_local)",
        [subject],
        |row| row.get(0),
    )
}

pub(crate) fn active(tx: &Connection, room: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_hub_repair WHERE room_id=?1 AND active=1)",
        [room],
        |row| row.get(0),
    )
}
