use rusqlite::{params, Connection, OptionalExtension};

use super::incidents::ComputerFault;
use super::{
    hub_room_message_id, hub_room_subject, inbox, reseed, HubRoomCommand, HubRoomPayload,
    HubRoomRecord,
};
use crate::{agent_registry::LocalMachineIdSource, bus_outbox, AlfonsoCoreStore, CoreStoreError};

const FAMILY: &str = "hub_room";

pub struct HubOutboxEntry {
    pub outbox_seq: i64,
    pub record: HubRoomRecord,
    /// Reseed records and already-staged final snapshots require this exact subject sequence.
    pub previous_subject_seq: Option<u64>,
}

pub enum HubPublishAdmission {
    Send,
    Wait,
    Retired,
}

impl AlfonsoCoreStore {
    pub fn admit_hub_room_publish(
        &self,
        entry: &HubOutboxEntry,
        now: i64,
    ) -> Result<HubPublishAdmission, CoreStoreError> {
        use crate::fonso_admission::{residence_since, FonsoWait};
        use crate::replaced_computer::{self, ReplacementState};
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            if let HubRoomPayload::Post { author_agent_id, .. } = &entry.record.payload {
                if let Some(row) = replaced_computer::read(&tx)? {
                    if row.replacement.state == ReplacementState::Replaced {
                        return Ok(HubPublishAdmission::Wait);
                    }
                    // A legacy room seat can name the Fonso by its chat rather
                    // than its agent ID. The post transaction saves that ID
                    // separately for notices about the pending post.
                    let sender = tx.query_row(
                        "SELECT delayed_post_sender FROM room_hub_pending WHERE room_id=?1 AND event_id=?2",
                        params![entry.record.room_id, entry.record.event_id],
                        |r| r.get::<_, Option<String>>(0),
                    ).optional()?.flatten();
                    if let Some(agent) = author_agent_id.as_deref().or(sender.as_deref()) {
                        match residence_since(&tx, agent, row.seen_at_ms)? {
                            Some(FonsoWait::NotHere) => {
                                reject_if_pending(&tx, entry, replaced_computer::CODE, now)?;
                                tx.execute("DELETE FROM bus_outbox WHERE outbox_seq=?1 AND published_at IS NULL", [entry.outbox_seq])?;
                                tx.commit()?;
                                return Ok(HubPublishAdmission::Retired);
                            }
                            Some(_) => return Ok(HubPublishAdmission::Wait),
                            None => (),
                        }
                    }
                }
            }
            tx.commit()?;
            Ok(HubPublishAdmission::Send)
        })
    }

    /// An agent can move while its Seat is queued. Discard a superseded draft
    /// only when it has never reached the publisher; an attempted write still
    /// has to settle through the hub's existing acknowledgement path.
    pub fn discard_stale_unpublished_room_seat(
        &self,
        entry: &HubOutboxEntry,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let HubRoomPayload::State { command } = &entry.record.payload else {
            return Ok(false);
        };
        let HubRoomCommand::Seat {
            from, to, agent_id, ..
        } = command.as_ref()
        else {
            return Ok(false);
        };
        if !from.is_pending_seat() {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            if crate::rooms::hub_invites::held_session(&tx, &entry.record.origin_box, agent_id)?.as_ref() == Some(to) {
                return Ok(false);
            }
            let removed = tx.execute(
                "DELETE FROM bus_outbox WHERE outbox_seq=?1 AND published_at IS NULL AND attempts=0",
                [entry.outbox_seq],
            )? != 0;
            if removed {
                super::pending::finish(&tx, &entry.record, Some("stale_pending_seat"), now)?;
            }
            tx.commit()?;
            Ok(removed)
        })
    }

    pub fn hub_room_box_id(&self, now: i64) -> Result<Option<String>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let id = box_id(&tx, self.local_machine_id_source(), now)?;
            tx.commit()?;
            Ok(id)
        })
    }

    /// Atomically authorize the origin and put a stable event into the bus outbox.
    pub fn hub_room_enqueue(&self, record: &HubRoomRecord) -> Result<i64, CoreStoreError> {
        let seq = self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let id = box_id(&tx, self.local_machine_id_source(), record.created_at)?;
            let forbidden = id.as_deref() != Some(record.origin_box.as_str())
                || record.room_id.starts_with("rm_board_")
                || tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM room_hub_subject WHERE room_id=?1 AND fault IS NOT NULL)
                     OR EXISTS(SELECT 1 FROM rooms WHERE room_id=?1 AND (is_primary OR mode='board'))",
                    [&record.room_id], |row| row.get::<_, bool>(0),
                )?;
            let seq = if forbidden { None } else { Some(enqueue(&tx, record)?) };
            tx.commit()?;
            Ok(seq)
        })?;
        seq.ok_or_else(|| {
            CoreStoreError::new(format!(
                "room {} can't be published to the hub from this computer: it is a board or primary room, it has a fault, or this computer isn't the event's origin",
                record.room_id
            ))
        })
    }

    pub fn hub_room_outbox_head(&self, now: i64) -> Result<Option<HubOutboxEntry>, CoreStoreError> {
        let (pending, blocked) = self.with_read(|conn| {
            let row = conn
                .query_row(
                    &bus_outbox::pending_family_where_sql(
                        "object_kind IN ('room_hub_switch','room_hub_carry') OR NOT EXISTS
                         (SELECT 1 FROM room_hub_reseed WHERE room_id=bus_outbox.object_key)",
                    ),
                    [FAMILY],
                    bus_outbox::read,
                )
                .optional()?;
            let blocked = row.is_none() && ComputerFault::OutboxOrigin.active(conn)?;
            let pending = row
                .map(|row| {
                    let previous = if row.object_kind == reseed::publish::OUTBOX_KIND {
                        Some(conn.query_row(
                            "SELECT published_hub_seq FROM room_hub_switch WHERE room_id=?1",
                            [&row.object_key],
                            |r| crate::sql_int::get(r, 0),
                        )?)
                    } else {
                        None
                    };
                    Ok::<_, rusqlite::Error>((row, previous))
                })
                .transpose()?;
            Ok((pending, blocked))
        })?;
        let Some((row, previous_subject_seq)) = pending else {
            if blocked {
                self.with_conn(|conn| {
                    let tx = conn.unchecked_transaction()?;
                    ComputerFault::OutboxOrigin.clear(&tx, now)?;
                    tx.commit()
                })?;
            }
            return Ok(None);
        };
        let mut record: HubRoomRecord =
            serde_json::from_str(row.payload_json.as_deref().unwrap_or(""))
                .map_err(|_| CoreStoreError::new("invalid stored hub room record".into()))?;
        self.with_read(|conn| {
            crate::rooms::hub_apply::target::name_queued_target(conn, &mut record)
        })?;
        let matching_origin = self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let matches = match box_id(&tx, self.local_machine_id_source(), now)? {
                Some(id) if record.origin_box == id => {
                    ComputerFault::OutboxOrigin.clear(&tx, now)?;
                    true
                }
                Some(_) => {
                    ComputerFault::OutboxOrigin.raise(&tx, now)?;
                    false
                }
                None => false,
            };
            tx.commit()?;
            Ok(matches)
        })?;
        if !matching_origin {
            return Ok(None);
        }
        Ok(Some(HubOutboxEntry {
            outbox_seq: row.outbox_seq,
            record,
            previous_subject_seq,
        }))
    }

    pub fn hub_room_stamp(
        &self,
        entry: &HubOutboxEntry,
        stream_seq: u64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let Some(previous) = entry.previous_subject_seq else {
            return self.bus_stamp(entry.outbox_seq, stream_seq, now);
        };
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE bus_outbox SET published_at=?2,stream_seq=?3,last_error=NULL
                 WHERE outbox_seq=?1 AND published_at IS NULL AND quarantined_at IS NULL",
                params![entry.outbox_seq, now, crate::sql_int::bind(stream_seq)?],
            )?;
            if changed != 0 {
                reseed::publish::stamp(&tx, &entry.record, previous, stream_seq)?;
            }
            tx.commit()
        })
    }

    /// The publisher counts an attempt on the outbox row before each publish,
    /// so a lost acknowledgement leaves the write's outcome marked unknown.
    /// A refusal for a stale expected sequence proves that attempt stored
    /// nothing, so it no longer counts.
    pub fn hub_room_publish_refused(&self, entry: &HubOutboxEntry) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE bus_outbox SET attempts=attempts-1
                 WHERE outbox_seq=?1 AND attempts>0 AND published_at IS NULL",
                [entry.outbox_seq],
            )?;
            Ok(())
        })
    }

    pub fn hub_room_receipt_seq(
        &self,
        room_id: &str,
        event_id: &str,
    ) -> Result<Option<u64>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT hub_seq FROM room_hub_receipt WHERE room_id=?1 AND event_id=?2",
                params![room_id, event_id],
                |row| crate::sql_int::get_optional(row, 0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    pub fn hub_room_record_origin(
        &self,
        room_id: &str,
        event_id: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| record_origin(conn, room_id, event_id))
    }

    pub fn hub_room_report_not_granted(&self, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            ComputerFault::HubNotGranted.raise(&tx, now)?;
            tx.commit()
        })
    }

    pub fn hub_room_report_granted(&self, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            ComputerFault::HubNotGranted.clear(&tx, now)?;
            tx.commit()
        })
    }

    pub fn hub_room_mark_collision(
        &self,
        entry: &HubOutboxEntry,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let room = entry.record.room_id.as_str();
            let create = matches!(
                &entry.record.payload,
                HubRoomPayload::State { command } if matches!(command.as_ref(), HubRoomCommand::Create { .. })
            );
            if create && !room_exists(&tx, room)? {
                // The losing create never became a room here, so the subject
                // belongs to the computer that claimed it first. Withdraw this
                // computer's writes for the room but leave the subject
                // unfaulted: the winner's create and later posts then arrive
                // and apply like any other shared room's.
                inbox::withdraw_unconfirmed_writes(&tx, room, "collided", false, now)?;
            } else {
                inbox::mark_fault(&tx, room, "collided", now)?;
            }
            if create {
                reject_if_pending(&tx, entry, "collided", now)?;
            }
            tx.commit()
        })
    }

    pub fn hub_room_mark_missing_subject(
        &self,
        entry: &HubOutboxEntry,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            inbox::mark_fault(&tx, &entry.record.room_id, "gapped", now)?;
            reject_if_pending(&tx, entry, "gapped", now)?;
            tx.commit()
        })
    }

    pub fn hub_room_wait_for_reseed_claim(
        &self,
        entry: &HubOutboxEntry,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            super::reseed::refuse_claim(&tx, &entry.record.room_id, now)?;
            tx.commit()
        })
    }
}

fn room_exists(tx: &Connection, room: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id=?1)",
        [room],
        |row| row.get(0),
    )
}

fn reject_if_pending(
    tx: &Connection,
    entry: &HubOutboxEntry,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    // Intake may have settled this write while the publisher checked the subject.
    let still_pending = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_hub_pending WHERE outbox_seq=?1 AND rejected=0)",
        [entry.outbox_seq],
        |row| row.get::<_, bool>(0),
    )?;
    if still_pending {
        super::pending::finish(tx, &entry.record, Some(reason), now)?;
    }
    Ok(())
}

pub(crate) fn box_id(
    tx: &Connection,
    source: LocalMachineIdSource,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    if let LocalMachineIdSource::Daemon(id) = source {
        let stored: Option<String> =
            tx.query_row("SELECT box_id FROM room_hub_store", [], |row| row.get(0))?;
        if stored.as_ref().is_none_or(|stored| *stored == id) {
            if stored.is_none() {
                tx.execute("UPDATE room_hub_store SET box_id=?1", [&id])?;
            }
            ComputerFault::BoxIdentity.clear(tx, now)?;
            return Ok(Some(id));
        }
    }
    ComputerFault::BoxIdentity.raise(tx, now)?;
    Ok(None)
}

pub(crate) fn enqueue(tx: &Connection, record: &HubRoomRecord) -> rusqlite::Result<i64> {
    enqueue_kind(tx, record, "room_hub_record")
}

pub(super) fn enqueue_kind(
    tx: &Connection,
    record: &HubRoomRecord,
    kind: &str,
) -> rusqlite::Result<i64> {
    if !record.matches_clear(&record.clear(1, 0)) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    bus_outbox::write_outbox(
        tx,
        &bus_outbox::OutboxRow {
            outbox_seq: 0,
            msg_id: format!("{FAMILY}:{}", hub_room_message_id(&record.event_id)),
            family: FAMILY.into(),
            subject: Some(hub_room_subject(&record.room_id)?),
            object_kind: kind.into(),
            object_key: record.room_id.clone(),
            object_key2: None,
            context_json: None,
            payload_json: Some(
                serde_json::to_string(record).map_err(|_| rusqlite::Error::InvalidQuery)?,
            ),
            created_at: record.created_at,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        },
    )
}

pub(crate) fn record_origin(
    tx: &Connection,
    room_id: &str,
    event_id: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO room_hub_receipt(room_id,event_id,outcome) VALUES (?1,?2,'origin')
         ON CONFLICT(room_id,event_id) DO NOTHING",
        params![room_id, event_id],
    )?;
    Ok(())
}
