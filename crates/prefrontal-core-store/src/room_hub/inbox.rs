use rusqlite::{params, Connection, OptionalExtension};
use std::time::{Duration, Instant};

use super::incidents::{clear_incident, raise_incident};
use super::{
    hub_room_subject, repair, HubRoomClear, HubRoomPayload, HubRoomRecord, HubRoomRepairJob,
};
use crate::rooms::hub_apply::PreparedHubPost;
use crate::slow_room_write::{self, Step};
use crate::{rooms::hub_apply, AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod tests;

const HUB_POST_HISTORY_ATTEMPTS: usize = 3;

#[derive(Clone)]
pub struct HubRoomDelivery {
    pub stream_seq: u64,
    pub subject: String,
    pub wire: Vec<u8>,
}

pub struct HubQueuedDelivery {
    pub delivery: HubRoomDelivery,
    pub room_id: String,
}

/// A failed open never supplies a trusted event id, class or previous sequence.
pub enum HubRoomOpen {
    Opened(HubRoomClear, Box<HubRoomRecord>),
    KeyUnavailable { room_id: String },
    Damaged { room_id: Option<String> },
    OpenFailed { room_id: String },
    WrongSubject,
}

impl HubRoomOpen {
    fn timing_keys(&self) -> (Option<&str>, &'static str) {
        match self {
            Self::Opened(_, record) => {
                let kind = match &record.payload {
                    HubRoomPayload::Post { .. } => "post",
                    HubRoomPayload::State { .. } => "control",
                    HubRoomPayload::Read { .. } => "read",
                    HubRoomPayload::History { .. } => "history",
                };
                (Some(&record.room_id), kind)
            }
            Self::KeyUnavailable { room_id } => (Some(room_id), "key_unavailable"),
            Self::OpenFailed { room_id } => (Some(room_id), "open_failed"),
            Self::Damaged { room_id } => (room_id.as_deref(), "damaged"),
            Self::WrongSubject => (None, "wrong_subject"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HubIntake {
    Applied,
    Ignored,
    Rejected,
    Held,
    Queued,
    Gapped,
    /// The delivery was not committed. Retry it without acknowledging it or advancing the cursor.
    RetryHistory,
}

impl AlfonsoCoreStore {
    pub fn hub_room_checkpoint(&self) -> Result<u64, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row("SELECT received_through FROM room_hub_store", [], |r| {
                crate::sql_int::get(r, 0)
            })
        })
    }

    /// Acknowledge only after a successful outcome other than `RetryHistory`.
    /// A failed or deferred mutation moves neither the checkpoint nor the queue.
    pub fn hub_room_intake(
        &self,
        delivery: &HubRoomDelivery,
        opened: &HubRoomOpen,
        now: i64,
    ) -> Result<HubIntake, CoreStoreError> {
        self.hub_room_intake_inner(delivery, opened, now, false, None)
    }

    /// Called in a fresh transaction after three storage failures on this delivery.
    pub fn hub_room_hold_stuck(
        &self,
        delivery: &HubRoomDelivery,
        opened: &HubRoomOpen,
        now: i64,
    ) -> Result<HubIntake, CoreStoreError> {
        self.hub_room_intake_inner(delivery, opened, now, true, None)
    }

    pub fn hub_room_replay_intake(
        &self,
        job: &HubRoomRepairJob,
        delivery: &HubRoomDelivery,
        opened: &HubRoomOpen,
        now: i64,
        stuck: bool,
    ) -> Result<HubIntake, CoreStoreError> {
        self.hub_room_intake_inner(delivery, opened, now, stuck, Some(job))
    }

    fn hub_room_intake_inner(
        &self,
        delivery: &HubRoomDelivery,
        opened: &HubRoomOpen,
        now: i64,
        stuck: bool,
        job: Option<&HubRoomRepairJob>,
    ) -> Result<HubIntake, CoreStoreError> {
        self.with_hub_delivery(opened, stuck, now, |tx, opened, post| {
            if let Some(job) = job {
                if delivery.subject != job.subject {
                    return Ok(HubIntake::Ignored);
                }
                let changed = tx.execute(
                    "UPDATE room_hub_repair SET replay_through=?3 WHERE room_id=?1
                     AND generation=?2 AND active=1 AND replay_through<?3",
                    params![
                        job.room_id,
                        job.generation,
                        crate::sql_int::bind(delivery.stream_seq)?
                    ],
                )?;
                if changed == 0 {
                    return Ok(HubIntake::Ignored);
                }
                return intake(tx, delivery, opened, now, stuck, post);
            }
            let checkpoint: u64 =
                tx.query_row("SELECT received_through FROM room_hub_store", [], |r| {
                    crate::sql_int::get(r, 0)
                })?;
            if delivery.stream_seq <= checkpoint {
                return Ok(HubIntake::Ignored);
            }
            let outcome = if repair::skip_live(tx, &delivery.subject, delivery.stream_seq)? {
                HubIntake::Ignored
            } else {
                intake(tx, delivery, opened, now, stuck, post)?
            };
            tx.execute(
                "UPDATE room_hub_store SET received_through = ?1 WHERE received_through < ?1",
                [crate::sql_int::bind(delivery.stream_seq)?],
            )?;
            Ok(outcome)
        })
    }

    fn with_hub_delivery(
        &self,
        opened: &HubRoomOpen,
        stuck: bool,
        now: i64,
        mut apply: impl FnMut(
            &Connection,
            &HubRoomOpen,
            Option<&mut PreparedHubPost>,
        ) -> rusqlite::Result<HubIntake>,
    ) -> Result<HubIntake, CoreStoreError> {
        let opened = match opened {
            HubRoomOpen::Opened(clear, record) if !record.matches_clear(clear) => {
                &HubRoomOpen::WrongSubject
            }
            _ => opened,
        };
        let record = match opened {
            HubRoomOpen::Opened(_, record)
                if !stuck
                    && record.reseed.is_none()
                    && matches!(record.payload, HubRoomPayload::Post { .. }) =>
            {
                Some(record)
            }
            _ => None,
        };
        let (room, kind) = opened.timing_keys();
        for _ in 0..HUB_POST_HISTORY_ATTEMPTS {
            let (mut post, history_read) = match record {
                Some(record) => {
                    let start = Instant::now();
                    let prepared = self.with_read(|conn| PreparedHubPost::read(conn, record))?;
                    (prepared, start.elapsed())
                }
                _ => (None, Duration::ZERO),
            };
            #[cfg(test)]
            if post.is_some() {
                tests::after_post_read(self);
            }
            // Each transaction owns one delivery, including its durable effects
            // and cursor. A stale reader snapshot retries without moving either.
            let _timing = slow_room_write::Scope::hub(room, kind, history_read);
            let outcome = self.with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                if let (Some(post), Some(record)) = (&post, record) {
                    if !post.is_current(&tx, &record.room_id)? {
                        return Ok(None);
                    }
                }
                slow_room_write::step(Step::HubApply);
                let outcome = apply(&tx, opened, post.as_mut())?;
                if outcome == HubIntake::Applied {
                    if let HubRoomOpen::Opened(_, record) = opened {
                        slow_room_write::step(Step::HubReserveSeats);
                        crate::rooms::hub_invites::reserve_pending_seats(
                            &tx,
                            record,
                            self.local_machine_id_source(),
                            now,
                        )?;
                    }
                }
                tx.commit()?;
                Ok(Some(outcome))
            })?;
            if let Some(outcome) = outcome {
                return Ok(outcome);
            }
        }
        // Contention is not a storage failure: keep the same delivery at the
        // front instead of marking it stuck or reading history under the writer.
        Ok(HubIntake::RetryHistory)
    }

    /// Only the oldest durable delivery in each room can be retried or applied.
    pub fn hub_room_queue_heads(&self) -> Result<Vec<HubQueuedDelivery>, CoreStoreError> {
        self.with_read(|conn| {
            // The (room_id, hub_seq) index skips each room's tail and finds its oldest row.
            // Keep the queued-room walk outside both lookups so an empty queue visits no subjects.
            let mut stmt = conn.prepare(
                "WITH RECURSIVE queued_rooms(room_id) AS (
                     SELECT (SELECT room_id FROM room_hub_queue ORDER BY room_id LIMIT 1)
                     UNION ALL
                     SELECT (SELECT room_id FROM room_hub_queue
                             WHERE room_id > r.room_id ORDER BY room_id LIMIT 1)
                     FROM queued_rooms r WHERE r.room_id IS NOT NULL
                 )
                 SELECT q.hub_seq, q.room_id, q.subject, q.wire
                 FROM queued_rooms r
                 CROSS JOIN room_hub_subject s ON s.room_id = r.room_id
                 CROSS JOIN room_hub_queue q ON q.hub_seq = (
                     SELECT head.hub_seq FROM room_hub_queue head
                     WHERE head.room_id = r.room_id ORDER BY head.hub_seq LIMIT 1
                 )
                 WHERE s.fault IS NULL
                 ORDER BY q.hub_seq",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(HubQueuedDelivery {
                    delivery: HubRoomDelivery {
                        stream_seq: crate::sql_int::get(row, 0)?,
                        subject: row.get(2)?,
                        wire: row.get(3)?,
                    },
                    room_id: row.get(1)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn hub_room_queue_is_stuck(&self, hub_seq: u64) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM room_hub_queue WHERE hub_seq=?1 AND hold='stuck')",
                [crate::sql_int::bind(hub_seq)?],
                |row| row.get(0),
            )
        })
    }

    pub fn hub_room_hold_queued(
        &self,
        head: &HubQueuedDelivery,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE room_hub_queue SET hold='stuck' WHERE room_id=?1 AND hub_seq=?2
                 AND hub_seq=(SELECT min(hub_seq) FROM room_hub_queue WHERE room_id=?1)",
                params![
                    head.room_id,
                    crate::sql_int::bind(head.delivery.stream_seq)?
                ],
            )?;
            if changed != 0 {
                raise_incident(&tx, &head.room_id, "stuck", now)?;
            }
            tx.commit()
        })
    }

    /// Draining a queued delivery never rewrites the global checkpoint.
    pub fn hub_room_apply_queued(
        &self,
        head: &HubQueuedDelivery,
        opened: &HubRoomOpen,
        now: i64,
    ) -> Result<HubIntake, CoreStoreError> {
        self.with_hub_delivery(opened, false, now, |tx, opened, post| {
            let queued: Option<u64> = tx.query_row(
                "SELECT q.previous_hub_seq FROM room_hub_queue q JOIN room_hub_subject s USING(room_id)
                 WHERE q.room_id=?1 AND s.fault IS NULL ORDER BY q.hub_seq LIMIT 1",
                [&head.room_id], |row| crate::sql_int::get(row, 0),
            ).optional()?;
            // Recheck the specific head after the vault call, which ran outside the writer.
            let first: Option<u64> = tx.query_row(
                "SELECT min(hub_seq) FROM room_hub_queue WHERE room_id=?1",
                [&head.room_id], |row| crate::sql_int::get_optional(row, 0),
            )?;
            let Some(previous) = queued.filter(|_| first == Some(head.delivery.stream_seq)) else {
                return Ok(HubIntake::Ignored);
            };
            let outcome = settle(tx, &head.delivery, &head.room_id, previous, opened, now, false, post)?;
            if outcome != HubIntake::Held {
                tx.execute("DELETE FROM room_hub_queue WHERE hub_seq=?1", [crate::sql_int::bind(head.delivery.stream_seq)?])?;
                clear_incident(tx, &head.room_id, "stuck", now)?;
                clear_incident(tx, &head.room_id, "damaged", now)?;
            }
            Ok(outcome)
        })
    }

    /// Gives a held room up as damaged. No operation does it any more; tests use
    /// it to reach a room that needs a repair.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hub_room_release_held(&self, room_id: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM room_hub_queue WHERE room_id=?1 AND hold IS NOT NULL)",
                [room_id],
                |row| row.get::<_, bool>(0),
            )? {
                return Ok(false);
            }
            mark_fault(&tx, room_id, "gapped", now)?;
            tx.commit()?;
            Ok(true)
        })
    }
}

fn intake(
    tx: &Connection,
    delivery: &HubRoomDelivery,
    opened: &HubRoomOpen,
    now: i64,
    stuck: bool,
    post: Option<&mut PreparedHubPost>,
) -> rusqlite::Result<HubIntake> {
    let room_id = match opened {
        HubRoomOpen::Opened(clear, _) => Some(clear.room_id.as_str()),
        HubRoomOpen::KeyUnavailable { room_id } | HubRoomOpen::OpenFailed { room_id } => {
            Some(room_id.as_str())
        }
        HubRoomOpen::Damaged { room_id } => room_id.as_deref(),
        HubRoomOpen::WrongSubject => {
            tracing::warn!(hub_seq = delivery.stream_seq, "shared rooms: ignored a hub message whose sealed contents don't match its envelope");
            return Ok(HubIntake::Ignored);
        }
    };
    let known_room;
    let room_id = if let Some(room_id) = room_id {
        if hub_room_subject(room_id)? != delivery.subject {
            tracing::warn!(
                hub_seq = delivery.stream_seq,
                "shared rooms: ignored a hub message published on another room's subject"
            );
            return Ok(HubIntake::Ignored);
        }
        room_id
    } else {
        known_room = tx
            .query_row(
                "SELECT room_id FROM room_hub_subject WHERE subject=?1",
                [&delivery.subject],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        let Some(known_room) = known_room.as_deref() else {
            tracing::warn!(
                hub_seq = delivery.stream_seq,
                "shared rooms: ignored an unreadable hub message on a subject no room here uses"
            );
            return Ok(HubIntake::Ignored);
        };
        known_room
    };
    tx.execute(
        "INSERT INTO room_hub_subject(room_id,subject) VALUES (?1,?2) ON CONFLICT(room_id) DO NOTHING",
        params![room_id, delivery.subject],
    )?;
    let (previous, fault): (u64, Option<String>) = tx.query_row(
        "SELECT received_through,fault FROM room_hub_subject WHERE room_id=?1",
        [room_id],
        |r| Ok((crate::sql_int::get(r, 0)?, r.get(1)?)),
    )?;
    // The subject repair consumer can get ahead of the fleet-wide consumer.
    if delivery.stream_seq <= previous {
        return Ok(HubIntake::Ignored);
    }
    tx.execute(
        "UPDATE room_hub_subject SET received_through=?2 WHERE room_id=?1",
        params![room_id, crate::sql_int::bind(delivery.stream_seq)?],
    )?;
    // Nothing drains a faulted subject's queue: repair, the only way out of a
    // fault, discards it and replays the subject from the hub instead.
    if fault.is_some() {
        return Ok(HubIntake::Ignored);
    }
    if let HubRoomOpen::Opened(clear, _) = opened {
        if clear.prev != previous {
            let missing_through = clear.prev.min(delivery.stream_seq - 1);
            return gap_after(tx, room_id, previous, missing_through, now);
        }
    }
    if matches!(opened, HubRoomOpen::OpenFailed { .. }) {
        return gap_unopenable(tx, room_id, delivery.stream_seq, now);
    }
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_hub_queue WHERE room_id=?1)",
        [room_id],
        |row| row.get::<_, bool>(0),
    )? {
        save_queue(tx, delivery, room_id, previous, None)?;
        return Ok(HubIntake::Queued);
    }
    settle(tx, delivery, room_id, previous, opened, now, stuck, post)
}

fn settle(
    tx: &Connection,
    delivery: &HubRoomDelivery,
    room_id: &str,
    previous: u64,
    opened: &HubRoomOpen,
    now: i64,
    stuck: bool,
    post: Option<&mut PreparedHubPost>,
) -> rusqlite::Result<HubIntake> {
    match opened {
        HubRoomOpen::Opened(clear, record) if clear.room_id == room_id => {
            if clear.prev != previous {
                let missing_through = clear.prev.min(delivery.stream_seq.saturating_sub(1));
                return gap_after(tx, room_id, previous, missing_through, now);
            }
            if !stuck {
                if let Some(outcome) = super::reseed::intake(tx, record, delivery.stream_seq, now)?
                {
                    return Ok(outcome);
                }
                super::pending::count_past_own(tx, record)?;
                return hub_apply::apply(tx, record, delivery.stream_seq, now, post);
            }
        }
        HubRoomOpen::KeyUnavailable {
            room_id: opened_room,
        } if opened_room == room_id => {
            save_queue(tx, delivery, room_id, previous, Some("key_unavailable"))?;
            return Ok(HubIntake::Held);
        }
        HubRoomOpen::OpenFailed {
            room_id: opened_room,
        } if opened_room == room_id => {
            return gap_unopenable(tx, room_id, delivery.stream_seq, now);
        }
        _ => {
            save_queue(tx, delivery, room_id, previous, Some("damaged"))?;
            raise_incident(tx, room_id, "damaged", now)?;
            return Ok(HubIntake::Held);
        }
    }
    save_queue(tx, delivery, room_id, previous, Some("stuck"))?;
    raise_incident(tx, room_id, "stuck", now)?;
    Ok(HubIntake::Held)
}

fn gap_after(
    tx: &Connection,
    room_id: &str,
    previous: u64,
    missing_through: u64,
    now: i64,
) -> rusqlite::Result<HubIntake> {
    // A surviving delivery can be replayed during repair, so its slot is not in a predecessor gap.
    if missing_through > previous {
        super::pending::reject_published_gap(tx, room_id, previous, missing_through, now)?;
    }
    mark_fault(tx, room_id, "gapped", now)?;
    Ok(HubIntake::Gapped)
}

fn gap_unopenable(
    tx: &Connection,
    room_id: &str,
    hub_seq: u64,
    now: i64,
) -> rusqlite::Result<HubIntake> {
    // Neither the envelope's message class nor its history number is trusted.
    // A numbered placeholder cannot make later state commands safe to replay.
    let outcome = gap_after(tx, room_id, hub_seq.saturating_sub(1), hub_seq, now)?;
    tracing::warn!(
        room_id,
        hub_seq,
        code = "fleet_epoch_open_failed",
        "shared rooms: skipped a hub message the vault couldn't open; recorded a gap and moved on"
    );
    Ok(outcome)
}

fn save_queue(
    tx: &Connection,
    delivery: &HubRoomDelivery,
    room_id: &str,
    previous: u64,
    hold: Option<&str>,
) -> rusqlite::Result<()> {
    // An unchanged hold must not wake the retry loop that just checked it.
    tx.execute(
        "INSERT INTO room_hub_queue(hub_seq,room_id,subject,previous_hub_seq,wire,hold)
         VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(hub_seq) DO UPDATE SET hold=excluded.hold
         WHERE room_hub_queue.hold IS NOT excluded.hold",
        params![
            crate::sql_int::bind(delivery.stream_seq)?,
            room_id,
            delivery.subject,
            crate::sql_int::bind(previous)?,
            delivery.wire,
            hold
        ],
    )?;
    Ok(())
}

const QUARANTINE_ROOM_OUTBOX_SQL: &str =
    "UPDATE bus_outbox SET quarantined_at=?2,last_error=?3 WHERE family='hub_room' AND object_key=?1
     AND published_at IS NULL AND quarantined_at IS NULL";

pub(crate) fn mark_fault(
    tx: &Connection,
    room_id: &str,
    fault: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let changed = tx.execute(
        "INSERT INTO room_hub_subject(room_id,subject,fault) VALUES (?1,?2,?3)
         ON CONFLICT(room_id) DO UPDATE SET fault=excluded.fault WHERE room_hub_subject.fault IS NULL",
        params![room_id, hub_room_subject(room_id)?, fault],
    )?;
    if changed == 0 {
        return Ok(());
    }
    let mode = if fault == "collided" {
        "collided"
    } else {
        "gapped"
    };
    tx.execute(
        "UPDATE rooms SET hub_mode=?2 WHERE room_id=?1",
        params![room_id, mode],
    )?;
    tx.execute("DELETE FROM room_hub_queue WHERE room_id=?1", [room_id])?;
    tx.execute(
        "UPDATE room_hub_subject SET repair_from_current_hub=1 WHERE room_id=?1
        AND EXISTS(SELECT 1 FROM room_hub_reseed WHERE room_id=?1)",
        [room_id],
    )?;
    super::reseed::finish(tx, room_id)?;
    clear_incident(tx, room_id, "stuck", now)?;
    clear_incident(tx, room_id, "damaged", now)?;
    withdraw_unconfirmed_writes(tx, room_id, fault, true, now)?;
    raise_incident(tx, room_id, fault, now)
}

/// Stop this room's writes that the hub has not confirmed here, now that a
/// fault makes the subject ignore their echo. Every one of them is
/// quarantined so it is never published again. A write never published is
/// rejected with `reason`, and its post's sender is told once that it won't
/// be delivered. A write the hub already stored (its outbox row carries the
/// hub's stream sequence) has reached the other computers: the publisher
/// chains each post to the hub's head, so they apply it. It is settled as
/// sent, with no notice: telling its sender to post again would make a second
/// copy. The room tool can only confirm a join after this copy seats its caller,
/// so those joins stay pending for repair. For posts, the confirmation holds
/// whatever this computer has received: an echo at or below
/// `received_through` can still be waiting behind a held delivery in the
/// room's queue, which a fault deletes before calling this. Repair that
/// rebuilds this computer's copy replays the write from the hub by event id.
///
/// A write whose publish was attempted but never acknowledged (a lost
/// acknowledgement, or a restart before the stamp) may or may not be on the
/// hub. With `keep_unknown`, it stays pending with no notice until repair
/// reads the hub for it ([`settle_unknown_write`]). Without it, as for a
/// losing create whose room never existed here, it is withdrawn like a write
/// never published.
pub(crate) fn withdraw_unconfirmed_writes(
    tx: &Connection,
    room_id: &str,
    reason: &str,
    keep_unknown: bool,
    now: i64,
) -> rusqlite::Result<()> {
    let writes = tx
        .prepare_cached(&format!(
            "SELECT p.payload_json,a.agent_id,o.stream_seq IS NOT NULL,o.attempts>0
             FROM room_hub_pending p
             JOIN bus_outbox o ON o.outbox_seq=p.outbox_seq
             LEFT JOIN agent a ON a.agent_id=p.delayed_post_sender
                 AND a.terminal_reason IS NULL AND a.{}
             WHERE p.room_id=?1 AND p.rejected=0 AND o.quarantined_at IS NULL
             ORDER BY p.local_seq",
            crate::inbox::HEAD_ROLE_SQL
        ))?
        .query_map(params![room_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, bool>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    tx.execute(QUARANTINE_ROOM_OUTBOX_SQL, params![room_id, now, reason])?;
    for (json, sender, stored_by_hub, attempted) in writes {
        let record: HubRoomRecord =
            serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let needs_local_apply = super::pending::is_head_join(&record);
        if stored_by_hub && !needs_local_apply {
            super::pending::finish(tx, &record, None, now)?;
            continue;
        }
        if (attempted || stored_by_hub) && keep_unknown {
            continue;
        }
        withdraw(tx, &record, reason, sender.as_deref(), now)?;
    }
    Ok(())
}

fn withdraw(
    tx: &Connection,
    record: &HubRoomRecord,
    reason: &str,
    sender: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    super::pending::finish(tx, record, Some(reason), now)?;
    crate::rooms::flow_post::hub::release_receipt(tx, &record.event_id)?;
    if let Some(sender) = sender {
        super::notices::notice_withdrawn_post(tx, &record.room_id, &record.event_id, sender, now)?;
    }
    Ok(())
}

/// This room's pending writes whose outcome is unknown: a fault left them
/// pending because their publish was attempted but never acknowledged.
fn unknown_writes_sql() -> String {
    format!(
        "SELECT p.event_id,p.payload_json,o.last_error,a.agent_id
         FROM room_hub_pending p JOIN bus_outbox o ON o.outbox_seq=p.outbox_seq
         LEFT JOIN agent a ON a.agent_id=p.delayed_post_sender
             AND a.terminal_reason IS NULL AND a.{}
         WHERE p.room_id=?1 AND p.rejected=0 AND o.stream_seq IS NULL AND o.attempts>0
           AND o.quarantined_at IS NOT NULL",
        crate::inbox::HEAD_ROLE_SQL
    )
}

/// Settle a write whose outcome a fault left unknown, now that the hub has
/// been read for it. A write the hub stored is settled as sent, like a write
/// whose acknowledgement arrived. A write the hub doesn't have gets the
/// withdrawal a write never published gets at the fault, with the fault as its
/// reason. Returns false when the write was no longer waiting.
pub(crate) fn settle_unknown_write(
    tx: &Connection,
    room_id: &str,
    event_id: &str,
    stored: bool,
    now: i64,
) -> rusqlite::Result<bool> {
    let write = tx
        .query_row(
            &format!("{} AND p.event_id=?2", unknown_writes_sql()),
            params![room_id, event_id],
            |row| {
                Ok((
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((json, fault, sender)) = write else {
        return Ok(false);
    };
    let record: HubRoomRecord =
        serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?;
    if stored && !super::pending::is_head_join(&record) {
        super::pending::finish(tx, &record, None, now)?;
    } else {
        // A kept-local repair cannot apply a join it only found on the hub.
        let reason = if stored {
            "room_repaired"
        } else {
            fault.as_deref().unwrap_or("gapped")
        };
        withdraw(tx, &record, reason, sender.as_deref(), now)?;
    }
    Ok(true)
}

/// Withdraw every write of `room_id` whose outcome is still unknown after a
/// replay of the room's whole hub subject: the hub doesn't have them.
pub(crate) fn withdraw_unknown_writes(
    tx: &Connection,
    room_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let events = tx
        .prepare(&unknown_writes_sql())?
        .query_map([room_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for event in events {
        settle_unknown_write(tx, room_id, &event, false, now)?;
    }
    Ok(())
}
