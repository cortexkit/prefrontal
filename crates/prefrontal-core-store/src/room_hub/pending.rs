use prefrontal_core::rooms::{
    framed_room_effect_id, RoomEventRecord, RoomIdentity, RoomKind, RoomMutationOutcome,
};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

use super::{hub_room_event_id, outbox, HubRoomCommand, HubRoomPayload, HubRoomRecord};

// Give every app a full day to show a refusal, even if another device reads it first.
const REJECTION_RETENTION_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Debug, PartialEq)]
pub enum RoomPostAdmission {
    Committed(Box<RoomMutationOutcome>),
    Pending { event_id: String },
    Echoed(HubWriteReply),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HubWriteState {
    Sending,
    Committed,
    Rejected,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HubWriteReply {
    pub room_id: String,
    pub event_id: String,
    pub state: HubWriteState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// What a waiting member's automatic RSVP does next. Each request for one seat
/// has its own send id: the seat's id for the first request, and
/// `{seat}:{n}` for the n-th request after it.
#[derive(Debug, PartialEq, Eq)]
pub enum AutoRsvpStep {
    /// Ask for the seat under this send id.
    Send(String),
    /// The latest request has not reached the hub yet; asking again would
    /// queue a second copy.
    Sending,
    /// The hub refused the latest request, which has this send id, and the
    /// member has not been told yet. Once the refusal is reported, the next
    /// wait asks again under a new send id.
    Refused(String),
}

/// The latest automatic RSVP request recorded for one seat.
pub(crate) struct SeatRequest {
    pub(crate) send_id: String,
    /// 0 for the seat's own id, n for `{seat}:{n}`.
    pub(crate) attempt: u32,
    pub(crate) state: HubWriteState,
    pub(crate) fingerprint: String,
    pub(crate) refusal_reported: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomPendingWrite {
    pub event_id: String,
    pub created_at: i64,
    pub state: HubWriteState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(flatten)]
    pub kind: PendingWriteKind,
}

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum PendingWriteKind {
    Post { text: String },
    Invite { invitee: PendingInvitee },
    Leave,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingInvitee {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomPendingCreate {
    pub room_id: String,
    pub event_id: String,
    pub title: String,
    pub kind: RoomKind,
    pub state: HubWriteState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

struct VisibleRecord {
    record: HubRoomRecord,
    state: HubWriteState,
    reason: Option<String>,
    send_id: Option<String>,
}

fn visible_record(row: &Row<'_>) -> rusqlite::Result<VisibleRecord> {
    let record = serde_json::from_str(&row.get::<_, String>(0)?).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })?;
    let state = if row.get::<_, bool>(1)? {
        HubWriteState::Rejected
    } else {
        HubWriteState::Sending
    };
    Ok(VisibleRecord {
        record,
        state,
        reason: row.get(2)?,
        send_id: row.get(3)?,
    })
}

pub(crate) fn load_writes(
    conn: &Connection,
    room: &str,
    caller_key: &str,
    now: i64,
) -> rusqlite::Result<Vec<RoomPendingWrite>> {
    let mut stmt = conn.prepare_cached(
        "SELECT p.payload_json, p.rejected, p.rejection_reason, r.send_id
         FROM room_hub_pending p LEFT JOIN room_hub_request r
           ON r.room_id=p.room_id AND r.event_id=p.event_id
         WHERE p.room_id=?1 AND p.caller_key=?2 AND (p.rejected=0 OR p.rejected_until>?3)
            AND (json_extract(p.payload_json,'$.payload.kind')='post'
              OR json_extract(p.payload_json,'$.payload.command.command') IN ('invite','leave'))
         ORDER BY p.local_seq",
    )?;
    let rows = stmt.query_map(params![room, caller_key, now], |row| {
        let VisibleRecord {
            record,
            state,
            reason,
            send_id,
        } = visible_record(row)?;
        let kind = match record.payload {
            HubRoomPayload::Post { input, .. } => PendingWriteKind::Post { text: input.text },
            HubRoomPayload::State { command } => match *command {
                HubRoomCommand::Invite { input, .. } => PendingWriteKind::Invite {
                    invitee: PendingInvitee {
                        agent_id: input.invitee.agent_id,
                        display_name: input.invitee.display_name,
                    },
                },
                HubRoomCommand::Leave { .. } => PendingWriteKind::Leave,
                _ => return Err(rusqlite::Error::InvalidQuery),
            },
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        Ok(RoomPendingWrite {
            event_id: record.event_id,
            created_at: record.created_at,
            state,
            send_id,
            reason,
            kind,
        })
    })?;
    rows.collect()
}

pub(crate) fn load_creates(
    conn: &Connection,
    caller_key: &str,
    kind: Option<RoomKind>,
    now: i64,
) -> rusqlite::Result<Vec<RoomPendingCreate>> {
    // Operator create receipts use "operator_room_create" as the caller key, not the sender's key.
    let mut stmt = conn.prepare_cached(
        "SELECT p.payload_json, p.rejected, p.rejection_reason, r.send_id
         FROM room_hub_pending p LEFT JOIN room_hub_request r
           ON r.room_id=p.room_id AND r.event_id=p.event_id
         WHERE p.caller_key=?1 AND (p.rejected=0 OR p.rejected_until>?2)
           AND json_extract(p.payload_json,'$.payload.command.command')='create'
         ORDER BY p.local_seq",
    )?;
    let mut creates = Vec::new();
    for row in stmt.query_map(params![caller_key, now], visible_record)? {
        let VisibleRecord {
            record,
            state,
            reason,
            send_id,
        } = row?;
        if let HubRoomPayload::State { command } = record.payload {
            if let HubRoomCommand::Create { input, .. } = *command {
                if kind.is_none_or(|kind| kind == input.mode) {
                    creates.push(RoomPendingCreate {
                        room_id: record.room_id,
                        event_id: record.event_id,
                        title: input.title,
                        kind: input.mode,
                        state,
                        send_id,
                        reason,
                    });
                }
            }
        }
    }
    Ok(creates)
}

pub(crate) fn prune_expired(tx: &Connection, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM room_hub_pending WHERE rejected_until<=?1",
        [now],
    )?;
    Ok(())
}

pub(crate) fn dismiss_rejected(
    conn: &Connection,
    room: &str,
    caller: &str,
    send_id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    // Only the pending row records who wrote the entry (its caller key), creates
    // included, so the match is made on it. The request receipt is left in place
    // so that resending the original write still returns its refusal.
    let removed = conn.execute(
        "DELETE FROM room_hub_pending AS p
         WHERE p.room_id=?1 AND p.caller_key=?2 AND p.rejected=1 AND p.rejected_until>?3
           AND EXISTS (SELECT 1 FROM room_hub_request r
                       WHERE r.room_id=p.room_id AND r.event_id=p.event_id AND r.send_id=?4)",
        params![room, caller, now, send_id],
    )?;
    Ok(removed != 0)
}

impl HubWriteReply {
    pub fn local(event: &RoomEventRecord) -> Self {
        Self::committed(&event.room_id, local_event_id(&event.room_id, event.seq))
    }

    pub(crate) fn committed(room_id: &str, event_id: String) -> Self {
        Self {
            room_id: room_id.into(),
            event_id,
            state: HubWriteState::Committed,
            reason: None,
        }
    }

    pub(crate) fn sending(room_id: &str, event_id: String) -> Self {
        Self {
            room_id: room_id.into(),
            event_id,
            state: HubWriteState::Sending,
            reason: None,
        }
    }
}

pub(crate) fn local_event_id(room: &str, seq: i64) -> String {
    framed_room_effect_id("local-ev", &[room, &seq.to_string()])
}

pub(crate) fn retire_target(tx: &Connection, caller: &str, target: &str) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM room_hub_pending WHERE rejected=1 AND caller_key=?1 AND write_target=?2",
        params![caller, target],
    )?;
    Ok(())
}

const HEAD_JOIN_SQL: &str =
    "(coalesce(json_extract(room_hub_pending.payload_json,'$.payload.command.command'),'')='join'
    AND json_extract(room_hub_pending.payload_json,'$.payload.command.operator') IS NULL)";

pub(super) fn is_head_join(record: &HubRoomRecord) -> bool {
    matches!(&record.payload, HubRoomPayload::State { command }
        if matches!(command.as_ref(), HubRoomCommand::Join { operator: None, .. }))
}

pub(super) fn reject_unapplied_head_joins(
    tx: &Connection,
    room: &str,
    replay_pending: bool,
    now: i64,
) -> rusqlite::Result<()> {
    let records = tx.prepare(&format!(
        "SELECT payload_json FROM room_hub_pending WHERE room_id=?1 AND rejected=0 AND {HEAD_JOIN_SQL}
         AND NOT (?2 AND EXISTS(SELECT 1 FROM bus_outbox o WHERE o.outbox_seq=room_hub_pending.outbox_seq
                                   AND (o.stream_seq IS NOT NULL OR o.attempts>0)))"
    ))?.query_map(params![room, replay_pending], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for json in records {
        let record = serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?;
        finish(tx, &record, Some("room_repaired"), now)?;
    }
    Ok(())
}

/// A repair abandons the room's pending writes, except those whose outcome a
/// fault left unknown (publish attempted, never acknowledged). They wait for
/// the hub to be read for them: by the replay that rebuilds this computer's
/// copy, or by the read of the hub subject after a repair that keeps the copy.
pub(super) fn abandon_for_repair(
    tx: &Connection,
    room: &str,
    rebuilding: bool,
    now: i64,
) -> rusqlite::Result<()> {
    const KNOWN: &str =
        "NOT EXISTS(SELECT 1 FROM bus_outbox o WHERE o.outbox_seq=room_hub_pending.outbox_seq
         AND o.stream_seq IS NULL AND o.attempts>0 AND o.quarantined_at IS NOT NULL)";
    prune_expired(tx, now)?;
    // A rebuild can still apply a join that made it to the hub. A repair that
    // keeps the local copy cannot, even if the publish was acknowledged.
    reject_unapplied_head_joins(tx, room, rebuilding, now)?;
    tx.execute(
        &format!(
            "UPDATE room_hub_pending SET rejected=1,rejection_reason='room_repaired',rejected_until=?2
             WHERE room_id=?1 AND rejected=0 AND write_target IS NOT NULL AND {KNOWN}"
        ),
        params![room, now.saturating_add(REJECTION_RETENTION_MS)],
    )?;
    tx.execute(
        &format!("DELETE FROM room_hub_pending WHERE room_id=?1 AND rejected=0 AND {KNOWN} AND NOT {HEAD_JOIN_SQL}"),
        [room],
    )?;
    tx.execute(
        "UPDATE room_hub_request SET outcome='rejected',rejection_reason='room_repaired',finished_at=?2
         WHERE room_id=?1 AND outcome='sending' AND NOT EXISTS(SELECT 1 FROM room_hub_pending p
             WHERE p.room_id=room_hub_request.room_id AND p.event_id=room_hub_request.event_id
             AND p.rejected=0)",
        params![room, now],
    )?;
    Ok(())
}

pub(crate) fn caller_key(caller: &RoomIdentity, agent: Option<&str>) -> String {
    match agent {
        Some(agent) => framed_room_effect_id("agent", &[agent]),
        None => framed_room_effect_id("session", &[&caller.harness, &caller.session_id]),
    }
}

pub(crate) fn request(
    tx: &Connection,
    room: &str,
    caller_key: &str,
    send_id: &str,
) -> rusqlite::Result<Option<(HubWriteReply, String)>> {
    tx.query_row(
        "SELECT event_id,outcome,fingerprint,rejection_reason FROM room_hub_request WHERE room_id=?1 AND caller_key=?2 AND send_id=?3",
        params![room, caller_key, send_id],
        |row| {
            let state = match row.get::<_, String>(1)?.as_str() {
                "sending" => HubWriteState::Sending,
                "committed" => HubWriteState::Committed,
                "rejected" => HubWriteState::Rejected,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            Ok((HubWriteReply { room_id: room.into(), event_id: row.get(0)?, state, reason: row.get(3)? }, row.get(2)?))
        },
    ).optional()
}

pub(crate) fn exchanged_request(
    tx: &Connection,
    room: &str,
    caller: &str,
    id: &str,
) -> rusqlite::Result<Option<HubWriteReply>> {
    use crate::restored::accepted_before::{self, Accepted};
    match accepted_before::lookup_room(tx, room, caller, id)? {
        Some(Accepted::Exact(reply)) => serde_json::from_str(&reply)
            .map(Some)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error))),
        Some(Accepted::Unknown) => Err(rusqlite::Error::InvalidQuery),
        None => Ok(None),
    }
}

/// The request with the highest attempt among `seat` and `{seat}:{n}`.
pub(crate) fn latest_seat_request(
    conn: &Connection,
    room: &str,
    caller_key: &str,
    seat: &str,
) -> rusqlite::Result<Option<SeatRequest>> {
    // Every one of the seat's ids sorts from `seat` up to `seat;`, because ';'
    // is the character after ':', so the primary key bounds the read. Other
    // ids in that range, such as a longer seat id, don't parse and are skipped.
    let mut stmt = conn.prepare_cached(
        "SELECT send_id,outcome,fingerprint,refusal_reported_at IS NOT NULL FROM room_hub_request
         WHERE room_id=?1 AND caller_key=?2 AND send_id>=?3 AND send_id<?3||';'",
    )?;
    let rows = stmt.query_map(params![room, caller_key, seat], |row| {
        let send_id: String = row.get(0)?;
        let state = match row.get::<_, String>(1)?.as_str() {
            "sending" => HubWriteState::Sending,
            "committed" => HubWriteState::Committed,
            "rejected" => HubWriteState::Rejected,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        Ok((
            send_id,
            state,
            row.get::<_, String>(2)?,
            row.get::<_, bool>(3)?,
        ))
    })?;
    let mut latest: Option<SeatRequest> = None;
    for row in rows {
        let (send_id, state, fingerprint, refusal_reported) = row?;
        let attempt = if send_id == seat {
            Some(0)
        } else {
            send_id
                .strip_prefix(seat)
                .and_then(|rest| rest.strip_prefix(':'))
                .filter(|n| n.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|n| n.parse::<u32>().ok())
        };
        let Some(attempt) = attempt else { continue };
        if latest.as_ref().is_none_or(|known| attempt > known.attempt) {
            latest = Some(SeatRequest {
                send_id,
                attempt,
                state,
                fingerprint,
                refusal_reported,
            });
        }
    }
    Ok(latest)
}

/// Record that the member was told about this refused request. Returns false
/// when it was not a refusal or had already been reported.
pub(crate) fn report_refusal(
    conn: &Connection,
    room: &str,
    caller_key: &str,
    send_id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    Ok(conn.execute(
        "UPDATE room_hub_request SET refusal_reported_at=?4
         WHERE room_id=?1 AND caller_key=?2 AND send_id=?3 AND outcome='rejected'
           AND refusal_reported_at IS NULL",
        params![room, caller_key, send_id, now],
    )? != 0)
}

pub(crate) fn tag_visible(
    tx: &Connection,
    room: &str,
    event_id: &str,
    caller_key: &str,
    target: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE room_hub_pending SET caller_key=?3,write_target=?4 WHERE room_id=?1 AND event_id=?2",
        params![room, event_id, caller_key, target],
    )?;
    Ok(())
}

pub(crate) fn save_request(
    tx: &Connection,
    room: &str,
    event_id: &str,
    caller_key: &str,
    send_id: &str,
    fingerprint: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO room_hub_request(room_id,caller_key,send_id,event_id,fingerprint,outcome)
         VALUES (?1,?2,?3,?4,?5,'sending')",
        params![room, caller_key, send_id, event_id, fingerprint],
    )?;
    Ok(())
}

pub(crate) fn tag_post_sender(
    tx: &Connection,
    room: &str,
    event_id: &str,
    sender: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE room_hub_pending SET delayed_post_sender=?3 WHERE room_id=?1 AND event_id=?2",
        params![room, event_id, sender],
    )?;
    Ok(())
}

pub(crate) fn promote(tx: &Connection, room: &str, from: &str, to: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE room_hub_pending SET caller_key=?3 WHERE room_id=?1 AND caller_key=?2",
        params![room, from, to],
    )?;
    tx.execute(
        "UPDATE OR IGNORE room_hub_request SET caller_key=?3 WHERE room_id=?1 AND caller_key=?2",
        params![room, from, to],
    )?;
    tx.execute(
        "DELETE FROM room_hub_request WHERE room_id=?1 AND caller_key=?2",
        params![room, from],
    )?;
    Ok(())
}

pub(crate) fn reserve(
    tx: &Connection,
    room: &str,
    origin: &str,
    created_at: i64,
    payload: HubRoomPayload,
    seeding: bool,
) -> rusqlite::Result<String> {
    let (counter, event_id) = loop {
        let counter = next_live_counter(tx, created_at)?;
        let event_id = hub_room_event_id(room, origin, "l", &counter.to_string());
        // The publisher takes an id with a receipt for a message that the hub already has.
        let taken: bool = tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM room_hub_receipt WHERE room_id=?1 AND event_id=?2)",
            )?
            .query_row([room, &event_id], |row| row.get(0))?;
        if !taken {
            break (counter, event_id);
        }
    };
    let record = HubRoomRecord {
        event_id: event_id.clone(),
        room_id: room.into(),
        origin_box: origin.into(),
        created_at,
        payload,
        reseed: None,
    };
    reserve_at(tx, &record, counter, seeding)?;
    Ok(event_id)
}

/// A follow-up to a specific hub event already has a stable event ID. The
/// local counter orders its outbox row but does not choose its identity.
pub(crate) fn reserve_effect(tx: &Connection, record: &HubRoomRecord) -> rusqlite::Result<()> {
    let exists = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_hub_pending WHERE room_id=?1 AND event_id=?2)
             OR EXISTS(SELECT 1 FROM room_hub_receipt WHERE room_id=?1 AND event_id=?2)",
        params![record.room_id, record.event_id],
        |r| r.get::<_, bool>(0),
    )?;
    if !exists {
        reserve_at(tx, record, next_live_counter(tx, 0)?, false)?;
    }
    Ok(())
}

/// Post ids contain this number, and other computers ignore an id that they know. A store that was
/// put back from a backup doesn't know the numbers it gave out since, so the clock is the least
/// that a new one can be.
fn next_live_counter(tx: &Connection, now: i64) -> rusqlite::Result<i64> {
    tx.query_row(
        "UPDATE room_hub_store SET live_counter=max(live_counter+1,?1)
         WHERE live_counter<9223372036854775807 RETURNING live_counter",
        [now],
        |r| r.get(0),
    )
}

/// Count past a post that this computer wrote and now reads from the hub: a store that was put
/// back from a backup may not have given out that number yet.
pub(super) fn count_past_own(tx: &Connection, record: &HubRoomRecord) -> rusqlite::Result<()> {
    let Some(counter) = record
        .event_id
        .rsplit_once(':')
        .and_then(|(_, counter)| counter.parse::<i64>().ok())
        .filter(|counter| {
            record.event_id
                == hub_room_event_id(
                    &record.room_id,
                    &record.origin_box,
                    "l",
                    &counter.to_string(),
                )
        })
    else {
        return Ok(());
    };
    tx.prepare_cached(
        "UPDATE room_hub_store SET live_counter=?1 WHERE live_counter<?1 AND box_id=?2",
    )?
    .execute(params![counter, record.origin_box])?;
    Ok(())
}

fn reserve_at(
    tx: &Connection,
    record: &HubRoomRecord,
    counter: i64,
    seeding: bool,
) -> rusqlite::Result<()> {
    let outbox_seq = if seeding {
        None
    } else {
        Some(outbox::enqueue(tx, record)?)
    };
    let json = serde_json::to_string(&record).map_err(|_| rusqlite::Error::InvalidQuery)?;
    tx.execute(
        "INSERT INTO room_hub_pending(local_seq,room_id,event_id,payload_json,outbox_seq)
         VALUES (?1,?2,?3,?4,?5)",
        params![counter, record.room_id, record.event_id, json, outbox_seq],
    )?;
    Ok(())
}

pub(crate) fn release(tx: &Connection, room: &str) -> rusqlite::Result<()> {
    let mut stmt = tx.prepare_cached(
        "SELECT local_seq,payload_json FROM room_hub_pending WHERE room_id=?1 AND outbox_seq IS NULL AND rejected=0 ORDER BY local_seq",
    )?;
    let rows = stmt
        .query_map([room], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (local_seq, json) in rows {
        let record = serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let seq = outbox::enqueue(tx, &record)?;
        tx.execute(
            "UPDATE room_hub_pending SET outbox_seq=?2 WHERE local_seq=?1",
            params![local_seq, seq],
        )?;
    }
    Ok(())
}

// Start with this room's pending writes, not the fleet-wide retained outbox.
pub(super) const PUBLISHED_GAP_SQL: &str =
    "SELECT p.payload_json, p.delayed_post_sender FROM room_hub_pending p
     CROSS JOIN bus_outbox o ON p.outbox_seq=o.outbox_seq
     WHERE p.room_id=?1 AND p.rejected=0 AND o.published_at IS NOT NULL AND o.stream_seq>?2 AND o.stream_seq<=?3";

pub(super) fn reject_published_gap(
    tx: &Connection,
    room: &str,
    after: u64,
    through: u64,
    now: i64,
) -> rusqlite::Result<()> {
    let records = tx
        .prepare_cached(PUBLISHED_GAP_SQL)?
        .query_map(
            params![
                room,
                crate::sql_int::bind(after)?,
                crate::sql_int::bind(through)?
            ],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (json, sender) in records {
        let record = serde_json::from_str(&json).map_err(|_| rusqlite::Error::InvalidQuery)?;
        finish(tx, &record, Some("gapped"), now)?;
        if let Some(sender) = sender {
            super::notices::notice_withdrawn_post(tx, room, &record.event_id, &sender, now)?;
        }
    }
    Ok(())
}

pub(crate) fn finish(
    tx: &Connection,
    record: &HubRoomRecord,
    reason: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    prune_expired(tx, now)?;
    crate::rooms::flow_post::hub::settle_receipt(tx, record, reason)?;
    let command = match &record.payload {
        HubRoomPayload::State { command } => Some(command.as_ref()),
        _ => None,
    };
    if let (
        Some(reason),
        Some(HubRoomCommand::Join {
            agent_id: Some(agent),
            operator: None,
            ..
        }),
    ) = (reason, command)
    {
        // Only the computer with the caller's pending write delivers the notice.
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM room_hub_pending WHERE room_id=?1 AND event_id=?2 AND rejected=0)",
            params![record.room_id, record.event_id],
            |row| row.get::<_, bool>(0),
        )? {
            super::notices::notice_rejected_join(tx, &record.room_id, &record.event_id, agent, reason, now)?;
        }
    }
    let visible = match &record.payload {
        HubRoomPayload::Post { .. } => true,
        HubRoomPayload::State { command } => matches!(
            command.as_ref(),
            HubRoomCommand::Create { .. }
                | HubRoomCommand::Invite { .. }
                | HubRoomCommand::Leave { .. }
        ),
        _ => false,
    };
    if let Some(reason) = reason.filter(|_| visible) {
        tx.execute(
            "UPDATE room_hub_pending SET rejected=1,rejection_reason=?3,rejected_until=?4
             WHERE room_id=?1 AND event_id=?2 AND caller_key IS NOT NULL",
            params![
                record.room_id,
                record.event_id,
                reason,
                now.saturating_add(REJECTION_RETENTION_MS)
            ],
        )?;
    } else if reason.is_none() {
        tx.execute(
            "DELETE FROM room_hub_pending WHERE rejected=1 AND (caller_key,write_target)=(
                 SELECT caller_key,write_target FROM room_hub_pending WHERE room_id=?1 AND event_id=?2
             )",
            params![record.room_id, record.event_id],
        )?;
    }
    tx.execute(
        "DELETE FROM room_hub_pending WHERE room_id=?1 AND event_id=?2 AND rejected=0",
        params![record.room_id, record.event_id],
    )?;
    // Joins report their refusal on retry without showing up as pending posts or invitations.
    let report_reason = visible || matches!(command, Some(HubRoomCommand::Join { .. }));
    tx.execute(
        "UPDATE room_hub_request SET outcome=?3,rejection_reason=?4,finished_at=?5 WHERE room_id=?1 AND event_id=?2",
        params![record.room_id, record.event_id, if reason.is_some() { "rejected" } else { "committed" }, reason.filter(|_| report_reason), now],
    )?;
    Ok(())
}
