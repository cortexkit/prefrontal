//! The message that a shared record answers, reacts to or marks as read.
//!
//! Each computer numbers a room's events itself, so one message can have
//! different numbers on two computers. A record therefore names its target by
//! event id beside the number, and each computer uses the number that the
//! message has in its own copy.

use super::*;

pub(super) enum Target {
    /// The target's number here, or none when the record has no target.
    At(Option<i64>),
    /// This computer doesn't have the event. The number in the record names
    /// another message here, or none, so it must not be used instead.
    Unknown,
}

impl Target {
    pub(super) fn seq(&self) -> Option<i64> {
        match self {
            Self::At(seq) => *seq,
            Self::Unknown => None,
        }
    }
}

/// The event id that goes into a new record beside its target's number here.
pub(in crate::rooms) fn event_id(
    conn: &Connection,
    room_id: &str,
    seq: Option<i64>,
) -> rusqlite::Result<Option<String>> {
    let Some(seq) = seq else { return Ok(None) };
    let id: Option<Option<String>> = conn
        .prepare_cached("SELECT event_id FROM room_events WHERE room_id=?1 AND seq=?2")?
        .query_row(params![room_id, seq], |row| row.get(0))
        .optional()?;
    Ok(id.flatten())
}

/// The target as the record's author wrote it: its number there and its id.
fn sent(record: &HubRoomRecord) -> (Option<i64>, Option<&str>) {
    match &record.payload {
        HubRoomPayload::Post {
            input,
            reply_event_id,
            ..
        } => (input.reply_to_seq, reply_event_id.as_deref()),
        HubRoomPayload::Read { n, event_id } => (Some(*n), event_id.as_deref()),
        HubRoomPayload::State { command } => match command.as_ref() {
            HubRoomCommand::Signal {
                input, event_id, ..
            } => (input.seq, event_id.as_deref()),
            _ => (None, None),
        },
        HubRoomPayload::History { .. } => (None, None),
    }
}

pub(super) fn resolve(conn: &Connection, record: &HubRoomRecord) -> rusqlite::Result<Target> {
    let (seq, id) = sent(record);
    // Builds before event ids were added send only the number.
    let Some(id) = id else {
        return Ok(match &record.payload {
            HubRoomPayload::Read { n, .. } if counts_differ(conn, &record.room_id, *n)? => {
                Target::Unknown
            }
            _ => Target::At(seq),
        });
    };
    let here: Option<i64> = conn
        .prepare_cached("SELECT seq FROM room_events WHERE room_id=?1 AND event_id=?2")?
        .query_row(params![record.room_id, id], |row| row.get(0))
        .optional()?;
    Ok(here.map_or(Target::Unknown, |seq| Target::At(Some(seq))))
}

/// Whether this computer knows that the record's author numbers the room
/// differently, so that a read mark at the author's number `n` could take a
/// message here as read that nobody has seen. It knows by an earlier record, or
/// because it has no event `n`: the author had it when the mark was written, and
/// the hub delivers every event before the mark.
fn counts_differ(conn: &Connection, room_id: &str, n: i64) -> rusqlite::Result<bool> {
    let noted: Option<bool> = conn
        .prepare_cached("SELECT numbering_json IS NOT NULL FROM room_hub_subject WHERE room_id=?1")?
        .query_row([room_id], |row| row.get(0))
        .optional()?;
    Ok(noted.unwrap_or(false) || n > head_seq(conn, room_id)?)
}

/// Give a queued record of this computer the event id of its target, if an older
/// build queued it with the number only. The number still names the same event
/// here unless this computer's copy of the room was ever rebuilt, and then the
/// record stays as it is.
pub(crate) fn name_queued_target(
    conn: &Connection,
    record: &mut HubRoomRecord,
) -> rusqlite::Result<()> {
    let room_id = record.room_id.as_str();
    if record.reseed.is_some() || !matches!(sent(record), (Some(_), None)) {
        return Ok(());
    }
    let rebuilt: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM room_hub_repair WHERE room_id=?1)")?
        .query_row([room_id], |row| row.get(0))?;
    if rebuilt {
        return Ok(());
    }
    let id = event_id(conn, room_id, sent(record).0)?;
    match &mut record.payload {
        HubRoomPayload::Post { reply_event_id, .. } => *reply_event_id = id,
        HubRoomPayload::Read { event_id, .. } => *event_id = id,
        HubRoomPayload::State { command } => {
            if let HubRoomCommand::Signal { event_id, .. } = command.as_mut() {
                *event_id = id;
            }
        }
        HubRoomPayload::History { .. } => {}
    }
    Ok(())
}

/// Remember that the record's author numbers the room differently, so that
/// `diagnostics.findings` can report it. A rebuild replays records from before
/// it, whose numbers say nothing about the copy it makes.
pub(super) fn note_difference(
    tx: &Connection,
    record: &HubRoomRecord,
    target: &Target,
    hub_seq: u64,
) -> rusqlite::Result<()> {
    let ((Some(there), Some(_)), Target::At(Some(here))) = (sent(record), target) else {
        return Ok(());
    };
    let difference = here - there;
    if difference == 0 || crate::room_hub::repair::active(tx, &record.room_id)? {
        return Ok(());
    }
    crate::room_hub::numbering::note(tx, &record.room_id, hub_seq, difference)
}
