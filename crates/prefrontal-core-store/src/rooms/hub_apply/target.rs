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
        return Ok(Target::At(seq));
    };
    let here: Option<i64> = conn
        .prepare_cached("SELECT seq FROM room_events WHERE room_id=?1 AND event_id=?2")?
        .query_row(params![record.room_id, id], |row| row.get(0))
        .optional()?;
    Ok(here.map_or(Target::Unknown, |seq| Target::At(Some(seq))))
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
