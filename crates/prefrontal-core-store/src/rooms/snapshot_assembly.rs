//! Room snapshot assembly from stored records: member presence folding plus
//! the pending-seat projection, which keeps a shared seat's Invite rsvp until
//! its holder replaces the pending address with the real session.

use super::*;

pub(super) fn snapshot_from_records(
    conn: &Connection,
    room: RoomRecord,
    members: Vec<RoomMemberRecord>,
    events: &[RoomEventRecord],
) -> rusqlite::Result<RoomSnapshot> {
    let entered_members = fold_member_presence(conn, &room.room_id, events)?
        .into_values()
        .collect();
    Ok(snapshot_from_records_with_presence(
        room,
        members,
        events,
        entered_members,
    ))
}

pub(super) fn project_pending_seats(
    members: &mut [RoomMemberRecord],
    entered: &mut Vec<RoomIdentity>,
) {
    // Keep the shared channel's implicit Enter in the log so older readers
    // assign the same sequence numbers. The seat is not joined until its
    // holder replaces the pending seat address with the real session.
    entered.retain(|identity| !identity.is_pending_seat());
    for member in members {
        if member.identity.is_pending_seat() {
            member.rsvp = RoomRsvp::Invited;
        }
    }
}

pub(super) fn snapshot_from_records_with_presence(
    room: RoomRecord,
    mut members: Vec<RoomMemberRecord>,
    events: &[RoomEventRecord],
    mut entered_members: Vec<RoomIdentity>,
) -> RoomSnapshot {
    project_pending_seats(&mut members, &mut entered_members);
    snapshot_with_stored_membership(room, members, events, entered_members)
}

pub(super) fn snapshot_with_stored_membership(
    room: RoomRecord,
    members: Vec<RoomMemberRecord>,
    events: &[RoomEventRecord],
    entered_members: Vec<RoomIdentity>,
) -> RoomSnapshot {
    let head_seq = events.last().map(|e| e.seq).unwrap_or(0);
    let kind = room.mode;
    let adjourned = room.state == RoomState::Adjourned;
    let (minutes, unserved_at_adjourn) = if adjourned {
        adjourn_projection(events)
    } else {
        (None, Vec::new())
    };
    RoomSnapshot {
        room,
        members,
        entered_members,
        head_seq,
        board: fold_board(kind, events),
        stage: if adjourned {
            None
        } else {
            fold_stage_holder(events)
        },
        lease_generation: fold_lease_generation(events),
        open_poll: fold_open_poll(events),
        raise_queue: if adjourned {
            Vec::new()
        } else {
            fold_raise_queue(events)
        },
        minutes,
        unserved_at_adjourn,
    }
}

pub(super) fn same_snapshot_identities(
    snapshot: &RoomSnapshot,
    members: &[RoomMemberRecord],
) -> bool {
    snapshot.members.len() == members.len()
        && snapshot
            .members
            .iter()
            .zip(members)
            .all(|(old, new)| old.identity == new.identity && old.agent_id == new.agent_id)
}

pub(super) fn snapshot(conn: &Connection, room_id: &str) -> rusqlite::Result<RoomSnapshot> {
    let room = require_room(conn, room_id)?;
    let members = load_members(conn, room_id)?;
    // The snapshot folds read control bodies only; see `READ_SNAPSHOT_EVENTS_SQL`.
    let events = load_read_snapshot_events(conn, room_id)?;
    snapshot_from_records(conn, room, members, &events)
}
