//! Refusals for operations that depend on the room lifecycle.

use super::*;

/// Participation gate for signals and polls. The not-yet-active meeting case
/// explains how `room_wait` advances presence instead of exposing only the
/// internal lifecycle state.
pub(super) fn ensure_room_active_for_participation(room: &RoomRecord) -> rusqlite::Result<()> {
    if room.state == RoomState::Active {
        return Ok(());
    }
    if room.mode == RoomKind::Meeting
        && matches!(room.state, RoomState::Convened | RoomState::Starting)
    {
        return errors::sql_bail_with_fact(
            RoomStoreErrorCode::InvalidState,
            format!(
                "meeting has not started (state {}): it activates when quorum enters. \
                 Park with room_wait(room_id=\"{}\") - it auto-enters you and returns \
                 when the room is active.",
                room.state.as_str(),
                room.room_id
            ),
            "room_state",
            room.state.as_str(),
        );
    }
    ensure_room_state(room, &[RoomState::Active])
}

pub(super) fn ensure_room_active_for_post(room: &RoomRecord) -> rusqlite::Result<()> {
    match room.state {
        RoomState::Active => Ok(()),
        RoomState::Convened => errors::sql_bail_with_fact(
            RoomStoreErrorCode::InvalidState,
            format!(
                "meeting has not started (state convened); it starts when every invitee has \
                 answered and accepted members meet quorum, or at start deadline {}. Park with \
                 room_wait(room_id=\"{}\") until it becomes active, then post",
                room.start_deadline_at, room.room_id
            ),
            "room_state",
            room.state.as_str(),
        ),
        RoomState::Starting => errors::sql_bail_with_fact(
            RoomStoreErrorCode::InvalidState,
            format!(
                "meeting has not started (state starting); it is waiting for entry quorum until \
                 {}. Park with room_wait(room_id=\"{}\") until it becomes active, then post",
                room.starting_at
                    .unwrap_or(room.state_changed_at)
                    .saturating_add(room.entry_grace_ms),
                room.room_id
            ),
            "room_state",
            room.state.as_str(),
        ),
        RoomState::Adjourned => sql_bail(
            RoomStoreErrorCode::Terminal,
            format!(
                "{} is adjourned; create a new {} to continue posting",
                room.mode.as_str(),
                room.mode.as_str()
            ),
        ),
        RoomState::Cancelled => sql_bail(
            RoomStoreErrorCode::Terminal,
            format!(
                "{} is cancelled; create a new {} to continue posting",
                room.mode.as_str(),
                room.mode.as_str()
            ),
        ),
    }
}

pub(super) fn ensure_room_state(room: &RoomRecord, allowed: &[RoomState]) -> rusqlite::Result<()> {
    if allowed.contains(&room.state) {
        Ok(())
    } else if room.state.is_terminal() {
        ensure_not_terminal(room)
    } else {
        errors::sql_bail_with_fact(
            RoomStoreErrorCode::InvalidState,
            format!(
                "room is {}, expected one of {:?}",
                room.state.as_str(),
                allowed
            ),
            "room_state",
            room.state.as_str(),
        )
    }
}
