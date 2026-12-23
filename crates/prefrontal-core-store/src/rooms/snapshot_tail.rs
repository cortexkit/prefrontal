use super::*;

impl AlfonsoCoreStore {
    /// Return whether the visible suffix leaves the snapshot's derived state unchanged,
    /// and the last sequence the snapshot would include from that suffix.
    pub(super) fn check_snapshot_tail(
        &self,
        conn: &Connection,
        room_id: &str,
        after_seq: i64,
    ) -> rusqlite::Result<(bool, Option<i64>)> {
        let mut stmt = conn.prepare_cached(
            "SELECT seq, kind FROM room_events
             WHERE room_id = ?1 AND seq > ?2 AND hub_state IS NULL ORDER BY seq ASC",
        )?;
        let mut rows = stmt.query(params![room_id, after_seq])?;
        let mut neutral = true;
        let mut last_seq = None;
        let mut count = 0;
        while let Some(row) = rows.next()? {
            last_seq = Some(row.get(0)?);
            neutral &= is_fold_neutral(parse_event_kind(row.get_ref(1)?.as_str()?)?);
            count += 1;
        }
        self.count_room_event_rows_read(count);
        Ok((neutral, last_seq))
    }
}

fn is_fold_neutral(kind: RoomEventKind) -> bool {
    match kind {
        // These events advance the transcript without changing the state derived from it.
        RoomEventKind::Invite
        | RoomEventKind::Rsvp
        | RoomEventKind::Joined
        | RoomEventKind::Post
        | RoomEventKind::AgendaAdvance
        | RoomEventKind::Starting
        | RoomEventKind::Minutes
        | RoomEventKind::BlockPost
        | RoomEventKind::SeatFailed => true,
        // Presence needs durable member keys, reactions need the preceding post or
        // control event, and adjournment needs the pre-adjourn raise queue. The
        // snapshot doesn't keep all these inputs, so rebuild from the history.
        RoomEventKind::Enter
        | RoomEventKind::Leave
        | RoomEventKind::Signal
        | RoomEventKind::MeetingStarted
        | RoomEventKind::StageGrant
        | RoomEventKind::StageRelease
        | RoomEventKind::PollOpen
        | RoomEventKind::PollVote
        | RoomEventKind::PollClose
        | RoomEventKind::Adjourn
        | RoomEventKind::Cancelled => false,
    }
}
