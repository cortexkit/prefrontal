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

    /// The events a cached snapshot is rebuilt from when `check_snapshot_tail`
    /// finds one that changes its state. The snapshot's state comes from the
    /// bodies of the events that aren't posts, so a reaction in a room with
    /// thousands of posts must not parse the text of all of them.
    pub(super) fn load_events_for_warm_rebuild(
        &self,
        conn: &Connection,
        room_id: &str,
    ) -> rusqlite::Result<Vec<RoomEventRecord>> {
        let events = load_read_snapshot_events(conn, room_id)?;
        self.count_room_event_rows_read(events.len());
        // The query hands over an empty body for a post it doesn't read.
        #[cfg(test)]
        self.room_get_room_body_json_parses.fetch_add(
            events
                .iter()
                .filter(|event| event.kind == RoomEventKind::Post && event.body != json!({}))
                .count(),
            Ordering::Relaxed,
        );
        Ok(events)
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
