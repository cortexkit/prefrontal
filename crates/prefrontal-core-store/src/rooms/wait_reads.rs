use super::*;

pub struct RoomWaitPost {
    pub event: RoomEventRecord,
    pub author_agent_id: Option<String>,
}

pub struct RoomWaitPage {
    pub read: RoomRead,
    pub more_posts: bool,
    pub hub_copy: bool,
}

impl std::borrow::Borrow<RoomEventRecord> for RoomWaitPost {
    fn borrow(&self) -> &RoomEventRecord {
        &self.event
    }
}

impl AlfonsoCoreStore {
    pub(super) fn read_room_page(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        load: impl Fn(&Connection) -> rusqlite::Result<Vec<RoomEventRecord>>,
    ) -> Result<RoomRead, RoomStoreError> {
        self.read_room_page_with(room_id, caller, true, |conn| Ok((load(conn)?, ())))
            .map(|(read, ())| read)
    }

    fn read_room_page_with<T>(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        advance_served: bool,
        load: impl Fn(&Connection) -> rusqlite::Result<(Vec<RoomEventRecord>, T)>,
    ) -> Result<(RoomRead, T), RoomStoreError> {
        loop {
            // Decode the requested transcript and fold a cold snapshot on a reader.
            // A concurrent append or membership change retries preparation rather
            // than making an unbounded history read while holding the writer.
            let (prepared_head, prepared_ack, prepared_served, mut snapshot, events, extra) = self
                .with_read(|conn| {
                    let room = require_room(conn, room_id)?;
                    let member = require_member(conn, room_id, caller)?;
                    let members = load_members(conn, room_id)?;
                    let head = head_seq(conn, room_id)?;
                    let cached = if room.state.is_terminal() {
                        self.evict_cached_room_snapshot(room_id);
                        None
                    } else {
                        self.cached_room_snapshot(room_id, head)
                            .filter(|(cached_head, snapshot)| {
                                *cached_head == head
                                    && same_snapshot_identities(snapshot, &members)
                                    && snapshot.room.mode == room.mode
                                    && snapshot.room.state == room.state
                            })
                            .map(|(_, snapshot)| snapshot)
                    };
                    let snapshot = match cached {
                        Some(mut snapshot) => {
                            snapshot.room = room;
                            snapshot.members = members;
                            snapshot
                        }
                        None => snapshot_from_records(
                            conn,
                            room,
                            members,
                            &self.load_events_for_read_snapshot(conn, room_id)?,
                        )?,
                    };
                    let (events, extra) = load(conn)?;
                    Ok((
                        head,
                        member.ack_cursor,
                        member.served_seq,
                        snapshot,
                        events,
                        extra,
                    ))
                })
                .map_err(err)?;
            if !advance_served {
                return Ok((
                    RoomRead {
                        snapshot,
                        events,
                        served_seq: prepared_served,
                    },
                    extra,
                ));
            }
            #[cfg(test)]
            read_window_tests::after_prepare();
            let read = self.with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                let room = require_room(&tx, room_id)?;
                let member = require_member(&tx, room_id, caller)?;
                let members = load_members(&tx, room_id)?;
                if head_seq(&tx, room_id)? != prepared_head
                    || member.ack_cursor != prepared_ack
                    || !same_snapshot_identities(&snapshot, &members)
                    || room.mode != snapshot.room.mode
                    || room.state != snapshot.room.state
                {
                    return Ok(None);
                }
                // Serving bytes is member-local bookkeeping, not a room transition.
                // Never advance to the caller's cursor without returning that event.
                if let Some(last) = events.last() {
                    tx.execute(
                        "UPDATE room_members SET served_seq = MAX(served_seq, ?3), updated_at = ?4 WHERE room_id = ?1 AND member_key = ?2",
                        params![room_id, stored_seat_key(&tx, &member)?, last.seq, now_ms()],
                    )?;
                }
                let member = require_member(&tx, room_id, caller)?;
                snapshot.room = room;
                snapshot.members = load_members(&tx, room_id)?;
                if !snapshot.room.state.is_terminal() {
                    self.cache_room_snapshot(room_id, prepared_head, &snapshot);
                }
                tx.commit()?;
                Ok(Some(RoomRead { snapshot, events, served_seq: member.served_seq }))
            }).map_err(err)?;
            if let Some(read) = read {
                return Ok((read, extra));
            }
        }
    }

    /// Serve visible posts at or after `from_seq` and report the visible head
    /// from the same snapshot as the post page.
    pub fn read_room_wait_page(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        from_seq: i64,
        limit: usize,
    ) -> Result<RoomWaitPage, RoomStoreError> {
        self.room_wait_page(room_id, caller, from_seq, limit, true)
    }

    /// Read a continuation of a previously rendered post without advancing
    /// the member's served cursor or acknowledging any part of the post.
    pub fn peek_room_wait_page(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        from_seq: i64,
    ) -> Result<RoomWaitPage, RoomStoreError> {
        self.room_wait_page(room_id, caller, from_seq, 1, false)
    }

    fn room_wait_page(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        from_seq: i64,
        limit: usize,
        advance_served: bool,
    ) -> Result<RoomWaitPage, RoomStoreError> {
        let limit = limit.clamp(1, DEFAULT_READ_LIMIT as usize);
        let (mut read, (head, more_posts, hub_copy)) =
            self.read_room_page_with(room_id, caller, advance_served, |conn| {
                let head = conn.query_row(
                    "SELECT COALESCE(MAX(seq), 0) FROM room_events
                     WHERE room_id = ?1 AND hub_state IS NULL",
                    [room_id],
                    |row| row.get::<_, i64>(0),
                )?;
                let mut stmt = conn.prepare_cached(
                    "SELECT * FROM room_events WHERE room_id = +?1 AND seq >= ?2
                       AND kind = 'post' AND hub_state IS NULL ORDER BY seq ASC LIMIT +?3",
                )?;
                let mut events = stmt
                    .query_map(
                        params![room_id, from_seq, (limit + 1) as i64],
                        room_event_decoder(conn, room_id)?,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let more_posts = events.len() > limit;
                events.truncate(limit);
                let hub_copy = hub_writes::hub_write_mode(conn, room_id)?.is_some();
                Ok((events, (head, more_posts, hub_copy)))
            })?;
        // The fold/cache may include hidden hub records. A transcript page
        // reports the newest visible event, not the physical end of the log.
        read.snapshot.head_seq = head;
        Ok(RoomWaitPage {
            read,
            more_posts,
            hub_copy,
        })
    }

    /// Serve the newest visible event window and advance the member's served
    /// cursor through its last event. The returned events are in seq order.
    pub fn read_room_wait_tail(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        limit: usize,
    ) -> Result<RoomRead, RoomStoreError> {
        self.read_room_page(room_id, caller, |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT * FROM room_events WHERE room_id = +?1 AND hub_state IS NULL
                 ORDER BY seq DESC LIMIT +?2",
            )?;
            let mut events = stmt
                .query_map(
                    params![room_id, limit.clamp(1, DEFAULT_READ_LIMIT as usize) as i64],
                    room_event_decoder(conn, room_id)?,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            events.reverse();
            Ok(events)
        })
    }

    /// Scan a bounded batch of unread posts, newest first. When requested,
    /// resolve their author-agent IDs without opening another reader.
    pub fn room_wait_post_page(
        &self,
        room_id: &str,
        after_seq: i64,
        through_seq: i64,
        limit: usize,
        resolve_authors: bool,
    ) -> Result<Vec<RoomWaitPost>, RoomStoreError> {
        self.with_read(|conn| {
            let author = if resolve_authors {
                crate::room_residence_identity::event_author_agent_sql("e")
            } else {
                "NULL".to_owned()
            };
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT e.*, {author} AS resolved_author_agent_id FROM room_events e
                 WHERE e.room_id = +?1 AND e.seq > ?2 AND e.seq <= ?3
                   AND e.kind = 'post' AND e.hub_state IS NULL ORDER BY e.seq DESC LIMIT +?4"
            ))?;
            let mut decode = room_event_decoder(conn, room_id)?;
            let rows = stmt.query_map(
                params![
                    room_id,
                    after_seq,
                    through_seq,
                    limit.clamp(1, DEFAULT_READ_LIMIT as usize) as i64
                ],
                |row| {
                    Ok(RoomWaitPost {
                        event: decode(row)?,
                        author_agent_id: row.get("resolved_author_agent_id")?,
                    })
                },
            )?;
            rows.collect()
        })
        .map_err(err)
    }

    /// Count visible posts without loading their bodies or counting non-post
    /// events and sequence gaps. Optionally exclude posts shown in the reply.
    pub fn room_wait_post_stats(
        &self,
        room_id: &str,
        after_seq: i64,
        through_seq: i64,
        shown_seqs: &[i64],
    ) -> Result<Option<(i64, i64, i64)>, RoomStoreError> {
        if after_seq >= through_seq {
            return Ok(None);
        }
        let shown = serde_json::to_string(shown_seqs).map_err(err)?;
        self.with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*), MIN(seq), MAX(seq) FROM room_events
                 WHERE room_id = ?1 AND seq > ?2 AND seq <= ?3 AND kind = 'post'
                 AND hub_state IS NULL AND seq NOT IN (SELECT value FROM json_each(?4))",
                params![room_id, after_seq, through_seq, shown],
                |row| match row.get::<_, i64>(0)? {
                    0 => Ok(None),
                    count => Ok(Some((count, row.get(1)?, row.get(2)?))),
                },
            )
        })
        .map_err(err)
    }
}
