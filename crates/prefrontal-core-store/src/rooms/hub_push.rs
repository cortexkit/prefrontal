//! The person's room-mention push outbox.
//!
//! An intent row is written in the same transaction that commits a post naming
//! the person, or a meeting stage grant to the person, so no commit path can
//! skip the push and a crash between the commit and the send loses nothing. The
//! module's push loop drains the rows; reading a room never writes one.
//!
//! Local rooms write the intent when the post is appended. A shared room's
//! posts are written by the hub apply path instead, and only on the computer
//! that wrote the post, so one phone gets one push for a post every computer
//! applies, and the computer that must send it is running. An older version sends
//! it from the computer that created the room; both pushes carry the same id, so
//! the phone shows one. The row is keyed by room and sequence, so a repeated
//! commit or a hub re-delivery can never queue a second push for the same post.

use super::*;

const MAX_AGE_MS: i64 = 60 * 60 * 1000;
const MIN_RETRY_MS: i64 = 30 * 1000;
const MAX_RETRY_MS: i64 = 5 * 60 * 1000;

/// Queue the pushes for events that a hub record of `writer` appended, only on
/// that computer. They age from when they were written: after a time offline the
/// record can come back from the hub much later.
pub(super) fn record(
    tx: &Connection,
    room: &str,
    first: i64,
    last: i64,
    writer: &str,
) -> rusqlite::Result<()> {
    let wrote: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM room_hub_store WHERE singleton=1 AND box_id=?1)",
        [writer],
        |row| row.get(0),
    )?;
    if !wrote {
        return Ok(());
    }
    let mut stmt = tx.prepare_cached(
        "SELECT * FROM room_events WHERE room_id=?1 AND seq BETWEEN ?2 AND ?3
        AND kind IN ('post','stage_grant') AND hub_state IS NULL ORDER BY seq",
    )?;
    let events = stmt
        .query_map(params![room, first, last], room_event_decoder(tx, room)?)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if events.is_empty() {
        return Ok(());
    }
    let person = room_person_mention_names(tx, room)?;
    for event in events {
        if pushes_person(tx, room, event.seq, event.kind, &event.author, &event.body)? {
            insert(tx, room, &event, &person, event.created_at)?;
        }
    }
    Ok(())
}

/// Queue the push for the event `append_event` just wrote at `seq`, in the
/// transaction that commits it, so every path that appends a post (wire,
/// agent tool, codemode, flow, room driver) pushes once. The caller has
/// already checked `pushes_person`.
pub(super) fn record_committed(tx: &Connection, room: &str, seq: i64) -> rusqlite::Result<()> {
    let event = tx
        .prepare_cached("SELECT * FROM room_events WHERE room_id=?1 AND seq=?2")?
        .query_row(params![room, seq], room_event_decoder(tx, room)?)?;
    let person = room_person_mention_names(tx, room)?;
    insert(tx, room, &event, &person, now_ms())
}

/// Whether the event at `seq` pushes to the person: a post by someone else
/// that writes one of the person's `@`-names, or a stage grant to the person.
/// The names are the session id, `User`, and the profile's `address_as` and
/// `name`. They include the person's display name as a room member too,
/// because rooms always show the person under `address_as`, else `name`, else
/// `User` (`room_person_display_name`), whatever name their seat was stored with.
pub(super) fn pushes_person(
    tx: &Connection,
    room: &str,
    seq: i64,
    kind: RoomEventKind,
    author: &RoomEventAuthor,
    body: &Value,
) -> rusqlite::Result<bool> {
    let person = operator_identity();
    match kind {
        RoomEventKind::Post => {
            let Some(text) = body["text"].as_str() else {
                return Ok(false);
            };
            if author.as_member_key().as_ref() == Some(&person) {
                return Ok(false);
            }
            // A local post's mention index row was written with these names a
            // moment ago; a hub copy has none, so match them here.
            let indexed: Option<bool> = tx
                .query_row(
                    "SELECT mentions FROM room_person_mention WHERE room_id=?1 AND seq=?2",
                    params![room, seq],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(match indexed {
                Some(mentions) => mentions,
                None => room_person_mention_names(tx, room)?
                    .iter()
                    .any(|name| names_person_by_name(text, name)),
            })
        }
        RoomEventKind::StageGrant => Ok(body["target"]["harness"].as_str()
            == Some(person.harness.as_str())
            && body["target"]["sessionId"].as_str() == Some(person.session_id.as_str())),
        _ => Ok(false),
    }
}

/// The payload is the room reply shape the module's mention planner reads:
/// the room, its members, the one event, and the person's names at commit.
fn insert(
    tx: &Connection,
    room: &str,
    event: &RoomEventRecord,
    person: &[String],
    enqueued_at: i64,
) -> rusqlite::Result<()> {
    let room_record = require_room(tx, room)?;
    let members = load_members(tx, room)?;
    let payload = json!({"snapshot": {"room": room_record, "members": members}, "events": [event], "personNames": person});
    tx.execute(
        "INSERT INTO room_hub_push_intent(room_id,seq,payload_json,enqueued_at) VALUES (?1,?2,?3,?4)
         ON CONFLICT(room_id,seq) DO NOTHING",
        params![room, event.seq, payload.to_string(), enqueued_at],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    #[cfg(any(test, feature = "test-support"))]
    pub fn hub_room_push_intents(
        &self,
        limit: u32,
    ) -> Result<Vec<(String, i64, Value)>, crate::CoreStoreError> {
        Ok(self
            .hub_room_push_intents_due(limit, i64::MAX)?
            .into_iter()
            .map(|(room, seq, payload, _)| (room, seq, payload))
            .collect())
    }

    /// Intents due for an attempt or expiry. A shared room's are drained only by the
    /// computer that this store joined the hub as.
    pub fn hub_room_push_intents_due(
        &self,
        limit: u32,
        now: i64,
    ) -> Result<Vec<(String, i64, Value, i64)>, crate::CoreStoreError> {
        let local_box = match self.local_machine_id_source() {
            crate::agent_registry::LocalMachineIdSource::Daemon(local_box) => Some(local_box),
            _ => None,
        };
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT p.room_id,p.seq,p.payload_json,p.enqueued_at FROM room_hub_push_intent p
                 JOIN rooms r USING(room_id)
                 WHERE p.retry_at<=?3 AND (r.hub_mode='local'
                    OR EXISTS(SELECT 1 FROM room_hub_store h
                        WHERE h.singleton=1 AND h.box_id=+?1))
                 ORDER BY p.room_id,p.seq LIMIT +?2",
            )?;
            let rows = stmt
                .query_map(params![local_box, limit, now], |row| {
                    let payload = serde_json::from_str(&row.get::<_, String>(2)?).map_err(|e| {
                        rusqlite::Error::FromSqlConversionFailure(
                            2,
                            rusqlite::types::Type::Text,
                            Box::new(e),
                        )
                    })?;
                    let enqueued_at: i64 = row.get(3)?;
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        payload,
                        enqueued_at.saturating_add(MAX_AGE_MS),
                    ))
                })?
                .collect();
            rows
        })
    }

    pub fn hub_room_retry_push(
        &self,
        room: &str,
        seq: i64,
        now: i64,
    ) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| {
            // Make the row due at its expiry even when the next retry would be later.
            conn.execute(
                "UPDATE room_hub_push_intent
                 SET retry_delay=min(max(retry_delay*2,?4),?5),
                     retry_at=min(?3 + min(max(retry_delay*2,?4),?5), enqueued_at + ?6)
                 WHERE room_id=?1 AND seq=?2",
                params![room, seq, now, MIN_RETRY_MS, MAX_RETRY_MS, MAX_AGE_MS],
            )?;
            Ok(())
        })
    }

    pub fn hub_room_finish_push(&self, room: &str, seq: i64) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM room_hub_push_intent WHERE room_id=?1 AND seq=?2",
                params![room, seq],
            )?;
            Ok(())
        })
    }

    /// Whether the invitation to speak at `seq` is over: the person gave the floor
    /// back, someone else got it, or the meeting ended.
    pub fn room_floor_invitation_is_over(
        &self,
        room: &str,
        seq: i64,
    ) -> Result<bool, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM room_events WHERE room_id=?1 AND seq>?2
                    AND kind IN ('stage_grant','stage_release','adjourn','cancelled')
                    AND hub_state IS NULL)",
                params![room, seq],
                |row| row.get(0),
            )
        })
    }

    /// The sequence the person has read a room through: the position
    /// `rooms.mark_read` moves, shared by the phone and the desktop app, and
    /// which the person's own posts also advance. Zero when nothing is read.
    pub fn room_person_read_seq(&self, room: &str) -> Result<i64, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT coalesce((SELECT read_seq FROM room_operator_read_position WHERE room_id=?1),0)",
                [room],
                |row| row.get(0),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Appending a post that names the person queues exactly its push, in
    /// the same commit, and that commit wakes the push loop's change watch.
    /// Other posts, and the person's own, queue nothing.
    #[test]
    fn a_local_mention_queues_one_push_with_the_commit_and_wakes_the_push_loop() {
        let (store, _path) = super::super::tests::presence_test_store("local-mention-intent");
        let owner = RoomIdentity::new("opencode", "mention-owner");
        let mut input = CreateRoomInput::meeting("Mention intents", vec![]);
        input.mode = RoomKind::Channel;
        let room = store
            .create_room_with_events(&owner, &input)
            .unwrap()
            .snapshot
            .room
            .room_id;
        let watch = store.change_feed().subscribe(Some(
            crate::room_hub::RoomHubPass::PushRecovery.input_tables(),
        ));
        watch.take();
        let author = RoomEventAuthor::member(&owner);
        let own = RoomEventAuthor::member(&operator_identity());
        let named = store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let mut named = 0;
                for (who, text) in [
                    (&author, "no name here"),
                    (&author, "@User the notice is out"),
                    (&own, "@User my own note"),
                ] {
                    let event = append_event(
                        &tx,
                        &room,
                        RoomEventKind::Post,
                        who.clone(),
                        json!({"text": text}),
                        100,
                    )?;
                    if text.starts_with("@User the") {
                        named = event.seq;
                    }
                }
                tx.commit()?;
                Ok(named)
            })
            .unwrap();
        assert!(watch.take().is_some(), "the commit must wake the push loop");
        let queued = store.hub_room_push_intents(32).unwrap();
        assert_eq!(queued.len(), 1, "{queued:?}");
        assert_eq!((queued[0].0.as_str(), queued[0].1), (room.as_str(), named));
        assert_eq!(
            queued[0].2["events"][0]["body"]["text"],
            "@User the notice is out"
        );
    }
}
