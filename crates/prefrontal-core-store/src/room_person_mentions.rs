//! Persistent, disposable mention facts. No transcript bodies change.

use super::*;

const CHUNK: usize = 256;

#[cfg(feature = "test-support")]
thread_local! { static LEGACY_PROBE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

#[cfg(feature = "test-support")]
pub(super) fn legacy_probe() -> bool {
    LEGACY_PROBE.with(|flag| flag.get())
}

fn names_key(names: &[String]) -> rusqlite::Result<String> {
    serde_json::to_string(names).map_err(json_err)
}

fn mentions(body: &Value, author: &RoomEventAuthor, names: &[String]) -> bool {
    author.as_member_key().as_ref() != Some(&operator_identity())
        && body
            .get("text")
            .and_then(Value::as_str)
            .is_some_and(|text| names.iter().any(|name| names_person_by_name(text, name)))
}

fn put(
    conn: &Connection,
    room_id: &str,
    seq: i64,
    key: &str,
    mentioned: bool,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO room_person_mention(room_id, seq, names_json, mentions) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(room_id, seq) DO UPDATE SET names_json=excluded.names_json, mentions=excluded.mentions",
    )?.execute(params![room_id, seq, key, mentioned])?;
    Ok(())
}

pub(super) fn record(
    conn: &Connection,
    room_id: &str,
    seq: i64,
    author: &RoomEventAuthor,
    body: &Value,
) -> rusqlite::Result<()> {
    let names = room_person_mention_names(conn, room_id)?;
    let key = names_key(&names)?;
    // A name may change and change back before a room is listed. Invalidate on
    // writes too, so posts written under the intermediate name cannot be missed.
    conn.execute(
        "DELETE FROM room_person_mention_state WHERE room_id=?1 AND names_json != ?2",
        params![room_id, key],
    )?;
    put(conn, room_id, seq, &key, mentions(body, author, &names))
}

fn ready(conn: &Connection, room_id: &str, key: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM room_person_mention_state
         WHERE room_id=?1 AND names_json=?2 AND complete=1)",
    )?
    .query_row(params![room_id, key], |row| row.get(0))
}

pub(super) fn count(
    conn: &Connection,
    room_id: &str,
    after_seq: i64,
    names: &[String],
) -> Option<i64> {
    let key = names_key(names).ok()?;
    if !ready(conn, room_id, &key).ok()? {
        return None;
    }
    conn.prepare_cached(
        "SELECT COUNT(*) FROM room_person_mention m
         WHERE m.room_id=?1 AND m.seq>?2 AND m.mentions=1
           AND EXISTS (SELECT 1 FROM room_events e
                       WHERE e.room_id=m.room_id AND e.seq=m.seq AND e.hub_state IS NULL)",
    )
    .and_then(|mut statement| statement.query_row(params![room_id, after_seq], |row| row.get(0)))
    .ok()
}

/// One bounded writer transaction. Progress survives interruption and the next
/// chunk resolves the profile again, so a concurrent rename restarts the room.
fn backfill_chunk(conn: &Connection, room_id: &str) -> rusqlite::Result<bool> {
    let tx = conn.unchecked_transaction()?;
    let names = room_person_mention_names(&tx, room_id)?;
    let key = names_key(&names)?;
    if ready(&tx, room_id, &key)? {
        return Ok(true);
    }
    let after: i64 = tx
        .query_row(
            "SELECT through_seq FROM room_person_mention_state WHERE room_id=?1 AND names_json=?2",
            params![room_id, key],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let rows = {
        let mut stmt = tx.prepare_cached(
            "SELECT e.seq, e.author_harness, e.author_session_id,
                    CASE WHEN f.names_json IS ?3 THEN NULL ELSE e.body_json END
             FROM room_events e LEFT JOIN room_person_mention f
               ON f.room_id=e.room_id AND f.seq=e.seq
             WHERE e.room_id=+?1 AND e.seq>?2 AND e.kind='post' AND e.hub_state IS NULL
             ORDER BY e.seq LIMIT +?4",
        )?;
        let rows = stmt
            .query_map(
                params![room_id, after, key, crate::sql_int::bind(CHUNK)?],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    for (seq, harness, session, body) in &rows {
        if let Some(body) = body {
            let person = operator_identity();
            let own = harness.as_deref() == Some(&person.harness)
                && session.as_deref() == Some(&person.session_id);
            let mentioned = !own
                && serde_json::from_str::<Value>(body)
                    .ok()
                    .and_then(|body| body.get("text").and_then(Value::as_str).map(str::to_owned))
                    .is_some_and(|text| names.iter().any(|name| names_person_by_name(&text, name)));
            put(&tx, room_id, *seq, &key, mentioned)?;
        }
    }
    let complete = rows.len() < CHUNK;
    let through = rows.last().map_or(after, |row| row.0);
    tx.execute(
        "INSERT INTO room_person_mention_state(room_id,names_json,through_seq,complete)
         VALUES (?1,?2,?3,?4) ON CONFLICT(room_id) DO UPDATE SET
         names_json=excluded.names_json, through_seq=excluded.through_seq, complete=excluded.complete",
        params![room_id, key, through, complete],
    )?;
    tx.commit()?;
    Ok(complete)
}

impl AlfonsoCoreStore {
    fn can_warm_person_mentions(&self) -> bool {
        #[cfg(feature = "test-support")]
        if legacy_probe() {
            return false;
        }
        // Read-only stores remain readable without persisting derived facts.
        !matches!(&self.store, crate::CoreConnection::ReadOnly(_))
    }

    pub(crate) fn warm_room_person_mentions(
        &self,
        kind: Option<RoomKind>,
    ) -> Result<(), crate::CoreStoreError> {
        if !self.can_warm_person_mentions() {
            return Ok(());
        }
        let rooms = self.with_read(|conn| {
            let key = names_key(&room_person_mention_names(conn, "")?)?;
            let mut stmt = conn.prepare_cached(
                "SELECT r.room_id FROM rooms r LEFT JOIN room_person_mention_state s ON s.room_id=r.room_id
                 WHERE ((?1 IS NULL AND r.mode!='board') OR r.mode=?1)
                   AND (s.names_json IS NOT ?2 OR s.complete!=1)",
            )?;
            let rows = stmt.query_map(params![kind.map(RoomKind::as_str), key], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })?;
        self.backfill_person_mentions(rooms)
    }

    pub(crate) fn warm_named_room_person_mentions(
        &self,
        ids: &std::collections::BTreeSet<String>,
    ) -> Result<(), crate::CoreStoreError> {
        if !self.can_warm_person_mentions() {
            return Ok(());
        }
        let rooms = self.with_read(|conn| {
            let key = names_key(&room_person_mention_names(conn, "")?)?;
            let ids = serde_json::to_string(ids).map_err(json_err)?;
            // through_seq is a backfill cursor, not a freshness test. A new
            // post stores its own mention fact even after backfill completes.
            let mut stmt = conn.prepare_cached(
                "SELECT r.room_id FROM json_each(?1) ids
                   CROSS JOIN rooms r INDEXED BY sqlite_autoindex_rooms_1 ON r.room_id=ids.value
                   LEFT JOIN room_person_mention_state s ON s.room_id=r.room_id
                  WHERE s.names_json IS NOT ?2 OR s.complete!=1",
            )?;
            let rows = stmt
                .query_map(params![ids, key], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })?;
        self.backfill_person_mentions(rooms)
    }

    fn backfill_person_mentions(&self, rooms: Vec<String>) -> Result<(), crate::CoreStoreError> {
        for room in rooms {
            while !self.with_conn(|conn| backfill_chunk(conn, &room))? {}
        }
        Ok(())
    }
}

#[cfg(feature = "test-support")]
impl AlfonsoCoreStore {
    /// Probe-only switch, scoped to the calling thread and restored on unwind.
    #[doc(hidden)]
    pub fn with_legacy_room_mentions_for_probe<T>(&self, read: impl FnOnce() -> T) -> T {
        struct Reset(bool);
        impl Drop for Reset {
            fn drop(&mut self) {
                LEGACY_PROBE.with(|flag| flag.set(self.0));
            }
        }
        let _reset = Reset(LEGACY_PROBE.with(|flag| flag.replace(true)));
        read()
    }

    /// Compare every room at zero, every member cursor and the operator cursor.
    #[doc(hidden)]
    pub fn room_mentions_probe_parity(&self) -> Result<Value, crate::CoreStoreError> {
        self.warm_room_person_mentions(None)?;
        self.warm_room_person_mentions(Some(RoomKind::Board))?;
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT room_id, 0 FROM rooms UNION SELECT room_id, ack_cursor FROM room_members
                 UNION SELECT room_id, read_seq FROM room_operator_read_position",
            )?;
            let cursors = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let names = room_person_mention_names(conn, "")?;
            let mut mismatches = Vec::new();
            for (room, cursor) in &cursors {
                let old = count_person_posts_after(conn, room, *cursor, &names, true)?;
                let new = count(conn, room, *cursor, &names);
                if new != Some(old) { mismatches.push(json!({"room":room,"cursor":cursor,"old":old,"new":new})); }
            }
            Ok(json!({"cursors_checked":cursors.len(), "all_counts_match":mismatches.is_empty(), "mismatches":mismatches}))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_mentions_match_transcript_and_invalidate_names() {
        let (store, path) = super::super::tests::presence_test_store("mention-facts");
        let owner = RoomIdentity::new("opencode", "mention-owner");
        let mut input = CreateRoomInput::meeting("Mention facts", vec![]);
        input.mode = RoomKind::Channel;
        let room = store
            .create_room_with_events(&owner, &input)
            .unwrap()
            .snapshot
            .room
            .room_id;
        store
            .cache_user_profile(
                "",
                &json!({"user":{"name":"Robin", "address_as":"Captain"}}),
            )
            .unwrap();
        let author = RoomEventAuthor::Member {
            harness: owner.harness.clone(),
            session_id: owner.session_id.clone(),
        };
        let person = operator_identity();
        let own = RoomEventAuthor::Member {
            harness: person.harness,
            session_id: person.session_id,
        };
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                for (who, text) in [
                    (&author, "@Robin before the cursor"),
                    (&author, "@Robin after the cursor"),
                    (&author, "@operator legacy"),
                    (&author, "@User legacy"),
                    (&author, "@all broadcast"),
                    (&own, "@Robin my own post"),
                    (&author, "mail@Robin @Robin_else"),
                    (&author, "@Captain hello"),
                    (&author, "@Newname hello"),
                ] {
                    append_event(
                        &tx,
                        &room,
                        RoomEventKind::Post,
                        who.clone(),
                        json!({"text": text}),
                        100,
                    )?;
                }
                // Simulate a pre-upgrade room, including more than one backfill chunk.
                tx.execute("DELETE FROM room_person_mention WHERE room_id=?1", [&room])?;
                for _ in 0..CHUNK {
                    append_event(
                        &tx,
                        &room,
                        RoomEventKind::Post,
                        author.clone(),
                        json!({"text":"ordinary post"}),
                        100,
                    )?;
                }
                tx.commit()
            })
            .unwrap();
        let compare = |expected: i64| {
            store.with_read(|conn| {
                let names = room_person_mention_names(conn, &room)?;
                let cursor: i64 = conn.query_row("SELECT MIN(seq) FROM room_events WHERE room_id=?1 AND kind='post'", [&room], |r| r.get(0))?;
                assert_eq!(count_person_posts_after(conn, &room, cursor, &names, true)?, expected);
                assert_eq!(count(conn, &room, cursor, &names), Some(expected));
                assert_eq!(mention_posts_after(conn, &room, cursor, &names), expected);
                let mut stmt = conn.prepare("EXPLAIN QUERY PLAN SELECT COUNT(*) FROM room_person_mention WHERE room_id=?1 AND seq>?2 AND mentions=1")?;
                let plan = stmt.query_map(params![room, cursor], |r| r.get::<_, String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?.join(" ");
                assert!(plan.contains("room_person_mention_count"), "{plan}");
                Ok(())
            }).unwrap();
        };
        let listed = store.list_rooms_for_user(Some(RoomKind::Channel)).unwrap();
        assert_eq!(
            listed
                .iter()
                .find(|row| row.room.room_id == room)
                .unwrap()
                .mention_count,
            5
        );
        compare(4);
        store
            .cache_user_profile("", &json!({"user":{"name":"Newname"}}))
            .unwrap();
        store
            .with_read(|conn| {
                let names = room_person_mention_names(conn, &room)?;
                assert_eq!(count(conn, &room, 0, &names), None);
                assert_eq!(mention_posts_after(conn, &room, 0, &names), 3);
                Ok(())
            })
            .unwrap();
        store.warm_room_person_mentions(None).unwrap();
        compare(3);
        // Reverting a name after writing under another one must also refresh.
        store
            .cache_user_profile("", &json!({"user":{"name":"Temporary"}}))
            .unwrap();
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                append_event(
                    &tx,
                    &room,
                    RoomEventKind::Post,
                    author.clone(),
                    json!({"text":"@Newname after rename"}),
                    101,
                )?;
                tx.commit()
            })
            .unwrap();
        store
            .cache_user_profile("", &json!({"user":{"name":"Newname"}}))
            .unwrap();
        store.warm_room_person_mentions(None).unwrap();
        compare(4);
        // A warm room's next post is counted from its write, without backfill.
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                append_event(
                    &tx,
                    &room,
                    RoomEventKind::Post,
                    author.clone(),
                    json!({"text":"@operator next"}),
                    102,
                )?;
                tx.commit()
            })
            .unwrap();
        compare(5);
        let mut conn =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        conn.authorizer(Some(|ctx: rusqlite::hooks::AuthContext<'_>| {
            if matches!(
                ctx.action,
                rusqlite::hooks::AuthAction::Read {
                    table_name: "room_events",
                    column_name: "body_json"
                }
            ) {
                rusqlite::hooks::Authorization::Deny
            } else {
                rusqlite::hooks::Authorization::Allow
            }
        }))
        .unwrap();
        let names = room_person_mention_names(&conn, &room).unwrap();
        assert_eq!(
            mention_posts_after(&conn, &room, 0, &names),
            5,
            "warm mention counts must not read transcript bodies"
        );
    }
}
