//! Persistent, disposable mention facts. No transcript bodies change.

use super::*;

const CHUNK: usize = 64;
pub(crate) const WARMUP_CHUNKS: usize = 8;

const INDEXED_COUNT_SQL: &str = "SELECT COUNT(*) FROM room_person_mention m
         WHERE m.room_id=?1 AND m.seq>?2 AND m.mentions=1
           AND EXISTS (SELECT 1 FROM room_events e
                       WHERE e.room_id=m.room_id AND e.seq=m.seq AND e.hub_state IS NULL)";

const COLD_COUNT_SQL: &str = "SELECT f.mentions, CASE WHEN f.mentions IS NULL THEN e.body_json END
         FROM room_events e INDEXED BY room_events_room_kind_idx
         LEFT JOIN room_person_mention f ON f.room_id=e.room_id AND f.seq=e.seq AND f.names_json=?5
         WHERE e.room_id=?1 AND e.seq>?2 AND e.kind='post' AND e.hub_state IS NULL
           AND NOT (e.author_harness IS ?3 AND e.author_session_id IS ?4)
         ORDER BY e.seq";

const BACKFILL_SQL: &str = "SELECT e.seq, e.author_harness, e.author_session_id,
                CASE WHEN e.hub_state IS NULL AND f.names_json IS NOT ?3 THEN e.body_json END
         FROM room_events e INDEXED BY room_events_room_kind_idx
         LEFT JOIN room_person_mention f ON f.room_id=e.room_id AND f.seq=e.seq
         WHERE e.room_id=?1 AND e.seq>?2 AND e.kind='post'
         ORDER BY e.seq LIMIT ?4";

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
    conn.prepare_cached(INDEXED_COUNT_SQL)
        .and_then(|mut statement| {
            statement.query_row(params![room_id, after_seq], |row| row.get(0))
        })
        .ok()
}

/// A cold room may already have facts from appends and earlier chunks. Take
/// them only for the current names and decode just the remaining post bodies.
pub(super) fn count_cold(
    conn: &Connection,
    room_id: &str,
    after_seq: i64,
    names: &[String],
) -> rusqlite::Result<i64> {
    let person = operator_identity();
    let mut statement = conn.prepare_cached(COLD_COUNT_SQL)?;
    let mut rows = statement.query(params![
        room_id,
        after_seq,
        person.harness,
        person.session_id,
        names_key(names)?
    ])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let mentioned = if let Some(mentioned) = row.get::<_, Option<bool>>(0)? {
            mentioned
        } else {
            body_names_person(&row.get::<_, String>(1)?, names)
        };
        count += i64::from(mentioned);
    }
    Ok(count)
}

fn body_names_person(body: &str, names: &[String]) -> bool {
    serde_json::from_str::<Value>(body)
        .ok()
        .is_some_and(|body| {
            body.get("text")
                .and_then(Value::as_str)
                .is_some_and(|text| names.iter().any(|name| names_person_by_name(text, name)))
        })
}

/// One bounded writer transaction. Progress survives interruption and the next
/// chunk resolves the profile again, so a concurrent rename restarts the room.
/// Posts marked hidden by hub intake use part of the row budget too; otherwise
/// a long run of hidden posts could leave the writer scanning far past the limit.
fn backfill_chunk(conn: &Connection, room_id: &str) -> rusqlite::Result<()> {
    let tx = conn.unchecked_transaction()?;
    let names = room_person_mention_names(&tx, room_id)?;
    let key = names_key(&names)?;
    if ready(&tx, room_id, &key)? {
        return Ok(());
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
        let mut stmt = tx.prepare_cached(BACKFILL_SQL)?;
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
            let mentioned = !own && body_names_person(body, &names);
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
    Ok(())
}

impl AlfonsoCoreStore {
    fn can_warm_person_mentions(&self) -> bool {
        #[cfg(feature = "test-support")]
        if legacy_probe() {
            return false;
        }
        // Read-only stores remain readable without persisting derived facts.
        !self.is_read_only()
    }

    pub(crate) fn warm_room_person_mentions(
        &self,
        kind: Option<RoomKind>,
    ) -> Result<(), crate::CoreStoreError> {
        let mut budget = WARMUP_CHUNKS;
        self.warm_room_person_mentions_in(kind.map_or("non-board", RoomKind::as_str), &mut budget)
    }

    pub(crate) fn warm_all_room_person_mentions(
        &self,
        budget: &mut usize,
    ) -> Result<(), crate::CoreStoreError> {
        self.warm_room_person_mentions_in("all", budget)
    }

    fn warm_room_person_mentions_in(
        &self,
        scope: &'static str,
        budget: &mut usize,
    ) -> Result<(), crate::CoreStoreError> {
        if *budget == 0 || !self.can_warm_person_mentions() {
            return Ok(());
        }
        let rooms = self.with_read(|conn| {
            let key = names_key(&room_person_mention_names(conn, "")?)?;
            let mut stmt = conn.prepare_cached(
                "SELECT r.room_id FROM rooms r LEFT JOIN room_person_mention_state s ON s.room_id=r.room_id
                 WHERE (?1='all' OR (?1='non-board' AND r.mode!='board') OR r.mode=?1)
                   AND (s.names_json IS NOT ?2 OR s.complete!=1)
                 ORDER BY r.room_id",
            )?;
            let rows = stmt.query_map(params![scope, key], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })?;
        self.backfill_person_mentions(scope, rooms, budget)
    }

    pub(crate) fn warm_named_room_person_mentions(
        &self,
        ids: &std::collections::BTreeSet<String>,
        budget: &mut usize,
    ) -> Result<(), crate::CoreStoreError> {
        if *budget == 0 || !self.can_warm_person_mentions() {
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
                  WHERE s.names_json IS NOT ?2 OR s.complete!=1
                  ORDER BY r.room_id",
            )?;
            let rows = stmt
                .query_map(params![ids, key], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })?;
        self.backfill_person_mentions("named", rooms, budget)
    }

    fn backfill_person_mentions(
        &self,
        scope: &'static str,
        rooms: Vec<String>,
        budget: &mut usize,
    ) -> Result<(), crate::CoreStoreError> {
        if rooms.is_empty() {
            return Ok(());
        }
        // Rotate across eligible rooms, keeping the cursor separate for each
        // listing scope. One long transcript cannot take the whole sweep.
        let mut cursors = self
            .room_mention_warmup_after
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let start = cursors
            .get(scope)
            .map_or(0, |after| rooms.partition_point(|room| room <= after));
        let rooms = rooms[start..].iter().chain(&rooms[..start]);
        for room in rooms.take(*budget) {
            if self.is_read_only() {
                break;
            }
            cursors.insert(scope, room.clone());
            *budget -= 1;
            self.with_conn(|conn| {
                // A store check can switch the connection to read-only while we
                // wait for the writer lock.
                if self.is_read_only() {
                    return Ok(());
                }
                backfill_chunk(conn, room)
            })?;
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
        loop {
            let mut budget = WARMUP_CHUNKS;
            self.warm_all_room_person_mentions(&mut budget)?;
            if budget == WARMUP_CHUNKS {
                break;
            }
        }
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
    fn mention_transcript_queries_seek_the_room_post_range() {
        let (store, _) = super::super::tests::presence_test_store("mention-query-plans");
        store.with_read(|conn| {
            let plan = |sql, params: &[&dyn rusqlite::ToSql]| -> rusqlite::Result<String> {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let details = stmt.query_map(params, |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(details.join("\n"))
            };
            let cold = plan(COLD_COUNT_SQL, &[&"rm_example", &0, &"op", &"operator", &"[]"])?;
            let backfill = plan(BACKFILL_SQL, &[&"rm_example", &0, &"[]", &(CHUNK as i64)])?;
            for detail in [&cold, &backfill] {
                assert!(detail.contains("SEARCH e USING INDEX room_events_room_kind_idx (room_id=? AND kind=? AND seq>?)"), "{detail}");
                assert!(detail.contains("SEARCH f USING PRIMARY KEY (room_id=? AND seq=?)"), "{detail}");
                assert!(!detail.contains("TEMP B-TREE"), "{detail}");
            }
            Ok(())
        }).unwrap();
    }

    #[test]
    fn bounded_mention_warmup_rotates_through_cold_rooms() {
        let (store, _) = super::super::tests::presence_test_store("mention-warmup-budget");
        let owner = RoomIdentity::new("opencode", "mention-owner");
        let rooms: Vec<_> = (0..=WARMUP_CHUNKS)
            .map(|i| format!("rm_warm_{i:02}"))
            .collect();
        for room in &rooms {
            let mut input = CreateRoomInput::meeting(room, vec![]);
            input.mode = RoomKind::Channel;
            input.room_id = Some(room.clone());
            store.create_room(&owner, &input).unwrap();
        }
        let through = |room: &str| {
            store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT through_seq FROM room_person_mention_state WHERE room_id=?1",
                        [room],
                        |row| row.get::<_, i64>(0),
                    )
                    .optional()
                })
                .unwrap()
        };
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                for _ in 0..=2 * CHUNK {
                    append_event(
                        &tx,
                        &rooms[0],
                        RoomEventKind::Post,
                        RoomEventAuthor::member(&owner),
                        json!({"text": "@operator old"}),
                        100,
                    )?;
                }
                tx.commit()
            })
            .unwrap();
        store.warm_room_person_mentions(None).unwrap();
        let first = through(&rooms[0]).unwrap();
        assert_eq!(through(rooms.last().unwrap()), None);
        store.warm_room_person_mentions(None).unwrap();
        assert!(through(rooms.last().unwrap()).is_some());
        assert_eq!(through(&rooms[0]), Some(first + CHUNK as i64));
    }

    #[test]
    fn direct_room_lists_warm_incrementally_and_reuse_covered_posts() {
        let (store, _) = super::super::tests::presence_test_store("cold-app-mentions");
        let owner = RoomIdentity::new("opencode", "mention-owner");
        let mut input = CreateRoomInput::meeting("Cold channel", vec![]);
        input.mode = RoomKind::Channel;
        let room = store.create_room(&owner, &input).unwrap().room.room_id;
        let first = store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let mut first = None;
                for _ in 0..=CHUNK {
                    let post = append_event(
                        &tx,
                        &room,
                        RoomEventKind::Post,
                        RoomEventAuthor::member(&owner),
                        json!({"text": "@operator unread"}),
                        100,
                    )?;
                    first.get_or_insert(post.seq);
                }
                tx.execute("DELETE FROM room_person_mention WHERE room_id=?1", [&room])?;
                tx.commit()?;
                Ok(first.unwrap())
            })
            .unwrap();
        let list = || {
            let (rows, _) = store
                .list_rooms_for_app(Some(RoomKind::Channel), &operator_identity(), true)
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0.mention_count, (CHUNK + 1) as i64);
        };
        let is_complete = || {
            store
                .with_read(|conn| {
                    ready(
                        conn,
                        &room,
                        &names_key(&room_person_mention_names(conn, &room)?)?,
                    )
                })
                .unwrap()
        };
        list();
        assert!(!is_complete());
        store
            .with_conn(|conn| {
                let through: i64 = conn.query_row(
                    "SELECT through_seq FROM room_person_mention_state WHERE room_id=?1",
                    [&room],
                    |row| row.get(0),
                )?;
                assert_eq!(through, first + CHUNK as i64 - 1);
                // A covered post need not be decoded at all, even if its body is unreadable.
                conn.execute(
                    "UPDATE room_events SET body_json=x'00' WHERE room_id=?1 AND seq=?2",
                    params![room, first],
                )
            })
            .unwrap();
        list();
        assert!(is_complete());
        list();
    }

    #[test]
    fn a_cold_room_list_reports_a_failed_transcript_count() {
        let (store, path) = super::super::tests::presence_test_store("cold-mention-error");
        let mut input = CreateRoomInput::meeting("Cold channel", vec![]);
        input.mode = RoomKind::Channel;
        store
            .create_room(&RoomIdentity::new("opencode", "owner"), &input)
            .unwrap();
        let mut conn = Connection::open(path).unwrap();
        conn.authorizer(Some(|ctx: rusqlite::hooks::AuthContext<'_>| {
            if matches!(
                ctx.action,
                rusqlite::hooks::AuthAction::Read {
                    table_name: "room_events",
                    column_name: "body_json",
                }
            ) {
                rusqlite::hooks::Authorization::Deny
            } else {
                rusqlite::hooks::Authorization::Allow
            }
        }))
        .unwrap();
        let error = listing::list_rooms_for_user_in(&conn, Some(RoomKind::Channel)).unwrap_err();
        assert!(
            error.to_string().contains("room_events.body_json"),
            "{error}"
        );
    }

    #[test]
    fn upgrade_reopens_shared_and_kept_local_mention_coverage_only_once() {
        let scratch = crate::ScratchDir::new("hub-mention-upgrade");
        let path = scratch.join("store.db");
        let descriptor = crate::dev_descriptor("hub-mention-upgrade", path.to_string_lossy());
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let owner = RoomIdentity::new("opencode", "mention-owner");
        let cases = [
            ("rm_shared", "hub", false),
            ("rm_kept", "local", true),
            ("rm_local", "local", false),
        ];
        for (room, mode, kept) in cases {
            let mut input = CreateRoomInput::meeting(room, vec![]);
            input.mode = RoomKind::Channel;
            input.room_id = Some(room.to_owned());
            store.create_room(&owner, &input).unwrap();
            store
                .with_conn(|conn| {
                    let tx = conn.unchecked_transaction()?;
                    let covered = append_event(
                        &tx,
                        room,
                        RoomEventKind::Post,
                        RoomEventAuthor::member(&owner),
                        json!({"text": "@operator already covered"}),
                        100,
                    )?;
                    let names = names_key(&room_person_mention_names(&tx, room)?)?;
                    tx.execute(
                        "INSERT INTO room_person_mention_state VALUES (?1,?2,?3,1)",
                        params![room, names, covered.seq],
                    )?;
                    let newer = append_event(
                        &tx,
                        room,
                        RoomEventKind::Post,
                        RoomEventAuthor::member(&owner),
                        json!({"text": "@operator newer unread post"}),
                        101,
                    )?;
                    if mode == "hub" || kept {
                        // Earlier hub intake wrote the post without its mention fact.
                        tx.execute(
                            "DELETE FROM room_person_mention WHERE room_id=?1 AND seq=?2",
                            params![room, newer.seq],
                        )?;
                    }
                    tx.execute(
                        "UPDATE rooms SET hub_mode=?2, hub_kept_local=?3 WHERE room_id=?1",
                        params![room, mode, kept],
                    )?;
                    tx.commit()
                })
                .unwrap();
        }
        store
            .with_conn(|conn| {
                conn.execute(
            "DELETE FROM cortexkit_schema_version WHERE namespace='room_hub_mention_coverage'",
            [],
        )
            })
            .unwrap();
        drop(store);

        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let coverage = |store: &AlfonsoCoreStore, room: &str| {
            store.with_read(|conn| conn.query_row(
                "SELECT complete, s.through_seq=(SELECT MIN(seq) FROM room_person_mention f WHERE f.room_id=s.room_id)
                 FROM room_person_mention_state s WHERE s.room_id=?1", [room],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?)),
            )).unwrap()
        };
        for (room, _, _) in cases {
            assert_eq!(coverage(&store, room), (room == "rm_local", true));
        }
        let listed = store.list_rooms_for_user(Some(RoomKind::Channel)).unwrap();
        assert_eq!(listed.len(), cases.len());
        assert!(listed.iter().all(|row| row.mention_count == 2));
        drop(store);

        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        for (room, _, _) in cases {
            assert!(coverage(&store, room).0);
        }
    }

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
            store
                .with_read(|conn| {
                    let names = room_person_mention_names(conn, &room)?;
                    let cursor: i64 = conn.query_row(
                        "SELECT MIN(seq) FROM room_events WHERE room_id=?1 AND kind='post'",
                        [&room],
                        |r| r.get(0),
                    )?;
                    assert_eq!(
                        count_person_posts_after(conn, &room, cursor, &names, true)?,
                        expected
                    );
                    assert_eq!(count(conn, &room, cursor, &names), Some(expected));
                    assert_eq!(mention_posts_after(conn, &room, cursor, &names)?, expected);
                    let mut stmt =
                        conn.prepare(&format!("EXPLAIN QUERY PLAN {INDEXED_COUNT_SQL}"))?;
                    let plan = stmt
                        .query_map(params![room, cursor], |r| r.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                        .join(" ");
                    assert!(plan.contains("room_person_mention_count"), "{plan}");
                    Ok(())
                })
                .unwrap();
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
        store.warm_room_person_mentions(None).unwrap();
        compare(4);
        store
            .cache_user_profile("", &json!({"user":{"name":"Newname"}}))
            .unwrap();
        store
            .with_read(|conn| {
                let names = room_person_mention_names(conn, &room)?;
                assert_eq!(count(conn, &room, 0, &names), None);
                assert_eq!(mention_posts_after(conn, &room, 0, &names)?, 3);
                Ok(())
            })
            .unwrap();
        store.warm_room_person_mentions(None).unwrap();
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
            mention_posts_after(&conn, &room, 0, &names).unwrap(),
            5,
            "warm mention counts must not read transcript bodies"
        );
    }
}
