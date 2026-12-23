use super::*;
use std::path::PathBuf;

fn fixture(mode: RoomKind) -> (AlfonsoCoreStore, PathBuf, RoomIdentity) {
    let (store, path) = tests::presence_test_store("room-snapshot-suffix");
    let chair = RoomIdentity::new("opencode", "ses_snapshot_chair");
    let mut create = CreateRoomInput::meeting("snapshot suffix", Vec::new());
    create.room_id = Some("rm_snapshot_suffix".into());
    create.now = Some(1_000);
    create.min_quorum = Some(1);
    crate::bus_outbox::set_test_thread_room_caller(&chair);
    store.create_room(&chair, &create).unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE rooms SET mode = ?1, state = 'active' WHERE room_id = ?2",
                params![mode.as_str(), "rm_snapshot_suffix"],
            )?;
            Ok(())
        })
        .unwrap();
    store.evict_cached_room_snapshot("rm_snapshot_suffix");
    (store, path, chair)
}

fn append(
    store: &AlfonsoCoreStore,
    kind: RoomEventKind,
    author: &RoomIdentity,
    body: Value,
) -> i64 {
    store
        .with_conn(|conn| {
            let seq = next_seq(conn, "rm_snapshot_suffix")?;
            conn.execute(
                "INSERT INTO room_events
                 (room_id, seq, kind, author_kind, author_harness, author_session_id, body_json, created_at)
                 VALUES (?1, ?2, ?3, 'member', ?4, ?5, ?6, ?7)",
                params![
                    "rm_snapshot_suffix",
                    seq,
                    kind.as_str(),
                    author.harness,
                    author.session_id,
                    body.to_string(),
                    1_000 + seq
                ],
            )?;
            conn.execute(
                "UPDATE rooms SET updated_at = ?1 WHERE room_id = ?2",
                params![1_000 + seq, "rm_snapshot_suffix"],
            )?;
            Ok(seq)
        })
        .unwrap()
}

// JSON object keys cannot represent RoomIdentity. Serialize the two identity-keyed
// maps as ordered entry arrays beside the otherwise unchanged snapshot, retaining
// every field and key for the byte-for-byte comparison.
fn snapshot_bytes(snapshot: &RoomSnapshot) -> Vec<u8> {
    let mut snapshot = snapshot.clone();
    let board: Vec<_> = std::mem::take(&mut snapshot.board).into_iter().collect();
    let votes = snapshot.open_poll.as_mut().map(|poll| {
        std::mem::take(&mut poll.votes)
            .into_iter()
            .collect::<Vec<_>>()
    });
    serde_json::to_vec(&(snapshot, board, votes)).unwrap()
}

fn assert_full_equivalence(store: &AlfonsoCoreStore, actual: &RoomSnapshot) {
    let full = store
        .with_read(|conn| snapshot(conn, "rm_snapshot_suffix"))
        .unwrap();
    assert_eq!(actual, &full);
    assert_eq!(snapshot_bytes(actual), snapshot_bytes(&full));
}

#[test]
fn get_room_incremental_snapshot_matches_full_fold_for_every_event_kind() {
    for mode in [RoomKind::Meeting, RoomKind::Channel] {
        let (store, path, chair) = fixture(mode);
        let target = target_json(&chair);
        // Exercise all twenty event kinds, each signal subtype, poll replacement,
        // stage generations, and board revisions/retirement. Control events must
        // rebuild; transcript-only events must preserve the existing projections.
        let cases = vec![
            (RoomEventKind::Invite, json!({}), true),
            (RoomEventKind::Rsvp, json!({"rsvp":"yes"}), true),
            (RoomEventKind::Joined, json!({}), true),
            (RoomEventKind::Starting, json!({}), true),
            (RoomEventKind::Post, json!({"text":"before start"}), true),
            (
                RoomEventKind::Signal,
                json!({"kind":"REQUEST_STAGE"}),
                false,
            ),
            (RoomEventKind::MeetingStarted, json!({}), false),
            (RoomEventKind::Enter, json!({}), false),
            (RoomEventKind::Post, json!({"text":"beat anchor"}), true),
            (
                RoomEventKind::Signal,
                json!({"kind":"ACK","note":"seen"}),
                false,
            ),
            (RoomEventKind::Signal, json!({"kind":"ACK_AGREE"}), false),
            (RoomEventKind::Signal, json!({"kind":"ACK_DISAGREE"}), false),
            (RoomEventKind::Signal, json!({"kind":"ACK_ABSTAIN"}), false),
            (
                RoomEventKind::Signal,
                json!({"kind":"REQUEST_STAGE"}),
                false,
            ),
            (
                RoomEventKind::Signal,
                json!({"kind":"RAISE_WITHDRAW"}),
                false,
            ),
            (
                RoomEventKind::Signal,
                json!({"kind":"REQUEST_STAGE"}),
                false,
            ),
            (RoomEventKind::StageGrant, json!({"target":target}), false),
            (RoomEventKind::StageRelease, json!({}), false),
            (RoomEventKind::StageGrant, json!({"target":target}), false),
            (RoomEventKind::AgendaAdvance, json!({"index":1}), true),
            (
                RoomEventKind::PollOpen,
                json!({"pollId":"p","question":"Proceed?","options":["yes","no"]}),
                false,
            ),
            (
                RoomEventKind::PollVote,
                json!({"pollId":"p","option":"yes"}),
                false,
            ),
            (RoomEventKind::Post, json!({"text":"during poll"}), true),
            (
                RoomEventKind::PollVote,
                json!({"pollId":"p","option":"no"}),
                false,
            ),
            (
                RoomEventKind::PollVote,
                json!({"pollId":"wrong","option":"yes"}),
                false,
            ),
            (
                RoomEventKind::PollVote,
                json!({"pollId":"p","option":"invalid"}),
                false,
            ),
            (RoomEventKind::PollClose, json!({"pollId":"wrong"}), false),
            (RoomEventKind::PollClose, json!({"pollId":"p"}), false),
            (
                RoomEventKind::BlockPost,
                json!({"blockId":"b","rev":1,"text":"first"}),
                true,
            ),
            (
                RoomEventKind::BlockPost,
                json!({"blockId":"b","rev":2,"text":"edit","retired":true}),
                true,
            ),
            (RoomEventKind::SeatFailed, json!({}), true),
            (RoomEventKind::Leave, json!({}), false),
            (
                RoomEventKind::Enter,
                json!({"memberKey":{"agent_id":"durable"}}),
                false,
            ),
            (
                RoomEventKind::Leave,
                json!({"memberKey":{"agent_id":"durable"}}),
                false,
            ),
            (
                RoomEventKind::Signal,
                json!({"kind":"REQUEST_STAGE"}),
                false,
            ),
            (RoomEventKind::Minutes, json!({"summary":"draft"}), true),
            (
                RoomEventKind::Adjourn,
                json!({"minutes":{"summary":"done","decisions":[],"actionItems":[]}}),
                false,
            ),
            (RoomEventKind::Post, json!({"text":"after adjourn"}), true),
            (RoomEventKind::Cancelled, json!({}), false),
        ];
        store.get_room("rm_snapshot_suffix").unwrap().unwrap();
        for (kind, body, neutral) in cases {
            let seq = append(&store, kind, &chair, body);
            if kind == RoomEventKind::Adjourn {
                store
                    .with_conn(|conn| {
                        conn.execute("UPDATE rooms SET state = 'adjourned' WHERE room_id = 'rm_snapshot_suffix'", [])?;
                        Ok(())
                    })
                    .unwrap();
            }
            store.reset_room_event_rows_read();
            let actual = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
            if neutral {
                assert_eq!(store.room_event_rows_read(), 1, "{mode:?} {kind:?}");
            } else {
                assert!(
                    store.room_event_rows_read() >= seq as usize,
                    "{mode:?} {kind:?}"
                );
            }
            assert_full_equivalence(&store, &actual);
        }
        // A mixed batch must not accidentally accept its neutral prefix.
        append(
            &store,
            RoomEventKind::Post,
            &chair,
            json!({"text":"prefix"}),
        );
        append(&store, RoomEventKind::Signal, &chair, json!({"kind":"ACK"}));
        append(
            &store,
            RoomEventKind::Post,
            &chair,
            json!({"text":"suffix"}),
        );
        assert_full_equivalence(
            &store,
            &store.get_room("rm_snapshot_suffix").unwrap().unwrap(),
        );
        drop(store);
        std::fs::remove_file(path).unwrap();
    }
}

#[test]
fn get_room_incremental_reads_only_appended_rows_and_caches_the_new_head() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let (store, path, chair) = fixture(RoomKind::Channel);
    for i in 0..40 {
        append(
            &store,
            RoomEventKind::Post,
            &chair,
            json!({"text":format!("history {i}")}),
        );
    }
    let old = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    for text in ["one", "two", "three"] {
        append(&store, RoomEventKind::Post, &chair, json!({"text":text}));
    }
    let hidden = append(&store, RoomEventKind::Signal, &chair, json!({"kind":"ACK"}));
    store
        .with_conn_mut(|conn| {
            conn.execute(
                "UPDATE room_events SET hub_state='pending' WHERE room_id=?1 AND seq=?2",
                params!["rm_snapshot_suffix", hidden],
            )?;
            conn.flush_prepared_statement_cache();
            conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "room_events",
                    column_name,
                } if !matches!(column_name, "room_id" | "seq" | "kind" | "hub_state") => {
                    Authorization::Deny
                }
                _ => Authorization::Allow,
            }))?;
            Ok(())
        })
        .unwrap();
    // Pin the read to the connection carrying the authorizer.
    store
        .legacy_reads_for_measurement
        .store(true, Ordering::Relaxed);
    store.reset_room_event_rows_read();
    store
        .room_get_room_body_json_parses
        .store(0, Ordering::Relaxed);
    let actual = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    assert_eq!(
        actual.head_seq,
        hidden - 1,
        "the durable head includes a hidden event"
    );
    assert_eq!(actual.head_seq, old.head_seq + 3);
    assert_eq!(
        store.room_event_rows_read(),
        3,
        "only the three appended events may be read"
    );
    assert_eq!(
        store.room_get_room_body_json_parses.load(Ordering::Relaxed),
        0,
        "checking a neutral suffix must not decode its bodies"
    );
    assert_eq!(
        store.get_room("rm_snapshot_suffix").unwrap().unwrap(),
        actual
    );
    assert_eq!(
        store.room_event_rows_read(),
        3,
        "the advanced head must be cached"
    );
    store
        .legacy_reads_for_measurement
        .store(false, Ordering::Relaxed);
    let full_visible = store
        .with_read(|conn| {
            let room_id = "rm_snapshot_suffix";
            snapshot_from_records(
                conn,
                require_room(conn, room_id)?,
                load_members(conn, room_id)?,
                &load_events_after_conn(conn, room_id, 0)?,
            )
        })
        .unwrap();
    assert_eq!(actual, full_visible);
    assert_eq!(snapshot_bytes(&actual), snapshot_bytes(&full_visible));
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn get_room_incremental_rebuilds_after_rewind_or_identity_change() {
    let (store, path, chair) = fixture(RoomKind::Channel);
    append(&store, RoomEventKind::Enter, &chair, json!({}));
    append(&store, RoomEventKind::Post, &chair, json!({"text":"old"}));
    let old = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "DELETE FROM room_events WHERE room_id = 'rm_snapshot_suffix' AND seq = ?1",
                [old.head_seq],
            )?;
            Ok(())
        })
        .unwrap();
    store.reset_room_event_rows_read();
    let rewound = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    assert_eq!(rewound.head_seq, old.head_seq - 1);
    assert_eq!(store.room_event_rows_read(), rewound.head_seq as usize);
    assert_full_equivalence(&store, &rewound);

    // Changing a member's agent_id changes the durable presence keys without an event.
    store
        .with_conn(|conn| {
            conn.execute("UPDATE room_members SET agent_id = 'agt_snapshot', member_key = 'agent:12:agt_snapshot' WHERE room_id = 'rm_snapshot_suffix'", [])?;
            Ok(())
        })
        .unwrap();
    store.reset_room_event_rows_read();
    let adopted = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    assert_eq!(store.room_event_rows_read(), adopted.head_seq as usize);
    assert_full_equivalence(&store, &adopted);
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn get_room_incremental_refreshes_non_event_member_columns() {
    let (store, path, chair) = fixture(RoomKind::Channel);
    store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    store
        .with_conn(|conn| {
            conn.execute("UPDATE room_members SET ack_cursor = 17, last_route = 'new-route' WHERE room_id = 'rm_snapshot_suffix'", [])?;
            Ok(())
        })
        .unwrap();
    store.reset_room_event_rows_read();
    let stable = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    assert_eq!(store.room_event_rows_read(), 0);
    assert_eq!(stable.members[0].ack_cursor, 17);
    assert_full_equivalence(&store, &stable);
    append(&store, RoomEventKind::Post, &chair, json!({"text":"next"}));
    let advanced = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    assert_eq!(store.room_event_rows_read(), 1);
    assert_full_equivalence(&store, &advanced);
    drop(store);
    std::fs::remove_file(path).unwrap();
}

/// Run explicitly against a read-only live-store copy or extracted room fixture.
#[test]
#[ignore = "requires ROOM_SNAPSHOT_BENCH_DB pointing to a live-store copy"]
fn get_room_incremental_live_copy_benchmark() {
    use std::time::Instant;

    let path = std::env::var("ROOM_SNAPSHOT_BENCH_DB").expect("ROOM_SNAPSHOT_BENCH_DB");
    let descriptor = crate::dev_descriptor("room-snapshot-benchmark", path.clone());
    let inventory =
        Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut rooms = Vec::new();
    for (predicate, limit) in [("r.mode = 'board'", 3), ("r.mode = 'channel'", 2)] {
        let sql = format!("SELECT r.room_id, r.title, COUNT(*) AS n FROM rooms r JOIN room_events e USING(room_id) WHERE {predicate} GROUP BY r.room_id ORDER BY n DESC LIMIT {limit}");
        rooms.extend(
            inventory
                .prepare(&sql)
                .unwrap()
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        crate::sql_int::get::<usize>(row, 2)?,
                    ))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap(),
        );
    }
    drop(inventory);
    println!(
        "profile={} arch={} warm_samples=5 cold=first_connection_read (OS cache not flushed)",
        if cfg!(debug_assertions) {
            "test/dev"
        } else {
            "release"
        },
        std::env::consts::ARCH
    );
    for (id, title, count) in rooms {
        let store = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
        store.reset_room_event_rows_read();
        let start = Instant::now();
        let full = store.get_room(&id).unwrap().unwrap();
        let cold_full_ms = start.elapsed().as_secs_f64() * 1_000.0;
        assert_eq!(store.room_event_rows_read(), count);
        let expected = snapshot_bytes(&full);
        let mut warm_full = Vec::new();
        for _ in 0..5 {
            store.evict_cached_room_snapshot(&id);
            let start = Instant::now();
            let rebuilt = store.get_room(&id).unwrap().unwrap();
            warm_full.push(start.elapsed().as_secs_f64() * 1_000.0);
            assert_eq!(snapshot_bytes(&rebuilt), expected);
        }
        warm_full.sort_by(f64::total_cmp);
        let events = store.with_read(|conn| load_events(conn, &id)).unwrap();
        for tail in [1, 100.min(count - 1)] {
            let prefix = &events[..count - tail];
            let previous = store
                .with_read(|conn| {
                    snapshot_from_records(conn, full.room.clone(), full.members.clone(), prefix)
                })
                .unwrap();
            let cold_store = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
            cold_store.cache_room_snapshot(&id, previous.head_seq, &previous);
            cold_store.reset_room_event_rows_read();
            let start = Instant::now();
            let advanced = cold_store.get_room(&id).unwrap().unwrap();
            let cold_incremental_ms = start.elapsed().as_secs_f64() * 1_000.0;
            assert_eq!(snapshot_bytes(&advanced), expected);
            let rows = cold_store.room_event_rows_read();
            let mut warm_incremental = Vec::new();
            for _ in 0..5 {
                store.cache_room_snapshot(&id, previous.head_seq, &previous);
                store.reset_room_event_rows_read();
                let start = Instant::now();
                let advanced = store.get_room(&id).unwrap().unwrap();
                warm_incremental.push(start.elapsed().as_secs_f64() * 1_000.0);
                assert_eq!(snapshot_bytes(&advanced), expected);
                assert_eq!(store.room_event_rows_read(), rows);
            }
            warm_incremental.sort_by(f64::total_cmp);
            println!("room={id} title={title:?} events={count} tail={tail} last_kind={:?} full_cold_ms={cold_full_ms:.3} full_warm_median_ms={:.3} incremental_cold_ms={cold_incremental_ms:.3} incremental_warm_median_ms={:.3} rows_read={rows} equal=true", events.last().unwrap().kind, warm_full[2], warm_incremental[2]);
        }
    }
}
