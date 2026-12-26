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
    // `snapshot` reads the sparse events that a rebuild reads too. Fold every
    // stored event here, so that the comparison can find a missing one.
    let full = store
        .with_read(|conn| {
            let room_id = "rm_snapshot_suffix";
            snapshot_from_records(
                conn,
                require_room(conn, room_id)?,
                load_members(conn, room_id)?,
                &load_events(conn, room_id)?,
            )
        })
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
            append(&store, kind, &chair, body);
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
                // The tail check reads the new event and the rebuild reads it again.
                assert!(store.room_event_rows_read() > 1, "{mode:?} {kind:?}");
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
fn get_room_rebuild_after_a_reaction_decodes_no_post_body() {
    let (store, path, chair) = fixture(RoomKind::Channel);
    for i in 0..40 {
        append(
            &store,
            RoomEventKind::Post,
            &chair,
            json!({"text":format!("history {i}")}),
        );
    }
    store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    append(
        &store,
        RoomEventKind::Signal,
        &chair,
        json!({"kind":"ACK_AGREE"}),
    );
    store.reset_room_event_rows_read();
    store
        .room_get_room_body_json_parses
        .store(0, Ordering::Relaxed);
    let reacted = store.get_room("rm_snapshot_suffix").unwrap().unwrap();
    assert_eq!(
        store.room_get_room_body_json_parses.load(Ordering::Relaxed),
        0,
        "a reaction must not decode the bodies of the posts before it"
    );
    assert!(
        store.room_event_rows_read() < 40,
        "the rebuild must read the controls and the posts they refer to, not the history"
    );
    assert_full_equivalence(&store, &reacted);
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
