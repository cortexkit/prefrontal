use super::*;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use std::cell::RefCell;

thread_local! {
    static AFTER_PREPARE: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
}

pub(super) fn after_prepare() {
    let callback = AFTER_PREPARE.with(|hook| hook.borrow_mut().take());
    if let Some(callback) = callback {
        callback();
    }
}

fn fixture(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore, RoomIdentity, String) {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let owner = RoomIdentity::new("opencode", "room-window-owner");
    let mut input = CreateRoomInput::meeting("window", vec![]);
    input.room_id = Some("rm_window".into());
    input.mode = RoomKind::Channel;
    input.now = Some(1000);
    let room = store.create_room(&owner, &input).unwrap().room.room_id;
    (dir, store, owner, room)
}

fn deny_writer_bodies(context: AuthContext<'_>) -> Authorization {
    match context.action {
        AuthAction::Read {
            table_name: "room_events",
            column_name: "body_json",
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }
}

#[test]
fn newest_page_avoids_historical_post_decodes_and_writer_bodies() {
    let (_dir, store, owner, room) = fixture("room-window-large");
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        let first = head_seq(&tx, &room)?;
        let body = serde_json::to_string(&json!({"text":"x".repeat(2000)})).unwrap();
        let mut insert = tx.prepare("INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at) VALUES(?1,?2,'post','member',?3,?4,?5,2000)")?;
        for i in 1..=10_600 {
            insert.execute(params![room, first+i, owner.harness, owner.session_id, body])?;
        }
        drop(insert);
        tx.commit()
    }).unwrap();
    // Fold the full history here: `snapshot` itself now reads the sparse set,
    // and this test compares the read against the complete fold.
    let expected = store
        .with_read(|conn| {
            snapshot_from_records(
                conn,
                require_room(conn, &room)?,
                load_members(conn, &room)?,
                &load_events(conn, &room)?,
            )
        })
        .unwrap();
    store
        .with_read(|conn| {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {READ_SNAPSHOT_EVENTS_SQL}"))?
                .query_map([&room], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .join("\n");
            assert!(
                plan.contains(
                    "SEARCH e USING INDEX sqlite_autoindex_room_events_1 (room_id=? AND seq=?)"
                ),
                "{plan}"
            );
            Ok(())
        })
        .unwrap();
    let input = ReadRoomInput {
        since_seq: expected.head_seq - 50,
        limit: Some(50),
    };
    presence_fold_counters::reset();
    let observer = store
        .read_for_user(&room, &operator_identity(), &input)
        .unwrap();
    assert_eq!(observer.snapshot, expected);
    assert_eq!(observer.events.len(), 50);
    assert_eq!(observer.events.first().unwrap().seq, expected.head_seq - 49);
    assert_eq!(observer.served_seq, expected.head_seq);
    assert!(observer
        .events
        .iter()
        .all(|event| event.body["text"] == "x".repeat(2000)));
    assert!(
        presence_fold_counters::event_rows_loaded() < 10,
        "snapshot reads must depend on controls, not the 10,600 historical bodies"
    );
    store
        .with_conn_mut(|conn| {
            conn.authorizer(Some(deny_writer_bodies))?;
            Ok(())
        })
        .unwrap();
    let member = store.read(&room, &owner, &input).unwrap();
    assert_eq!(member.events, observer.events);
    assert_eq!(member.snapshot.board, expected.board);
    assert_eq!(member.snapshot.head_seq, expected.head_seq);
    store
        .with_conn_mut(|conn| {
            conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            Ok(())
        })
        .unwrap();
}

#[test]
fn sparse_snapshot_matches_full_folds_at_every_control_boundary() {
    let (_dir, store, owner, room) = fixture("room-window-folds");
    store.with_conn(|conn| {
        let cases = [
            (RoomEventKind::Post, json!({"text":"old body"})),
            (RoomEventKind::Rsvp, json!({})),
            (RoomEventKind::Signal, json!({"kind":"ACK_AGREE","note":"first"})),
            (RoomEventKind::Signal, json!({"kind":"ACK_DISAGREE","note":"same anchor"})),
            (RoomEventKind::MeetingStarted, json!({})),
            (RoomEventKind::Post, json!({"text":"new body"})),
            (RoomEventKind::PollOpen, json!({"pollId":"poll","question":"Q","options":["a","b"]})),
            (RoomEventKind::PollVote, json!({"pollId":"poll","option":"a"})),
            (RoomEventKind::Signal, json!({"kind":"REQUEST_STAGE"})),
            (RoomEventKind::Signal, json!({"kind":"ACK_AGREE"})),
            (RoomEventKind::Leave, json!({})),
            (RoomEventKind::Enter, json!({})),
            (RoomEventKind::StageGrant, json!({"target":{"harness":owner.harness,"sessionId":owner.session_id},"leaseGeneration":2})),
            (RoomEventKind::Post, json!({"text":"tail"})),
            (RoomEventKind::Adjourn, json!({"minutes":{"summary":"done"}})),
        ];
        for (kind, body) in cases {
            append_event(conn, &room, kind, RoomEventAuthor::member(&owner), body, 2000)?;
            let full = load_events(conn, &room)?;
            let sparse = load_read_snapshot_events(conn, &room)?;
            let members = load_members(conn, &room)?;
            for mode in [RoomKind::Channel, RoomKind::Meeting, RoomKind::Board] {
                let mut record = require_room(conn, &room)?;
                record.mode = mode;
                if kind == RoomEventKind::Adjourn { record.state = RoomState::Adjourned; }
                assert_eq!(snapshot_from_records(conn, record.clone(), members.clone(), &sparse)?,
                    snapshot_from_records(conn, record, members.clone(), &full)?, "{mode:?}/{kind:?}");
            }
        }
        Ok(())
    }).unwrap();
}

/// The meeting driver reads every control event but only each author's
/// latest post by time. Its folds must equal the same folds over the full
/// history, including when a later post carries an earlier clock time.
#[test]
fn driver_history_matches_full_history_for_driver_folds() {
    let (_dir, store, owner, room) = fixture("room-window-driver");
    let other = RoomIdentity::new("opencode", "room-window-other");
    store
        .with_conn(|conn| {
            let grant = json!({"target":{"harness":owner.harness,"sessionId":owner.session_id}});
            let cases = [
                (RoomEventKind::MeetingStarted, json!({}), &owner, 2_000),
                (RoomEventKind::Post, json!({"text":"a"}), &owner, 5_000),
                (RoomEventKind::Post, json!({"text":"b"}), &other, 6_000),
                (
                    RoomEventKind::Signal,
                    json!({"kind":"REQUEST_STAGE"}),
                    &other,
                    6_100,
                ),
                // The clock stepped back: the newest chair post is not the latest by time.
                (RoomEventKind::Post, json!({"text":"c"}), &owner, 4_000),
                (RoomEventKind::StageGrant, grant, &owner, 6_200),
                (RoomEventKind::Leave, json!({}), &other, 6_300),
                (RoomEventKind::Leave, json!({}), &owner, 6_400),
            ];
            for (kind, body, author, at) in cases {
                append_event(conn, &room, kind, RoomEventAuthor::member(author), body, at)?;
                let full = load_events(conn, &room)?;
                let driver = load_driver_events(conn, &room)?;
                let mut record = require_room(conn, &room)?;
                record.mode = RoomKind::Meeting;
                record.meeting_started_at = Some(2_000);
                assert_eq!(
                    effective_adjourn_deadline(conn, &record, &driver)?,
                    effective_adjourn_deadline(conn, &record, &full)?,
                    "{kind:?}"
                );
                assert_eq!(
                    fold_raise_queue(&driver),
                    fold_raise_queue(&full),
                    "{kind:?}"
                );
                assert_eq!(
                    fold_stage_holder(&driver),
                    fold_stage_holder(&full),
                    "{kind:?}"
                );
                assert_eq!(
                    chair_has_departed(conn, &record, &driver)?,
                    chair_has_departed(conn, &record, &full)?,
                    "{kind:?}"
                );
                assert_eq!(
                    fold_member_presence(conn, &room, &driver)?,
                    fold_member_presence(conn, &room, &full)?,
                    "{kind:?}"
                );
            }
            Ok(())
        })
        .unwrap();
}

/// A signal in a channel with a long post history reads the control events
/// and a sparse snapshot set, never every post, and still records the newest
/// beat anchor as the beat it reacts to.
#[test]
fn channel_signal_does_not_read_the_post_history() {
    let (_dir, store, owner, room) = fixture("room-window-signal");
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let first = head_seq(&tx, &room)?;
            let mut insert = tx.prepare("INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at) VALUES(?1,?2,'post','member',?3,?4,'{\"text\":\"history\"}',2000)")?;
            for i in 1..=600 {
                insert.execute(params![room, first + i, owner.harness, owner.session_id])?;
            }
            drop(insert);
            tx.commit()
        })
        .unwrap();
    let head = store.with_read(|conn| head_seq(conn, &room)).unwrap();
    presence_fold_counters::reset();
    let outcome = store
        .signal_with_events(
            &room,
            &owner,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::AckAgree,
                note: None,
                send_id: None,
                now: Some(3_000),
            },
        )
        .unwrap();
    let loaded = presence_fold_counters::event_rows_loaded();
    assert!(
        loaded < 60,
        "a signal decoded {loaded} event rows from a room of 600 posts"
    );
    let signal = outcome
        .events
        .iter()
        .find(|event| event.kind == RoomEventKind::Signal)
        .expect("the signal was appended");
    assert_eq!(signal.body["beatSeq"], json!(head));
}

#[test]
fn member_read_retries_when_an_append_races_preparation() {
    let (_dir, store, owner, room) = fixture("room-window-race");
    let store = std::sync::Arc::new(store);
    let seed_store = store.clone();
    let seed_room = room.clone();
    let seed_owner = owner.clone();
    AFTER_PREPARE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            seed_store
                .with_conn(|conn| {
                    append_event(
                        conn,
                        &seed_room,
                        RoomEventKind::Post,
                        RoomEventAuthor::member(&seed_owner),
                        json!({"text":"raced append"}),
                        2000,
                    )?;
                    Ok(())
                })
                .unwrap();
        }))
    });
    let result = store
        .read(
            &room,
            &owner,
            &ReadRoomInput {
                since_seq: 0,
                limit: Some(100),
            },
        )
        .unwrap();
    let last = result.events.last().unwrap();
    assert_eq!(last.body["text"], "raced append");
    assert_eq!(result.snapshot.head_seq, last.seq);
    assert_eq!(result.served_seq, last.seq);
}

#[test]
fn empty_hand_obligation_drain_does_not_hold_writer() {
    let (_dir, store, owner, room) = fixture("room-window-delivery");
    store
        .with_conn_mut(|conn| {
            conn.authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Read {
                    table_name: "room_hand_obligation" | "room_members",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.drain_room_hand_obligations(Some(&room)).unwrap(), 0);
    assert_eq!(store.drain_room_hand_obligations(None).unwrap(), 0);
    assert_eq!(
        store
            .resolve_room_member(&room, &owner)
            .unwrap()
            .unwrap()
            .identity,
        owner
    );
    store
        .with_conn_mut(|conn| {
            conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            Ok(())
        })
        .unwrap();
}
