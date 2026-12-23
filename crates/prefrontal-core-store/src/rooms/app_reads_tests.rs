//! The app's room reads, with and without the folded room snapshot.

use super::*;
use prefrontal_core::rooms::{
    EnterRoomInput, JoinPolicy, LeaveRoomInput, RoomPostInput, RoomSignalInput, SignalKind,
};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};

#[test]
fn app_posts_read_matches_the_app_read_and_folds_no_snapshot() {
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "room-app-posts-read",
        crate::scratch_root()
            .join(format!(
                "prefrontal-core-room-app-posts-{}-{}.sqlite",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ))
            .to_string_lossy()
            .to_string(),
    ))
    .unwrap();
    let room_id = "rm_app_posts";
    let creator = RoomIdentity::new("opencode", "ses_posts_creator");
    let member = RoomIdentity::new("opencode", "ses_posts_member");
    let mut create = CreateRoomInput::meeting("posts room", Vec::new());
    create.room_id = Some(room_id.to_string());
    create.mode = RoomKind::Channel;
    create.join_policy = JoinPolicy::Open;
    create.now = Some(1_000);
    store.create_room(&creator, &create).unwrap();
    // Control history the snapshot folds: a join, a reaction, a leave and a
    // rejoin, between posts. Posts are 10 s apart to stay under the
    // channel rate limit.
    let enter = |send: &str, now: i64| EnterRoomInput {
        last_route: None,
        send_id: Some(send.into()),
        now: Some(now),
    };
    let post = |text: &str, send: &str, now: i64| RoomPostInput {
        text: text.into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: Some(send.into()),
        now: Some(now),
    };
    store
        .join_with_events(room_id, &member, None, &enter("join-1", 2_000))
        .unwrap();
    store
        .post(room_id, &creator, &post("first", "post-1", 10_000))
        .unwrap();
    store
        .signal(
            room_id,
            &member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::Ack,
                note: None,
                send_id: Some("ack-1".into()),
                now: Some(11_000),
            },
        )
        .unwrap();
    store
        .leave(room_id, &member, &LeaveRoomInput { now: Some(12_000) })
        .unwrap();
    store
        .join_with_events(room_id, &member, None, &enter("join-2", 13_000))
        .unwrap();
    store
        .post(room_id, &creator, &post("second", "post-2", 20_000))
        .unwrap();
    let head = store.with_conn(|conn| head_seq(conn, room_id)).unwrap();
    let operator = operator_identity();
    for (caller, is_operator) in [(&operator, true), (&creator, false)] {
        for input in [
            ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
            ReadRoomInput {
                since_seq: 2,
                limit: Some(3),
            },
            ReadRoomInput {
                since_seq: head,
                limit: None,
            },
        ] {
            let folds = store.room_snapshot_history_folds();
            let full = store
                .read_room_for_app(room_id, caller, &input, is_operator)
                .unwrap();
            assert_eq!(store.room_snapshot_history_folds(), folds + 1);
            let posts = store
                .read_room_posts_for_app(room_id, caller, &input, is_operator)
                .unwrap();
            assert_eq!(
                store.room_snapshot_history_folds(),
                folds + 1,
                "the posts read must not fold the room's control history"
            );
            assert_eq!(posts.events, full.read.events);
            assert_eq!(posts.served_seq, full.read.served_seq);
            assert_eq!(posts.mode, full.read.snapshot.room.mode);
            assert_eq!(posts.members, full.read.snapshot.members);
            assert_eq!(posts.event_ids, full.event_ids);
            assert_eq!(
                serde_json::to_value(&posts.pending).unwrap(),
                serde_json::to_value(&full.pending).unwrap()
            );
            assert_eq!(posts.hub_room, full.hub_room);
            assert_eq!(posts.hub_fault, full.hub_fault);
            assert_eq!(posts.permissions.can_post, full.permissions.can_post);
            assert_eq!(posts.permissions.can_ack, full.permissions.can_ack);
        }
    }
    let from_start = ReadRoomInput {
        since_seq: 0,
        limit: None,
    };
    let missing = store.read_room_posts_for_app("rm_missing", &operator, &from_start, true);
    let full_missing = store.read_room_for_app("rm_missing", &operator, &from_start, true);
    assert_eq!(
        missing.err().map(|error| error.code),
        full_missing.err().map(|error| error.code)
    );
}

/// Each room as a watch would serve it: id, listing row and permissions.
fn served(rows: &[(UserRoomListRow, RoomPermissions)]) -> Vec<(String, Value, bool, bool)> {
    rows.iter()
        .map(|(row, permissions)| {
            (
                row.room.room_id.clone(),
                serde_json::to_value(row).unwrap(),
                permissions.can_post,
                permissions.can_ack,
            )
        })
        .collect()
}

/// The room-list watch read lists a room again only when its fingerprint
/// moved, or every room after a change to a table whose rows are not one
/// room's. With the reused rows filled in, the page is the full listing.
#[test]
fn room_list_watch_page_lists_again_only_rooms_whose_fingerprint_moved() {
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "room-list-watch-page",
        crate::scratch_root()
            .join(format!(
                "prefrontal-core-room-list-watch-{}-{}.sqlite",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ))
            .to_string_lossy()
            .to_string(),
    ))
    .unwrap();
    let now = std::cell::Cell::new(1_000);
    let tick = || {
        now.set(now.get() + 10_000);
        now.get()
    };
    for room in ["rm_list_a", "rm_list_b", "rm_list_c"] {
        let creator = RoomIdentity::new("opencode", format!("ses_{room}"));
        let mut create = CreateRoomInput::meeting(room, Vec::new());
        create.room_id = Some(room.to_string());
        create.mode = RoomKind::Channel;
        create.now = Some(tick());
        store.create_room(&creator, &create).unwrap();
        let post = RoomPostInput {
            text: format!("hello @operator from {room}"),
            reply_to_seq: None,
            lease_generation: None,
            send_id: Some(format!("post-{room}")),
            now: Some(tick()),
        };
        store.post(room, &creator, &post).unwrap();
    }
    let operator = operator_identity();
    let keyed = BTreeSet::from(["room_events".to_string(), "room_members".to_string()]);
    // Each served room by id: its fingerprint and served row.
    let mut cache: HashMap<String, (blake3::Hash, (String, Value, bool, bool))> = HashMap::new();
    // One page with `changed`, checked against a fresh full listing; returns
    // how many rooms it listed again.
    let mut page = |changed: &BTreeSet<String>| {
        let previous = cache
            .iter()
            .map(|(id, (fingerprint, _))| (id.clone(), *fingerprint))
            .collect();
        listing::room_list_counters::reset();
        let (rows, pending) = store
            .room_list_watch_page(None, &operator, true, &previous, changed)
            .unwrap();
        let relisted = rows.iter().filter(|row| row.listed.is_some()).count();
        assert_eq!(listing::room_list_counters::rows_computed(), relisted);
        let mut next = HashMap::new();
        let mut assembled = Vec::new();
        for row in rows {
            let served_row = match row.listed {
                Some(listed) => served(&[listed]).remove(0),
                None => {
                    cache
                        .remove(&row.room_id)
                        .expect("a reused room is cached")
                        .1
                }
            };
            assembled.push(served_row.clone());
            next.insert(row.room_id, (row.fingerprint, served_row));
        }
        cache = next;
        let (full, full_pending) = store.list_rooms_for_app(None, &operator, true).unwrap();
        assert_eq!(assembled, served(&full));
        assert_eq!(
            serde_json::to_value(&pending).unwrap(),
            serde_json::to_value(&full_pending).unwrap()
        );
        relisted
    };

    assert_eq!(page(&keyed), 3, "the first page lists every room");
    assert_eq!(page(&keyed), 0, "nothing moved, so nothing is listed again");

    let creator = RoomIdentity::new("opencode", "ses_rm_list_b");
    let post = RoomPostInput {
        text: "a second post".into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: Some("post-b-2".into()),
        now: Some(tick()),
    };
    store.post("rm_list_b", &creator, &post).unwrap();
    assert_eq!(page(&keyed), 1, "only the room with the new post");

    let head = store.with_conn(|conn| head_seq(conn, "rm_list_a")).unwrap();
    store.mark_room_read("rm_list_a", head).unwrap();
    let read = BTreeSet::from(["room_operator_read_position".to_string()]);
    assert_eq!(page(&read), 1, "only the room the person read");

    let agents = BTreeSet::from(["room_events".to_string(), "agent".to_string()]);
    assert_eq!(page(&agents), 3, "an agent change can move any room's row");
    assert_eq!(page(&BTreeSet::new()), 0);
}
