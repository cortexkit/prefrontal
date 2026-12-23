use super::*;

#[test]
fn hub_presence_seeks_use_bounded_indexes() {
    let (_dir, store, owner, room) = fixture("hub-presence-plans");
    store
        .with_conn(|conn| {
            let plan = |sql, args: &[&dyn rusqlite::ToSql]| -> rusqlite::Result<String> {
                Ok(conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(args, |r| r.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .join("\n"))
            };
            println!(
                "Before (whole presence history): {}",
                plan(PRESENCE_EVENTS_SQL, params![room])?
            );
            for (sql, args, index, prefix) in [
                (
                    PRESENCE_BY_AUTHOR_SQL,
                    params![room, owner.harness, owner.session_id, true],
                    "room_events_presence_author",
                    "(room_id=? AND author_harness=? AND author_session_id=? AND <expr>=?)",
                ),
                (
                    PRESENCE_BY_AGENT_KEY_SQL,
                    params![room, "agent"],
                    "room_events_presence_agent_key",
                    "(room_id=? AND <expr>=?)",
                ),
                (
                    PRESENCE_BY_RESIDENCE_KEY_SQL,
                    params![room, owner.harness, owner.session_id, true, true],
                    "room_events_presence_residence_key",
                    "(room_id=? AND <expr>=? AND <expr>=? AND <expr>=? AND <expr>=?)",
                ),
            ] {
                let plan = plan(sql, args)?;
                println!("After: {plan}");
                assert!(
                    plan.contains(&format!("SEARCH room_events USING INDEX {index} {prefix}")),
                    "{plan}"
                );
                assert!(!plan.contains("TEMP B-TREE"), "{plan}");
            }
            Ok(())
        })
        .unwrap();
}

fn fixture(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore, RoomIdentity, String) {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let owner = RoomIdentity::new("opencode", "presence-read-owner");
    let mut input = CreateRoomInput::meeting("presence", vec![]);
    input.room_id = Some("rm_presence".into());
    input.mode = RoomKind::Channel;
    input.now = Some(1000);
    let room = store.create_room(&owner, &input).unwrap().room.room_id;
    (dir, store, owner, room)
}

/// The newest-first read gives the full fold's answer after every append:
/// plain enters and leaves, other authors' events, a leave another identity
/// wrote under the member's stored `memberKey`, and an enter the member wrote
/// under another member's key.
#[test]
fn newest_first_read_matches_the_full_fold_after_every_event() {
    let (_dir, store, owner, room) = fixture("presence-read-equivalence");
    let other = RoomIdentity::new("opencode", "presence-read-other");
    let owner_key = target_json(&owner);
    let other_key = target_json(&other);
    let cases = [
        (RoomEventKind::Leave, &owner, json!({}), true),
        (RoomEventKind::Enter, &other, json!({}), true),
        (
            RoomEventKind::Enter,
            &owner,
            json!({"operatorDevice": "phone"}),
            false,
        ),
        (
            RoomEventKind::Leave,
            &other,
            json!({"memberKey": owner_key}),
            true,
        ),
        (
            RoomEventKind::Post,
            &owner,
            json!({"text": "between"}),
            true,
        ),
        (
            RoomEventKind::Enter,
            &owner,
            json!({"memberKey": other_key}),
            true,
        ),
        (RoomEventKind::Leave, &other, json!({}), true),
        (
            RoomEventKind::Enter,
            &other,
            json!({"memberKey": owner_key}),
            false,
        ),
    ];
    store
        .with_conn(|conn| {
            let member = require_member(conn, &room, &owner)?;
            let full = |conn: &Connection| {
                identity_has_already_left(conn, &room, &load_presence_events(conn, &room)?, &member)
            };
            assert_eq!(member_has_left(conn, &room, &member)?, full(conn)?);
            for (step, (kind, author, body, expected)) in cases.into_iter().enumerate() {
                append_event(
                    conn,
                    &room,
                    kind,
                    RoomEventAuthor::member(author),
                    body,
                    2000,
                )?;
                let bounded = member_has_left(conn, &room, &member)?;
                assert_eq!(bounded, full(conn)?, "step {step}");
                assert_eq!(bounded, expected, "step {step}");
            }
            Ok(())
        })
        .unwrap();
}

/// `room_member_has_left` stops at the member's latest presence event instead
/// of decoding the room's whole presence history.
#[test]
fn member_has_left_reads_only_back_to_the_members_latest_event() {
    let (_dir, store, owner, room) = fixture("presence-read-bounded");
    let other = RoomIdentity::new("opencode", "presence-read-busy");
    let member = store
        .with_conn(|conn| {
            for _ in 0..300 {
                append_event(
                    conn,
                    &room,
                    RoomEventKind::Enter,
                    RoomEventAuthor::member(&other),
                    json!({}),
                    2000,
                )?;
                append_event(
                    conn,
                    &room,
                    RoomEventKind::Leave,
                    RoomEventAuthor::member(&other),
                    json!({}),
                    2000,
                )?;
            }
            append_event(
                conn,
                &room,
                RoomEventKind::Leave,
                RoomEventAuthor::member(&owner),
                json!({}),
                3000,
            )?;
            require_member(conn, &room, &owner)
        })
        .unwrap();
    presence_fold_counters::reset();
    assert!(store.room_member_has_left(&room, &member).unwrap());
    let loaded = presence_fold_counters::event_rows_loaded();
    assert!(
        loaded <= 2,
        "decoded {loaded} presence events to find the newest one of 601"
    );
}

/// Presence reads keep only the body's `memberKey`, and each newest-first scan
/// walks its index range in order instead of sorting the whole history.
#[test]
fn presence_reads_keep_only_the_member_key_and_use_the_kind_index() {
    let (_dir, store, owner, room) = fixture("presence-read-narrow");
    let key = target_json(&owner);
    store
        .with_conn(|conn| {
            let body =
                json!({"operatorDevice": "phone", "memberKey": key, "note": "x".repeat(500)});
            append_event(
                conn,
                &room,
                RoomEventKind::Enter,
                RoomEventAuthor::member(&owner),
                body,
                2000,
            )?;
            append_event(
                conn,
                &room,
                RoomEventKind::Leave,
                RoomEventAuthor::member(&owner),
                json!({"why": "done"}),
                2001,
            )?;
            let events = load_presence_events(conn, &room)?;
            let [.., entered, left] = events.as_slice() else {
                panic!("expected the two appended presence events: {events:?}");
            };
            assert_eq!(entered.body, json!({"memberKey": key}));
            assert_eq!(left.body, json!({}));
            for sql in [NEWEST_ENTERS_SQL, NEWEST_LEAVES_SQL] {
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map([&room], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .join("\n");
                assert!(plan.contains("room_events_room_kind_idx"), "{plan}");
                assert!(!plan.contains("TEMP B-TREE"), "{plan}");
            }
            Ok(())
        })
        .unwrap();
}
