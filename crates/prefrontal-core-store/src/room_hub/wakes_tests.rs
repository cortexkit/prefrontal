use super::*;

fn plan(conn: &Connection, sql: &str) -> Vec<String> {
    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map([1_000_000_i64], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

/// Wake resolution lists rooms after every room commit. Both recipient
/// branches must read only their partial index: no fetch of each recipient's
/// table row to find its room.
#[test]
fn unresolved_wake_rooms_read_recipients_from_covering_indexes() {
    let dir = crate::ScratchDir::new("hub-wake-rooms-plan");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "hub-wake-rooms-plan",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let details = store
        .with_read(|c| Ok(plan(c, UNRESOLVED_WAKE_ROOMS_SQL)))
        .unwrap();
    for index in ["room_hub_recipient_unknown", "room_hub_recipient_pending"] {
        assert!(
            details
                .iter()
                .any(|detail| detail.contains(&format!("COVERING INDEX {index}"))),
            "expected a covering read of {index}, got {details:?}"
        );
    }
    assert!(
        details
            .iter()
            .all(|detail| !detail.contains("SCAN p") || detail.contains("COVERING INDEX")),
        "a recipient branch reads table rows: {details:?}"
    );
}

/// A head that moves back to this computer has its untold posts stored again.
/// Without the row of an earlier post, only the seat's cursors keep it from being
/// told twice.
#[test]
fn a_post_stored_again_after_its_row_was_cleaned_up_is_not_told_twice() {
    const LOCAL: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let dir = crate::ScratchDir::new("hub-recipient-repeat");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "hub-recipient-repeat",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head("head", "opencode", "session-head")
        .unwrap();
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
                    min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                    max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at,hub_mode)
                 VALUES('room','meeting','room','opencode','chair','active',1,0,0,0,0,7200000,'start_without',1,1,1,'hub');
                 INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
                 VALUES('room','opencode','session-head','head','member','accepted',1,1,'agent:4:head');
                 INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at,hub_seq)
                 VALUES('room',1,'post','agent','{\"text\":\"hello\"}',1,1);",
            )
        })
        .unwrap();
    // Store the post for the head, then see this computer hold the head.
    // Returns how many notices that queued.
    let store_post = || {
        store
            .with_conn(|c| {
                let target = PostRecipient {
                    room: "room",
                    seq: 1,
                    agent: "head",
                    posted_at: 1,
                    wake: true,
                    urgent: false,
                    user_mention: false,
                };
                defer(c, target, 1, 1)?;
                let held = HubWakeResidence::Held {
                    holder_box: LOCAL.into(),
                    generation: 1,
                };
                resolve(c, LOCAL, "head", &held, 0, i64::MAX, None, 1)
            })
            .unwrap();
        store.drain_room_post_fanout(10).unwrap()
    };
    let rows = || -> i64 {
        store
            .with_read(|c| c.query_row("SELECT count(*) FROM room_hub_recipient", [], |r| r.get(0)))
            .unwrap()
    };

    assert_eq!(store_post(), 1);
    // The head was shown the post, but it has not confirmed it yet.
    store
        .with_conn(|c| c.execute("UPDATE room_members SET served_seq=1", []))
        .unwrap();
    store.prune_spent_room_hub_recipients(1).unwrap();
    assert_eq!(store_post(), 0, "served, then stored again");
    assert_eq!(rows(), 1);

    store
        .with_conn(|c| c.execute("UPDATE room_members SET inbox_delivered_seq=1", []))
        .unwrap();
    assert_eq!(
        store
            .prune_spent_room_hub_recipients(1 + 60 * 60 * 1000)
            .unwrap(),
        1
    );
    assert_eq!(rows(), 0);
    assert_eq!(store_post(), 0, "delivered, cleaned up, then stored again");
    assert_eq!(rows(), 0, "a row that tells nothing is not kept");
}
