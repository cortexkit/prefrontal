use super::*;
use prefrontal_core::rooms::{store::RoomStore, types::*};

/// Production-shaped registry ids (`agent_` plus 16 hex), so the fixture
/// mirrors live data instead of the old `ag_` test spellings.
const AUTHOR: &str = "agent_0123456789abcdef";
const OTHER: &str = "agent_fedcba9876543210";

fn setup() -> (
    ScratchDir,
    AlfonsoCoreStore,
    rusqlite::Connection,
    StatusLineHolder,
) {
    let fixture = fixture(true);
    fixture
        .2
        .execute(
            "INSERT OR IGNORE INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'TEST','test','assistant',1,1),(?2,'OTHER','other','assistant',1,1)",
            [AUTHOR, OTHER],
        )
        .unwrap();
    let mut other = RoomInviteeInput::member("opencode", "old-other");
    other.agent_id = Some(OTHER.into());
    other.display_name = Some("OTHER".into());
    let mut room = CreateRoomInput::meeting("fleet-notices", vec![other]);
    room.room_id = Some("rm_fleet".into());
    room.mode = RoomKind::Channel;
    room.chair_agent_id = Some(AUTHOR.into());
    room.chair_display_name = Some("TEST".into());
    room.now = Some(1);
    let caller = RoomIdentity::new("opencode", "old-test");
    prefrontal_core_store::bus_outbox::with_room_announce_context(
        &prefrontal_core_store::bus_outbox::RoomAnnounceContext {
            caller: caller.clone(),
            caller_directory: fixture.0.join("").to_string_lossy().into_owned(),
        },
        || fixture.1.create_room(&caller, &room),
    )
    .unwrap();
    fixture
}

fn request(key: &str) -> Value {
    json!({"stamp":board_stamp(),"room_id":"rm_fleet","text":"Garden report: 12 tulips\nAll watered","mentions":[OTHER],"receipt_key":key})
}

fn post(
    store: &AlfonsoCoreStore,
    holder: &StatusLineHolder,
    value: Value,
    now: u64,
) -> Result<Value, SinkError> {
    dispatch_test_as(
        store,
        holder,
        Some("reserved:basal"),
        ROOM_POST_OP,
        value,
        now,
        Some(AUTHOR),
    )
}

fn room_items(conn: &rusqlite::Connection) -> Vec<(String, String)> {
    conn.prepare(
        "SELECT target_id, CAST(json_extract(source_json,'$.room_fold.generation') AS TEXT) FROM inbox_item
         WHERE family='room_post' ORDER BY target_id",
    )
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

fn posts(conn: &rusqlite::Connection) -> i64 {
    conn.query_row(
        "SELECT count(*) FROM room_events WHERE kind='post'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn room_post_dormant_member_authors_provenance_and_only_mentions_wake() {
    let (_dir, store, conn, holder) = setup();
    assert_eq!(
        post(&store, &holder, request("ok"), 100).unwrap(),
        json!({"room_id":"rm_fleet","seq":3,"replayed":false})
    );
    let event = store.room_event("rm_fleet", 3).unwrap().unwrap();
    assert_eq!(
        event.author,
        RoomEventAuthor::member(&RoomIdentity::new("opencode", "old-test"))
    );
    assert_eq!(
        event.body["via_flow"],
        json!({"flow_id":"flow-x","version":1})
    );
    assert_eq!(event.body["urgent"], false);
    // Group (d): the flow sink commits the recipient's inbox item instead of
    // a legacy obligation; only the approved mention is addressed.
    assert_eq!(room_items(&conn), vec![(OTHER.into(), "3".into())]);
}

#[test]
fn room_post_requires_current_agent_membership() {
    let (_dir, store, conn, holder) = setup();
    conn.execute(
        &format!("DELETE FROM room_members WHERE agent_id='{AUTHOR}'"),
        [],
    )
    .unwrap();
    assert_eq!(
        post(&store, &holder, request("no-member"), 100)
            .unwrap_err()
            .code,
        "room_author_not_member"
    );
    assert_eq!(posts(&conn), 0);
}

#[test]
fn room_post_self_mentions_never_wake_author_and_names_do_not_add_mentions() {
    let (_dir, store, conn, holder) = setup();
    let mut req = request("self");
    req["mentions"] = json!([AUTHOR]);
    req["text"] = json!("@OTHER: this name is not an approved mention argument");
    post(&store, &holder, req, 100).unwrap();
    // The author never gets an item of their own; the named member does, and
    // a mere name in the text adds no mention.
    assert_eq!(room_items(&conn), vec![(OTHER.into(), "3".into())]);
}

#[test]
fn room_post_mentions_follow_normal_quiet_hours_without_author_wake() {
    use crate::wake_external_events::evaluate_delivery_policy;
    use prefrontal_core_store::wake_policy::{UpsertWakePolicyInput, WakeScopeKind};
    let (_dir, store, conn, holder) = setup();
    store
        .upsert_wake_policy(&UpsertWakePolicyInput {
            scope_kind: WakeScopeKind::Agent,
            scope_key: OTHER.into(),
            source_kind: WakeSourceKind::RoomPost,
            source_key: String::new(),
            urgency_action: None,
            min_interval_ms: Some(0),
            coalesce_window_ms: None,
            debounce_ms: Some(30 * 60_000),
            debounce_cap_ms: Some(60 * 60_000),
            quiet_start_local: Some("22:00".into()),
            quiet_end_local: Some("00:00".into()),
            quiet_zone: Some("UTC".into()),
            break_through: Some(true),
            created_by: "test:flow-room".into(),
            now: 1,
        })
        .unwrap();
    let now = 22 * 3_600_000;
    post(&store, &holder, request("quiet"), now).unwrap();
    // The mention is the member's Wake item; the author gets none.
    assert_eq!(room_items(&conn), vec![(OTHER.into(), "3".into())]);
    let policy = crate::wake_external_events::effective_policy_for_agent(
        &store,
        &store.get_agent_row(OTHER).unwrap().unwrap(),
        WakeSourceKind::RoomPost,
        "rm_fleet",
    )
    .unwrap();
    // Quiet hours hold the ordinary mention as a rider until midnight; the
    // same mention is a wake once the window ends.
    let held = evaluate_delivery_policy(&policy, now as i64, None, None, false, false);
    assert_eq!(held.action, UrgencyAction::Piggyback);
    assert_eq!(held.held_until_ms, Some(24 * 3_600_000));
    let open = evaluate_delivery_policy(&policy, 24 * 3_600_000, None, None, false, false);
    assert_eq!(open.action, UrgencyAction::Wake);
}

#[test]
fn room_post_storage_failure_rolls_back_post_wakes_and_receipt() {
    let (_dir, store, conn, holder) = setup();
    conn.execute_batch("CREATE TRIGGER refuse_flow_receipt BEFORE INSERT ON flow_sink_receipt BEGIN SELECT RAISE(ABORT,'receipt storage failure'); END;").unwrap();
    let error = post(&store, &holder, request("atomic"), 100).unwrap_err();
    assert_eq!(error.code, "sink_store_failed");
    assert_eq!(posts(&conn), 0);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM inbox_item WHERE family='room_post'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM flow_sink_receipt", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn room_post_mentions_require_current_member_ids() {
    let (_dir, store, conn, holder) = setup();
    let mut req = request("mention");
    for mention in ["OTHER", "agent_bbbbbbbbbbbbbbbb"] {
        req["mentions"] = json!([mention]);
        assert_eq!(
            post(&store, &holder, req.clone(), 100).unwrap_err().code,
            "room_mention_not_granted"
        );
    }
    conn.execute(
        &format!("DELETE FROM room_members WHERE agent_id='{OTHER}'"),
        [],
    )
    .unwrap();
    assert_eq!(
        post(&store, &holder, request("gone"), 100)
            .unwrap_err()
            .code,
        "room_mention_not_granted"
    );
    assert_eq!(posts(&conn), 0);
}

#[test]
fn room_post_all_mention_guard_preserves_names_and_email_addresses() {
    let (_dir, store, conn, holder) = setup();
    for (key, text) in [("all-token", "@all"), ("all-punctuation", "hi @all.")] {
        let mut req = request(key);
        req["text"] = json!(text);
        assert_eq!(
            post(&store, &holder, req, 100).unwrap_err().code,
            "room_all_mention_refused"
        );
    }
    assert_eq!(posts(&conn), 0);
    for (key, text) in [
        ("name-prefix", "@allison"),
        ("email", "robin@all.example.com"),
    ] {
        let mut req = request(key);
        req["text"] = json!(text);
        let reply = post(&store, &holder, req, 100).unwrap();
        let event = store
            .room_event("rm_fleet", reply["seq"].as_i64().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(event.body["text"], text);
    }
    assert_eq!(posts(&conn), 2);
}

#[test]
fn room_post_refuses_all_mentions_and_urgent_input() {
    let (_dir, store, conn, holder) = setup();
    for mut req in [request("text-all"), request("mention-all")] {
        if req["receipt_key"] == "text-all" {
            req["text"] = json!("hello @all");
        } else {
            req["mentions"] = json!(["@all"]);
        }
        assert_eq!(
            post(&store, &holder, req, 100).unwrap_err().code,
            "room_all_mention_refused"
        );
    }
    let mut req = request("urgent");
    req["urgent"] = json!(true);
    assert_eq!(
        post(&store, &holder, req, 100).unwrap_err().code,
        "sink_item_invalid"
    );
    assert_eq!(posts(&conn), 0);
}

#[test]
fn room_post_validates_utf8_byte_length_and_controls() {
    let (_dir, store, conn, holder) = setup();
    for text in [
        "".into(),
        "é".repeat(1001),
        "tab\t".into(),
        "cr\r".into(),
        "nul\0".into(),
    ] {
        let mut req = request("invalid");
        req["text"] = json!(text);
        assert_eq!(
            post(&store, &holder, req, 100).unwrap_err().code,
            "text_invalid"
        );
    }
    assert_eq!(posts(&conn), 0);
    let mut req = request("boundary");
    req["text"] = json!("é".repeat(1000));
    assert!(post(&store, &holder, req, 100).is_ok());
}

#[test]
fn room_post_receipt_replays_and_mismatch_never_posts_twice() {
    let (_dir, store, conn, holder) = setup();
    let reply = post(&store, &holder, request("receipt"), 100).unwrap();
    let replay = post(&store, &holder, request("receipt"), 101).unwrap();
    assert_eq!(
        replay,
        json!({"room_id":"rm_fleet","seq":reply["seq"],"replayed":true})
    );
    let mut changed = request("receipt");
    changed["text"] = json!("changed");
    assert_eq!(
        post(&store, &holder, changed, 102).unwrap_err().code,
        "receipt_mismatch"
    );
    assert_eq!(posts(&conn), 1);
}
#[test]
fn room_post_hour_cap_clamps_backward_clock_and_replay_is_free() {
    let (_dir, store, conn, holder) = setup();
    for n in 0..4 {
        post(&store, &holder, request(&format!("hour-{n}")), 100).unwrap();
    }
    assert!(
        post(&store, &holder, request("hour-0"), 99).unwrap()["replayed"]
            .as_bool()
            .unwrap()
    );
    let error = post(&store, &holder, request("over"), 99).unwrap_err();
    assert_eq!(error.code, "room_post_rate_limited");
    assert_eq!(error.detail, Some(json!({"retry_after_ms":3_600_000})));
    assert_eq!(
        post(&store, &holder, request("over"), 3_600_099)
            .unwrap_err()
            .detail,
        Some(json!({"retry_after_ms":1}))
    );
    post(&store, &holder, request("over"), 3_600_100).unwrap();
    assert_eq!(posts(&conn), 5);
}

#[test]
fn room_post_day_cap_is_rolling_and_flow_room_scoped() {
    let (_dir, store, conn, holder) = setup();
    for hour in 0..6 {
        for n in 0..4 {
            post(
                &store,
                &holder,
                request(&format!("day-{hour}-{n}")),
                100 + hour * 3_600_000,
            )
            .unwrap();
        }
    }
    let error = post(&store, &holder, request("over"), 21_600_100).unwrap_err();
    assert_eq!(error.code, "room_post_rate_limited");
    assert_eq!(error.detail, Some(json!({"retry_after_ms":64_800_000})));
    post(&store, &holder, request("over"), 86_400_100).unwrap();
    assert_eq!(posts(&conn), 25);
}

#[test]
fn room_post_caps_share_versions_but_not_other_flows_or_rooms() {
    let (_dir, store, conn, holder) = setup();
    for n in 0..4 {
        post(&store, &holder, request(&format!("cap-{n}")), 100).unwrap();
    }
    let mut req = request("version-2");
    req["stamp"]["flow_version"] = json!(2);
    assert_eq!(
        post(&store, &holder, req, 100).unwrap_err().code,
        "room_post_rate_limited"
    );
    let mut req = request("other-flow");
    req["stamp"]["flow_id"] = json!("flow-y");
    post(&store, &holder, req, 100).unwrap();
    let mut room = CreateRoomInput::meeting("other-room", vec![]);
    room.room_id = Some("rm_other".into());
    room.mode = RoomKind::Channel;
    room.chair_agent_id = Some(AUTHOR.into());
    room.now = Some(1);
    store
        .create_room(&RoomIdentity::new("opencode", "old-test"), &room)
        .unwrap();
    let mut req = request("other-room");
    req["room_id"] = json!("rm_other");
    req["mentions"] = json!([]);
    post(&store, &holder, req, 100).unwrap();
    assert_eq!(posts(&conn), 6);
}

#[test]
fn room_post_refuses_unknown_and_closed_rooms() {
    let (_dir, store, conn, holder) = setup();
    conn.execute(
        "UPDATE rooms SET state='adjourned' WHERE room_id='rm_fleet'",
        [],
    )
    .unwrap();
    assert_eq!(
        post(&store, &holder, request("closed"), 100)
            .unwrap_err()
            .code,
        "room_closed"
    );
    conn.execute("DELETE FROM rooms WHERE room_id='rm_fleet'", [])
        .unwrap();
    assert_eq!(
        post(&store, &holder, request("unknown"), 100)
            .unwrap_err()
            .code,
        "room_not_found"
    );
    assert_eq!(posts(&conn), 0);
}
