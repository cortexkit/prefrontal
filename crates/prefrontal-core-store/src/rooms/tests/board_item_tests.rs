use super::*;

#[test]
fn item_eta_accepts_the_minute_precision_form_the_guidance_shows() {
    let full = parse_item_eta("2026-10-14T18:00:00Z").unwrap();
    assert_eq!(parse_item_eta("2026-10-14T18:00Z"), Some(full));
    assert_eq!(parse_item_eta("2026-10-14T20:00+02:00"), Some(full));
    assert_eq!(
        item_eta_input(None, Some("2026-10-14T18:00Z")).unwrap(),
        Some(full)
    );
    for refused in [
        "2026-10-14T18:00",
        "2026-10-14",
        "tomorrow",
        "2026-10-14T18Z",
        "",
    ] {
        assert_eq!(parse_item_eta(refused), None, "{refused}");
    }
}

#[test]
fn item_wait_decoration_resolves_lane_items_and_hides_ambiguous_matches() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
            "CREATE TABLE agent (
                 agent_id TEXT PRIMARY KEY, terminal_reason TEXT, terminal_at_ms INTEGER,
                 residence_harness TEXT,
                 residence_address_json TEXT,
                 residence_epoch INTEGER
             );
             CREATE TABLE board_live_blocks (
                 room_id TEXT NOT NULL,
                 block_id TEXT NOT NULL,
                 lane TEXT NOT NULL,
                 body_json TEXT NOT NULL,
                 last_event_seq INTEGER NOT NULL,
                 last_event_at_ms INTEGER NOT NULL,
                 retired INTEGER NOT NULL,
                 PRIMARY KEY (room_id, block_id)
             );
             CREATE INDEX board_version_lane_idx
                 ON board_live_blocks(room_id, block_id) WHERE lane = 'lanes';
             INSERT INTO agent (agent_id, residence_harness, residence_address_json, residence_epoch) VALUES ('agent-1', 'opencode', '{\"server\":\"fixture\",\"session\":\"peer\",\"version\":1}', 1);",
        )
        .unwrap();
    let room_id = board_room_id(&RoomIdentity::new("opencode", "peer"));
    let insert_block = |block_id: &str, lane: &str, retired: i64| {
        let body = json!({
            "kind": if lane == "lanes" { "lane" } else { "status" },
            "props": { "items": [{ "id": "item-1", "state": "active" }] }
        });
        conn.execute(
            "INSERT INTO board_live_blocks
                    (room_id, block_id, lane, body_json, last_event_seq,
                     last_event_at_ms, retired)
                 VALUES (?1, ?2, ?3, ?4, 1, 1, ?5)",
            params![room_id, block_id, lane, body.to_string(), retired],
        )
        .unwrap();
    };
    insert_block("lane-one", "lanes", 0);
    insert_block("status", "status", 0);

    let reference = "item:agent-1/item-1";
    assert!(board_item_target(&conn, "agent-1/item-1")
        .unwrap()
        .is_some());
    let decoration = resolve_lane_ref(
        &conn,
        &RoomIdentity::new("opencode", "owner"),
        Some(reference),
    )
    .unwrap();
    assert_eq!(decoration.state, BoardLaneRefState::Pending);

    // A retired lane holding the same item text leaves the live copy the target.
    insert_block("lane-retired", "lanes", 1);
    let (block, _) = board_item_target(&conn, "agent-1/item-1")
        .unwrap()
        .expect("live copy wins over a retired one");
    assert_eq!(block.block_id, "lane-one");
    let decoration = resolve_lane_ref(
        &conn,
        &RoomIdentity::new("opencode", "owner"),
        Some(reference),
    )
    .unwrap();
    assert_eq!(decoration.state, BoardLaneRefState::Pending);

    // Two live copies are ambiguous.
    insert_block("lane-two", "lanes", 0);
    assert!(board_item_target(&conn, "agent-1/item-1")
        .unwrap()
        .is_none());
    let decoration = resolve_lane_ref(
        &conn,
        &RoomIdentity::new("opencode", "owner"),
        Some(reference),
    )
    .unwrap();
    assert_eq!(decoration.state, BoardLaneRefState::Unknown);

    // With every copy retired, the wait reads as ended.
    conn.execute(
        "UPDATE board_live_blocks SET retired = 1 WHERE room_id = ?1",
        params![room_id],
    )
    .unwrap();
    let decoration = resolve_lane_ref(
        &conn,
        &RoomIdentity::new("opencode", "owner"),
        Some(reference),
    )
    .unwrap();
    assert_eq!(decoration.state, BoardLaneRefState::Terminal);
}
