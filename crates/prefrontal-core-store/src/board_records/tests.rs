use prefrontal_core::rooms::BoardLaneItemState;

use super::*;

const AGENT: &str = "agent-a";

fn create_current_schema(conn: &Connection) {
    crate::baseline::test_install(conn);
}

fn fixture() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
    create_current_schema(&conn);
    put_board(&conn, AGENT, &Board::default()).unwrap();
    conn
}

fn lane(id: &str) -> Lane {
    Lane {
        id: id.into(),
        title: "Doing".into(),
        status: "in progress".into(),
        rev: 1,
        position: 0,
        updated_at: 20,
        last_seq: 1,
        owning_flow: None,
        retired_at: None,
    }
}

fn item(id: &str, position: i64) -> Item {
    Item {
        id: id.into(),
        lane_id: "ln_a".into(),
        position,
        text: "running tests".into(),
        state: BoardLaneItemState::Blocked,
        eta_ms: Some(30),
        follow_up: Some("tomorrow".into()),
        note_ref: Some("note-ref".into()),
        changed_at: 20,
        content_changed_at: Some(20),
        eta_pushback_count: 0,
        owning_flow: Some("flow-a".into()),
        retired_at: None,
        wait: Some(Wait {
            reference: Some("peer:agent-b".into()),
            on: "  Stored label ‽  ".into(),
            since: 11,
            declined_by: Some("agent-b".into()),
            declined_at: Some(13),
            declined_reason: Some("too busy".into()),
            resolution: Some("declined".into()),
            resolution_note: Some("try next week".into()),
            resolved_at: Some(14),
        }),
    }
}

fn block(id: &str, lane: BoardLane) -> Block {
    Block {
        block_id: id.into(),
        lane,
        kind: if lane == BoardLane::Status {
            "status"
        } else {
            "file"
        }
        .into(),
        props: "  {\n \"z\": [1e+02, \"\\u0030\"], \"a\": {\"x\":false}, \"z\": 4\n}\t".into(),
        rev: 2,
        updated_at: 21,
        last_seq: 2,
        retired_at: None,
    }
}

#[test]
fn typed_records_keep_wait_columns_and_exact_block_props() {
    let conn = fixture();
    let board = Board {
        op_seq: 27,
        turn_final_questions_without_ask: 3,
        nudges: 5,
        stale_chip_shown: 7,
        status_truncations: 9,
        health_present: true,
    };
    put_board(&conn, AGENT, &board).unwrap();
    assert_eq!(get_board(&conn, AGENT).unwrap(), Some(board));
    let lane = lane("ln_a");
    put_lane(&conn, AGENT, &lane).unwrap();
    assert_eq!(get_lane(&conn, AGENT, "ln_a").unwrap(), Some(lane.clone()));
    assert_eq!(list_lanes(&conn, AGENT).unwrap(), [lane]);
    let attachments = vec!["wi_z".into(), "ct_a".into(), "wi_z".into()];
    replace_attachments(&conn, AGENT, "ln_a", &attachments).unwrap();
    assert_eq!(list_attachments(&conn, AGENT, "ln_a").unwrap(), attachments);

    let mut later = item("it_a", 1);
    put_item(&conn, AGENT, &later).unwrap();
    let mut first = item("it_z", 0);
    first.wait.as_mut().unwrap().reference = None;
    put_item(&conn, AGENT, &first).unwrap();
    assert_eq!(
        list_items(&conn, AGENT, "ln_a").unwrap(),
        [first, later.clone()]
    );
    assert_eq!(get_item(&conn, AGENT, "it_a").unwrap(), Some(later.clone()));
    later.wait = None;
    put_item(&conn, AGENT, &later).unwrap();
    assert_eq!(get_item(&conn, AGENT, "it_a").unwrap(), Some(later));

    let artifact = block("switch-kind", BoardLane::Artifacts);
    put_block(&conn, AGENT, &artifact).unwrap();
    assert_eq!(
        get_block(&conn, AGENT, "switch-kind").unwrap(),
        Some(artifact)
    );
    let mut status = block("switch-kind", BoardLane::Status);
    status.props = "{ \"b\" : 2, \"a\" : 1 }".into();
    status.rev += 1;
    put_block(&conn, AGENT, &status).unwrap();
    assert_eq!(list_blocks(&conn, AGENT).unwrap(), [status]);
    assert!(put_block(&conn, AGENT, &block("other-status", BoardLane::Status)).is_err());
    assert!(put_block(&conn, AGENT, &block("ln_a", BoardLane::Artifacts)).is_err());
}

#[test]
fn item_index_covers_retired_rows_and_reserved_ids_cannot_be_held() {
    let conn = fixture();
    put_lane(&conn, AGENT, &lane("ln_a")).unwrap();
    put_lane(&conn, AGENT, &lane("ln_b")).unwrap();
    let mut old = item("abcdef12", 0);
    old.retired_at = Some(25);
    put_item(&conn, AGENT, &old).unwrap();

    let mut moved = item("abcdef12", 0);
    moved.lane_id = "ln_b".into();
    assert!(put_item(&conn, AGENT, &moved).is_err());
    assert!(conn
        .execute(
            "INSERT INTO board_item (agent, id, lane_id, position, text, state, changed_at)
         VALUES (?1, 'abcdef12', 'ln_b', 0, 'same id', 'active', 30)",
            [AGENT],
        )
        .is_err());
    assert_eq!(
        get_item(&conn, AGENT, "abcdef12").unwrap(),
        Some(old.clone())
    );
    assert!(reserve_item_id(&conn, AGENT, "abcdef12").is_err());
    conn.execute(
        "DELETE FROM board_item WHERE agent = ?1 AND id = 'abcdef12'",
        [AGENT],
    )
    .unwrap();
    reserve_item_id(&conn, AGENT, "abcdef12").unwrap();
    assert!(put_item(&conn, AGENT, &old).is_err());
    assert_eq!(get_item(&conn, AGENT, "abcdef12").unwrap(), None);

    let minted = mint_item_id(&conn, AGENT).unwrap();
    let hex = minted.strip_prefix("it_").unwrap();
    assert_eq!(hex.len(), 16);
    assert!(hex.bytes().all(|b| b.is_ascii_hexdigit()));
}

#[test]
fn history_id_collisions_take_smallest_free_suffix_and_replay_it() {
    const INITIAL: &str = "ih_84ed3113aae2";
    const SUFFIX_1: &str = "ih_d63e734f7423";
    const SUFFIX_2: &str = "ih_69343284c2e2";
    let occurrence = OccurrenceKey {
        room_id: "room-1",
        block_id: "block-2",
        legacy_key: "~abcdef12",
        start_ordinal: 3,
        start_seq: 15,
    };
    assert_eq!(
        occurrence.canonical(),
        "room-1\x1fblock-2\x1f~abcdef12\x1f3\x1f15"
    );

    let mut conn = fixture();
    let mut retired = block(INITIAL, BoardLane::Artifacts);
    retired.retired_at = Some(10);
    put_block(&conn, AGENT, &retired).unwrap();
    put_board(&conn, "agent-b", &Board::default()).unwrap();
    assert_eq!(
        reserve_history_item_id(&conn, "agent-b", occurrence).unwrap(),
        INITIAL
    );
    assert_eq!(
        reserve_history_item_id(&conn, AGENT, occurrence).unwrap(),
        SUFFIX_1
    );

    // Occupy the first suffix for a different occurrence and try again on a
    // clean agent with the same initial collision.
    let agent = "agent-c";
    put_board(&conn, agent, &Board::default()).unwrap();
    put_block(&conn, agent, &retired).unwrap();
    conn.execute(
        "INSERT INTO board_reserved_id (agent, id, occurrence_key) VALUES (?1, ?2, 'other')",
        params![agent, SUFFIX_1],
    )
    .unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(
        reserve_history_item_id(&tx, agent, occurrence).unwrap(),
        SUFFIX_2
    );
    tx.rollback().unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(
        reserve_history_item_id(&tx, agent, occurrence).unwrap(),
        SUFFIX_2
    );
    tx.commit().unwrap();
    assert_eq!(
        reserve_history_item_id(&conn, agent, occurrence).unwrap(),
        SUFFIX_2
    );
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM board_reserved_id WHERE agent = ?1",
            [agent],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 2);
}

fn lane_change(before: Option<Lane>, lane: Lane, supersedes: Option<i64>) -> Change {
    Change::Lane {
        aspects: if before.is_some() {
            [LaneAspect::Revised].into()
        } else {
            [LaneAspect::Created].into()
        },
        before: before.map(|lane| LaneValue {
            lane,
            attachments: vec!["wi_1".into()],
        }),
        after: Revision {
            value: LaneValue {
                lane,
                attachments: vec!["wi_1".into()],
            },
            supersedes,
        },
    }
}

fn block_change(id: &str, lane: BoardLane, retired: bool) -> Change {
    let old = block(id, lane);
    let after = Block {
        retired_at: retired.then_some(100),
        rev: old.rev + 1,
        updated_at: 100,
        last_seq: 20,
        ..old.clone()
    };
    Change::Block {
        aspects: if retired {
            [BlockAspect::Retired].into()
        } else {
            [BlockAspect::Posted].into()
        },
        before: Some(old),
        after: Revision {
            value: after,
            supersedes: Some(2),
        },
    }
}

#[test]
fn changes_round_trip_in_seq_and_subject_order_not_time_or_insert_order() {
    let conn = fixture();
    let old = Lane {
        last_seq: 10,
        updated_at: 200,
        ..lane("ln_a")
    };
    let revised = Lane {
        last_seq: 20,
        updated_at: 100,
        rev: 2,
        ..old.clone()
    };
    let previous = item("it_z", 2);
    let patched = Item {
        eta_ms: Some(400),
        state: BoardLaneItemState::Done,
        ..previous.clone()
    };
    let expected = vec![
        lane_change(Some(old.clone()), revised, Some(10)),
        Change::Item {
            aspects: [ItemAspect::Created].into(),
            before: None,
            after: Some(item("it_new", 0)),
        },
        Change::Item {
            aspects: [ItemAspect::State, ItemAspect::Eta].into(),
            before: Some(previous),
            after: Some(patched),
        },
        Change::Item {
            aspects: [ItemAspect::Dropped].into(),
            before: Some(item("it_y", 0)),
            after: None,
        },
        Change::Item {
            aspects: [ItemAspect::Dropped].into(),
            before: Some(item("it_x", 1)),
            after: None,
        },
        block_change("status-b", BoardLane::Status, true),
        block_change("status-z", BoardLane::Status, true),
        block_change("status-a", BoardLane::Status, false),
        block_change("artifact-b", BoardLane::Artifacts, true),
        block_change("artifact-z", BoardLane::Artifacts, true),
        block_change("artifact-a", BoardLane::Artifacts, false),
    ];
    let actor = Actor::Agent {
        agent: AGENT.into(),
        session: "new-head".into(),
    };
    append_changes(
        &conn,
        AGENT,
        ChangeOp {
            seq: 20,
            origin: Origin::Native,
            actor: actor.clone(),
            occurred_at: 100,
            changes: expected.iter().rev().cloned().collect(),
        },
    )
    .unwrap();

    // Conversion runs after native edits may already have written higher seqs.
    let imported = ChangeEntry {
        seq: 10,
        ordinal: 0,
        origin: Origin::Legacy {
            room_id: "legacy-room".into(),
            seq: 10,
        },
        actor: Actor::Legacy {
            author_kind: "member-literal".into(),
            author_harness: Some("old-harness".into()),
            author_session_id: Some("old-session".into()),
        },
        occurred_at: 200,
        change: lane_change(None, old, None),
    };
    append_changes(
        &conn,
        AGENT,
        ChangeOp {
            seq: imported.seq,
            origin: imported.origin.clone(),
            actor: imported.actor.clone(),
            occurred_at: imported.occurred_at,
            changes: vec![imported.change.clone()],
        },
    )
    .unwrap();

    let entries = read_changes(&conn, AGENT).unwrap();
    assert_eq!(entries.first(), Some(&imported));
    assert_eq!(entries.len(), expected.len() + 1);
    for (ordinal, (entry, change)) in entries.iter().skip(1).zip(expected).enumerate() {
        assert_eq!(
            *entry,
            ChangeEntry {
                seq: 20,
                ordinal: ordinal as i64,
                origin: Origin::Native,
                actor: actor.clone(),
                occurred_at: 100,
                change,
            }
        );
    }
    assert_eq!(
        read_subject_changes(&conn, AGENT, SubjectKind::Lane, "ln_a").unwrap(),
        entries[..2]
    );
}

#[test]
fn log_rejects_duplicate_subjects_and_cannot_be_replaced_or_edited() {
    let conn = fixture();
    let one = lane_change(None, lane("ln_a"), None);
    let op = ChangeOp {
        seq: 1,
        origin: Origin::Native,
        actor: Actor::System,
        occurred_at: 10,
        changes: vec![one.clone()],
    };
    let duplicate = ChangeOp {
        changes: vec![one.clone(), one],
        ..op.clone()
    };
    assert!(append_changes(&conn, AGENT, duplicate).is_err());
    assert!(read_changes(&conn, AGENT).unwrap().is_empty());

    append_changes(&conn, AGENT, op).unwrap();
    let entries = read_changes(&conn, AGENT).unwrap();
    assert_eq!(entries.len(), 1);
    assert!(conn
        .execute("UPDATE board_change_log SET occurred_at = 50", [])
        .is_err());
    assert!(conn.execute("DELETE FROM board_change_log", []).is_err());
    assert!(conn
        .execute(
            "INSERT OR REPLACE INTO board_change_log
         SELECT agent, seq, ordinal, subject_kind, subject_id, aspects, before_value, after_value,
                source_room_id, source_seq, actor, 50 FROM board_change_log",
            [],
        )
        .is_err());
    assert!(conn.execute(
        "INSERT INTO board_change_log
         SELECT agent, seq, ordinal + 1, subject_kind, subject_id, aspects, before_value, after_value,
                source_room_id, source_seq, actor, occurred_at FROM board_change_log", [],
    ).is_err());
    assert_eq!(read_changes(&conn, AGENT).unwrap(), entries);
}
