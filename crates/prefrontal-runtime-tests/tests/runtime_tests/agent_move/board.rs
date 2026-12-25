use super::carried_content::{destination, export, file, next_frame, stream};
use super::incoming::{receive, two_stores, Receiver};
use super::release::{release_request, BOX_B};
use super::*;
use prefrontal_core::ask::types::RecordAskInput;
use prefrontal_core::rooms::types::{BoardPostInput, BoardUpdateInput, RoomIdentity};
use rusqlite::{params, types::Value as SqlValue};
use std::collections::{BTreeMap, BTreeSet};

const ASK_FILE: &str = "art_00000000000000a3";

fn status() -> BoardPostInput {
    serde_json::from_value(json!({
        "lane":"status", "kind":"status", "blockId":"status.main", "sendId":"status-1",
        "props":{"text":"Ready for review"}, "now":10,
    }))
    .unwrap()
}

fn update(rig: &Rig, owner: &RoomIdentity, now: i64, ops: Vec<Value>) -> Vec<Value> {
    rig.store
        .board_owner_update(
            owner,
            &BoardUpdateInput {
                ops,
                now: Some(now),
            },
        )
        .unwrap()
        .results
}

fn replace_lane(rig: &Rig, owner: &RoomIdentity, lane: Value) -> Value {
    let response = &update(rig, owner, 11, vec![json!({"op":"lane", "lane":lane})])[0];
    assert!(response.get("result").is_some(), "{response}");
    response["result"].clone()
}

// Read the persisted rows independently of the exporter, including history and receipts.
fn board_rows(rig: &Rig, agent: &str) -> BTreeMap<&'static str, Vec<Vec<SqlValue>>> {
    let c = rig.conn();
    [
        ("board", "agent"),
        ("board_seen", "agent"),
        ("board_block", "block_id"),
        ("board_lane", "id"),
        ("board_item", "id"),
        ("board_reserved_id", "id"),
        ("board_lane_attachment", "lane_id,position"),
        ("board_held_post", "op_seq"),
        ("board_request_receipt", "send_id"),
        ("board_change_log", "seq,ordinal"),
    ]
    .into_iter()
    .map(|(table, order)| {
        let mut query = c
            .prepare(&format!(
                "SELECT * FROM {table} WHERE agent=?1 ORDER BY {order}"
            ))
            .unwrap();
        let columns = query.column_count();
        let rows = query
            .query_map([agent], |r| (0..columns).map(|i| r.get(i)).collect())
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        (table, rows)
    })
    .collect()
}

fn scalar(rig: &Rig, sql: &str) -> i64 {
    rig.conn().query_row(sql, [], |r| r.get(0)).unwrap()
}

fn name_retired_board_table(door: &Door, include_row: bool) {
    fn frame(out: &mut Vec<u8>, value: &Value) {
        let body = serde_json::to_vec(value).unwrap();
        out.extend_from_slice(&(body.len() as u64).to_be_bytes());
        out.extend_from_slice(&body);
    }
    let bytes = stream(door);
    let mut remaining = bytes.as_slice();
    let mut header: Value = serde_json::from_slice(next_frame(&mut remaining)).unwrap();
    let row_count = header["counts"]
        .as_object()
        .unwrap()
        .values()
        .map(|n| n.as_u64().unwrap())
        .sum::<u64>();
    header["counts"]["board_cutover_identity"] = json!(u8::from(include_row));
    let mut edited = Vec::new();
    frame(&mut edited, &header);
    let rows = remaining;
    for _ in 0..row_count {
        next_frame(&mut remaining);
    }
    edited.extend_from_slice(&rows[..rows.len() - remaining.len()]);
    if include_row {
        frame(
            &mut edited,
            &json!({"table":"board_cutover_identity","row":{
                "agent":AGENT,"room_id":"old-room","block_id":"old-block",
                "legacy_key":"old-key","ordinal":0,"assigned_id":"assigned-id"
            }}),
        );
    }
    edited.extend_from_slice(remaining);
    *door.0.lock().unwrap() = edited.iter().map(|byte| format!("{byte:02x}")).collect();
}

#[tokio::test]
async fn board_move_accepts_empty_retired_table_in_older_package() {
    let (a, b) = two_stores();
    a.store
        .board_owner_post(&RoomIdentity::new("pi", "session"), &status())
        .unwrap();
    let (_, door) = export(&a, CUT).await;
    name_retired_board_table(&door, false);
    let runner = Receiver::new(&b);
    receive(&b, &door, &runner, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(&b, &door, &runner, "agent_data.activate", CUT)
        .await
        .unwrap();
    assert_eq!(board_rows(&b, AGENT), board_rows(&a, AGENT));
}

#[tokio::test]
async fn board_move_refuses_older_package_with_retired_rows_before_staging() {
    let (a, b) = two_stores();
    a.store
        .board_owner_post(&RoomIdentity::new("pi", "session"), &status())
        .unwrap();
    let (_, door) = export(&a, CUT).await;
    name_retired_board_table(&door, true);
    let runner = Receiver::new(&b);
    let refusal = receive(&b, &door, &runner, "agent_data.import", CUT)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, RefusalCode::IncompatibleVersion);
    assert!(b.store.agent_move_incoming(CUT).unwrap().is_none());
    assert!(board_rows(&b, AGENT).values().all(Vec::is_empty));
    assert_eq!(
        scalar(&a, "SELECT count(*) FROM board WHERE agent='head'"),
        1
    );
}

fn seed_board_metadata(rig: &Rig, lane_id: &str) {
    rig.conn()
        .execute(
            "INSERT INTO board_lane_attachment(agent,lane_id,position,attachment_id) VALUES('head',?1,0,'ct_fixture')",
            [lane_id],
        )
        .unwrap();
    rig.sql("INSERT INTO board_seen(agent,seen_seq) VALUES('head',1) ON CONFLICT(agent) DO UPDATE SET seen_seq=excluded.seen_seq;
        INSERT INTO board_reserved_id(agent,id,occurrence_key) VALUES('head','ambiguous-id','old-occurrence');
        INSERT INTO board_reserved_id(agent,id) VALUES('head','it_0000000000000001');
        INSERT INTO board_held_post(agent,op_seq,lane,kind,text,props,at,actor)
            VALUES('head',0,'status',NULL,'Held legacy post',NULL,1,'{}');");
}

#[test]
fn board_move_covers_agent_tables_and_copies_all_columns() {
    const STAY_LOCAL: &[&str] = &[
        "board_change_pending",         // Queues local change-feed updates.
        "board_change_seq",             // Cursor into this store's change feed.
        "board_dependency",             // Indexes dependencies against this store's board inputs.
        "board_enforcement_state",      // Tracks host-session idle transitions and wake throttling.
        "board_generation_dirty_owner", // Queues local owner invalidations.
        "board_generation_pending",     // Queues invalidations from local dependency writes.
        "board_generation_state",       // The validator incarnation belongs to this store.
        "board_live_blocks",            // Room projections belong to this store.
        "board_live_set_cleanup_state", // Tracks cleanup of legacy room projections.
        "board_owner_generation",       // Validates this store's cached board rendering.
        "board_send_ids",               // Deduplicates posts on local board rooms.
    ];
    let rig = Rig::new();
    let owner = RoomIdentity::new("pi", "session");
    rig.store.board_owner_post(&owner, &status()).unwrap();
    let lane = replace_lane(
        &rig,
        &owner,
        json!({"title":"Review", "status":"active", "items":[{"text":"Inspect patch", "state":"active"}]}),
    );
    seed_board_metadata(&rig, lane["blockId"].as_str().unwrap());

    let mut schema = BTreeMap::<String, BTreeSet<String>>::new();
    let conn = rig.conn();
    let mut columns = conn
        .prepare(
            "SELECT t.name, c.name
             FROM sqlite_master AS t JOIN pragma_table_xinfo(t.name) AS c
             WHERE t.type='table' AND (t.name='board' OR t.name GLOB 'board_*')",
        )
        .unwrap();
    for pair in columns
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
    {
        let (table, column) = pair.unwrap();
        schema.entry(table).or_default().insert(column);
    }
    assert!(
        schema.contains_key("board"),
        "expected a migrated board schema"
    );

    // The real snapshot exercises the move roster and projection without duplicating either.
    let snapshot = rig
        .store
        .agent_move_snapshot(&rig.freeze())
        .unwrap()
        .unwrap();
    let mut moved = BTreeSet::new();
    for record in snapshot.records {
        let Some(columns) = schema.get(&record.table) else {
            continue;
        };
        let table = record.table.as_str();
        assert!(!STAY_LOCAL.contains(&table), "{table} must stay local");
        let payload: Value = serde_json::from_slice(&record.json).unwrap();
        let row = payload["row"].as_object().expect("move row object");
        assert_eq!(
            row.keys().collect::<BTreeSet<_>>(),
            columns.iter().collect(),
            "{table} columns"
        );
        moved.insert(record.table);
    }
    let not_moved: BTreeSet<_> = schema
        .keys()
        .filter(|table| !moved.contains(*table))
        .map(String::as_str)
        .collect();
    assert_eq!(
        not_moved,
        STAY_LOCAL.iter().copied().collect(),
        "every board table must be seeded and fully moved or explicitly kept local"
    );
}

#[tokio::test]
async fn board_records_and_history_move_by_agent_while_rooms_stay_local() {
    let (a, b) = (Rig::with_machine("source-machine"), destination());
    let owner = RoomIdentity::new("pi", "session");
    let status_receipt = a.store.board_owner_post(&owner, &status()).unwrap();
    let target = replace_lane(
        &a,
        &owner,
        json!({"title":"Review", "status":"active",
        "items":[{"text":"Inspect patch", "state":"active"}]}),
    );
    let target_id = target["items"][0]["id"].as_str().unwrap();
    let wait_ref = format!("item:head/{target_id}");
    let waiting = replace_lane(
        &a,
        &owner,
        json!({"title":"Ship", "status":"blocked",
        "items":[{"text":"Wait for review", "state":"blocked", "wait":{"ref": wait_ref}}]}),
    );
    let waiting_id = waiting["items"][0]["id"].as_str().unwrap();
    let ask: RecordAskInput = serde_json::from_value(json!({
        "recipientKind":"user", "askerSessionID":"session",
        "question":"Can we ship?", "askedAt":12,
    }))
    .unwrap();
    let filed = prefrontal_core::ask::store::AskStore::record(a.store.as_ref(), &ask).unwrap();
    let digest = file(&a, ASK_FILE, "other", b"Attachment to an ask");
    a.conn()
        .execute(
            "INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES(?1,0,?2)",
            params![filed.request_id, ASK_FILE],
        )
        .unwrap();
    seed_board_metadata(&a, target["blockId"].as_str().unwrap());
    a.sql("INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,min_quorum,
            start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,max_meeting_lifetime_ms,
            start_policy,created_at,updated_at,state_changed_at)
            VALUES('source-room','meeting','Stays on source','pi','session','planned',1,0,0,0,0,0,'manual',1,1,1);");
    b.sql("INSERT INTO board(agent) VALUES('other');");
    b.conn()
        .execute(
            "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
        VALUES('other',?1,'Other agent lane','active',1,0,1,0)",
            [&target["blockId"].as_str().unwrap()],
        )
        .unwrap();
    b.conn()
        .execute(
            "INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at)
        VALUES('other',?1,?2,0,'Other agent item','pending',1)",
            params![target_id, target["blockId"].as_str().unwrap()],
        )
        .unwrap();
    let expected = board_rows(&a, AGENT);
    assert!(
        expected.values().all(|rows| !rows.is_empty()),
        "seed every carried board table"
    );
    let other = board_rows(&b, "other");
    let (header, door) = export(&a, CUT).await;
    for (table, rows) in &expected {
        assert_eq!(header.counts.get(*table), Some(&rows.len()), "{table}");
    }
    for local in [
        "rooms",
        "room_events",
        "board_owner_generation",
        "board_change_seq",
    ] {
        assert!(!header.counts.contains_key(local), "{local} is local");
    }
    a.refcounts();
    b.refcounts();

    let a = a.restart();
    let post = a.store.board_owner_post(&owner, &status()).unwrap_err();
    assert_eq!(post.code.as_str(), "rate_limited");
    assert_eq!(post.retry_after_ms, Some(3_000));
    let item_patch =
        json!({"op":"item", "lane":waiting["blockId"], "item":waiting_id, "state":"done"});
    let refused = &update(&a, &owner, 13, vec![item_patch])[0]["refused"];
    assert_eq!(refused["code"], "rate_limited");
    assert_eq!(refused["retryAfterMs"], 3_000);
    assert_eq!(a.store.prune_board_receipts(i64::MAX).unwrap(), 0);
    let refused = a
        .conn()
        .execute("UPDATE board_item SET text='bypass' WHERE agent='head'", [])
        .unwrap_err();
    assert_eq!(
        prefrontal_core_store::CoreStoreErrorKind::of_driver_error(&refused),
        prefrontal_core_store::CoreStoreErrorKind::Refused(StoreRefusal::AgentMoveFrozen)
    );
    assert_eq!(board_rows(&a, AGENT), expected);
    a.sql(
        "INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
        VALUES('source-room',1,'room.post','session','{}',14);",
    );

    let runner = Receiver::new(&b);
    receive(&b, &door, &runner, "agent_data.import", CUT)
        .await
        .unwrap();
    assert!(board_rows(&b, AGENT).values().all(Vec::is_empty));
    a.refcounts();
    b.refcounts();
    receive(&b, &door, &runner, "agent_data.activate", CUT)
        .await
        .unwrap();
    assert_eq!(board_rows(&b, AGENT), expected);
    assert_eq!(board_rows(&b, "other"), other);
    let minted = prefrontal_core_store::board_records::with_fixture_ids(|| {
        prefrontal_core_store::board_records::mint_item_id(&b.conn(), AGENT).unwrap()
    });
    assert_eq!(minted, "it_0000000000000002");
    assert!(
        scalar(
            &b,
            "SELECT count(*) FROM board_owner_generation WHERE agent='head'"
        ) > 0
    );
    assert!(
        scalar(
            &b,
            "SELECT count(*) FROM board_change_seq WHERE agent_id='head'"
        ) > 0
    );
    let observed_wait: (String, i64) = b
        .conn()
        .query_row(
            "SELECT wait_ref,wait_since FROM board_item WHERE agent='head' AND id=?1",
            [waiting_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        (observed_wait.0.as_str(), observed_wait.1),
        (wait_ref.as_str(), 11)
    );
    let resolved = prefrontal_core_store::board_records::resolve_item(
        &b.conn(),
        wait_ref.strip_prefix("item:").unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        (resolved.id.as_str(), resolved.text.as_str()),
        (target_id, "Inspect patch")
    );
    assert_eq!(
        b.store.board_owner_post(&owner, &status()).unwrap(),
        status_receipt
    );
    assert_eq!(
        std::fs::read(crate::artifacts_v2::cas_path(&b.dir.join("files"), &digest)).unwrap(),
        b"Attachment to an ask"
    );
    a.refcounts();
    b.refcounts();

    let release = release_request(CUT, BOX_B);
    a.sql("CREATE TRIGGER test_refuse_release BEFORE INSERT ON agent_move_release BEGIN SELECT RAISE(ABORT,'injected'); END;");
    assert_eq!(
        a.call(&door, "agent_data.release", &release)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Unavailable
    );
    assert_eq!(board_rows(&a, AGENT), expected);
    assert_eq!(
        scalar(&a, "SELECT count(*) FROM agent_move_board_release"),
        0
    );
    a.refcounts();
    b.refcounts();
    a.sql("DROP TRIGGER test_refuse_release;");
    a.call(&door, "agent_data.release", &release).await.unwrap();
    assert!(board_rows(&a, AGENT).values().all(Vec::is_empty));
    let released = a.store.board_owner_post(&owner, &status()).unwrap_err();
    assert_eq!(released.code.as_str(), "invalid_state");
    assert!(released.message.contains(BOX_B));
    assert_eq!(released.retry_after_ms, None);
    assert_eq!(
        scalar(&a, "SELECT count(*) FROM agent_move_board_release"),
        0
    );
    assert_eq!(
        scalar(&a, "SELECT count(*) FROM rooms WHERE room_id='source-room'"),
        1
    );
    assert_eq!(
        scalar(
            &a,
            "SELECT count(*) FROM room_events WHERE room_id='source-room'"
        ),
        1
    );
    assert_eq!(
        scalar(&b, "SELECT count(*) FROM rooms WHERE room_id='source-room'"),
        0
    );
    assert_eq!(
        scalar(
            &b,
            "SELECT count(*) FROM room_events WHERE room_id='source-room'"
        ),
        0
    );
    let ordinary_delete = b
        .conn()
        .execute("DELETE FROM board_change_log WHERE agent='head'", [])
        .unwrap_err();
    assert!(ordinary_delete
        .to_string()
        .contains("board change log is append-only"));
    assert_eq!(board_rows(&b, AGENT), expected);
    assert!(a.store.artifact(ASK_FILE).unwrap().is_some());
    a.refcounts();
    b.refcounts();
}

#[tokio::test]
async fn board_move_rechecks_history_alternate_key_before_installing_rows() {
    let (a, b) = two_stores();
    let owner = RoomIdentity::new("pi", "session");
    a.store.board_owner_post(&owner, &status()).unwrap();
    let (_, door) = export(&a, CUT).await;
    let runner = Receiver::new(&b);
    receive(&b, &door, &runner, "agent_data.import", CUT)
        .await
        .unwrap();
    a.refcounts();
    b.refcounts();
    // History has its own key space and can exist before the destination has a board row.
    b.sql("INSERT INTO board_change_log(agent,seq,ordinal,subject_kind,subject_id,aspects,after_value,actor,occurred_at)
          VALUES('head',1,42,'block','status.main','[]','{}','{}',2);");
    let before = board_rows(&b, AGENT);
    let error = receive(&b, &door, &runner, "agent_data.activate", CUT)
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::LocalAdvanced);
    assert!(error.message.contains("conflicting board_change_log"));
    assert_eq!(board_rows(&b, AGENT), before);
    assert_eq!(
        scalar(
            &b,
            "SELECT count(*) FROM runner_head_binding WHERE agent_id='head'"
        ),
        0
    );
    a.refcounts();
    b.refcounts();
    receive(&b, &door, &runner, "agent_data.abort", CUT)
        .await
        .unwrap();
    a.call(&door, "agent_data.abort", &request(CUT))
        .await
        .unwrap();
    a.refcounts();
    b.refcounts();
}
