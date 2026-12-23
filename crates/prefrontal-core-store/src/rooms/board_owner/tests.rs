use super::*;
use crate::agent_registry::{AgentResidence, AgentRole};
use crate::ScratchDir;

mod lane_writes;

fn boot() -> AlfonsoCoreStore {
    let dir = ScratchDir::new("native-board-owner");
    let descriptor =
        crate::dev_descriptor("native-board-owner", dir.join("store.db").to_string_lossy());
    AlfonsoCoreStore::open(&descriptor)
        .unwrap()
        .with_test_scratch(dir)
}

fn agent(store: &AlfonsoCoreStore, name: &str, session: &str, role: AgentRole) -> String {
    let id = format!("ag_{name}");
    store
        .seed_board_boot_agent_for_tests(&id, session, role)
        .unwrap();
    id
}

fn write(store: &AlfonsoCoreStore, f: impl FnOnce(&Connection) -> rusqlite::Result<()>) {
    store
        .with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            f(&tx)?;
            tx.commit()
        })
        .unwrap();
}

fn owner(session: &str) -> RoomIdentity {
    RoomIdentity::new("opencode", session)
}

fn post(lane: &str, id: &str, send: &str, rev: Option<i64>, now: i64) -> BoardPostInput {
    serde_json::from_value(json!({
        "lane": lane, "kind": if lane == "status" { "status" } else { "link" },
        "props": {"text":id}, "blockId": id, "sendId": send, "rev": rev, "now": now,
    }))
    .unwrap()
}

fn scalar(store: &AlfonsoCoreStore, sql: &str) -> i64 {
    store
        .with_read(|conn| conn.query_row(sql, [], |r| r.get(0)))
        .unwrap()
}

#[test]
fn native_owner_uses_current_head_and_refuses_worker_managed_and_shared_sessions() {
    let store = boot();
    let id = agent(&store, "owner", "old-head", AgentRole::Head);
    let old = owner("old-head");
    assert!(store.register_board_owner(&old, 1).unwrap());
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board"), 0);
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM rooms"), 0);
    store.authorize_board_tool_show(&old).unwrap();
    let request = post("status", "status.main", "send", None, 2);
    store.board_owner_post(&old, &request).unwrap();

    let prior = store
        .get_agent_row(&id)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let moved = AgentResidence {
        address_json: json!({"server":"server","session":"new-head","version":1}).to_string(),
        epoch: prior.epoch + 1,
        ..prior.clone()
    };
    store
        .set_runner_head_residence(&id, Some(&prior), &moved, 3)
        .unwrap();
    agent(&store, "assistant", "assistant", AgentRole::Assistant);
    agent(&store, "hired", "hired", AgentRole::Hiree);
    agent(&store, "managed", "managed", AgentRole::Head);
    agent(&store, "shared1", "shared", AgentRole::Head);
    agent(&store, "shared2", "shared", AgentRole::Hiree);
    write(&store, |tx| {
        tx.execute("INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated) VALUES('bg_manage','managed','pending',1,1)", [])?;
        Ok(())
    });
    let change_before = store.board_change_snapshot().unwrap();
    for non_head in [old, owner("assistant"), owner("managed"), owner("shared")] {
        for refusal in [
            store.authorize_board_tool_show(&non_head).unwrap_err(),
            store.board_owner_post(&non_head, &request).unwrap_err(),
        ] {
            assert_eq!(refusal.code, RoomStoreErrorCode::Forbidden, "{non_head:?}");
            assert!(refusal
                .message
                .starts_with("Only this agent's current head session"));
        }
        assert!(
            !store.register_board_owner(&non_head, 4).unwrap(),
            "{non_head:?}"
        );
        assert_eq!(
            store
                .board_owner_counters(
                    &non_head,
                    &BoardEnforcementCountersInput {
                        send_id: "counter".into(),
                        now: Some(4),
                        turn_final_questions_without_ask: 1,
                        rung3_nudges: 0,
                    }
                )
                .unwrap(),
            BoardEnforcementCountersOutcome {
                seq: 0,
                question_leak_recorded: false
            }
        );
    }
    assert_eq!(store.board_change_snapshot().unwrap(), change_before);
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board"), 1);
    assert_eq!(scalar(&store, "SELECT op_seq FROM board"), 1);
    assert_eq!(
        scalar(&store, "SELECT COUNT(*) FROM board_request_receipt"),
        1
    );
    assert_eq!(
        store
            .board_owner_post(&owner("new-head"), &request)
            .unwrap()["seq"],
        1
    );
    let hired = owner("hired");
    assert!(store.register_board_owner(&hired, 4).unwrap());
    store.authorize_board_tool_show(&hired).unwrap();
    assert_eq!(store.board_owner_post(&hired, &request).unwrap()["seq"], 1);
}

#[test]
fn native_batch_rolls_back_a_refused_op_and_replays_before_revision_or_target_checks() {
    let store = boot();
    let agent = agent(&store, "head", "head", AgentRole::Head);
    let owner = owner("head");
    let operations = vec![
        json!({"op":"post","lane":"status","kind":"status","blockId":"max","rev":i64::MAX,"props":{},"sendId":"max"}),
        json!({"op":"post","lane":"status","kind":"status","blockId":"lost","props":{},"sendId":"lost"}),
        json!({"op":"post","lane":"artifacts","kind":"link","blockId":"leaf","rev":1,"props":{},"sendId":"leaf"}),
        json!({"op":"retire","blockId":"leaf","sendId":"retire"}),
    ];
    let batch = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: operations.clone(),
                now: Some(10),
            },
        )
        .unwrap();
    assert_eq!(batch.refused_count, 1);
    assert_eq!(batch.results[0]["result"]["seq"], 1);
    assert!(batch.results[1]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("used every revision number"));
    assert_eq!(batch.results[2]["result"]["seq"], 2);
    assert_eq!(
        batch.results[3]["result"],
        json!({"seq":3,"blockId":"leaf","rev":2,"superseded":true})
    );
    let replay = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: operations,
                now: Some(11),
            },
        )
        .unwrap();
    assert_eq!(batch, replay);
    assert_eq!(
        scalar(&store, "SELECT COUNT(*) FROM board_request_receipt"),
        3
    );
    store
        .with_read(|conn| {
            let blocks = records::list_blocks(conn, &agent)?;
            assert_eq!(
                blocks
                    .iter()
                    .map(|b| (b.block_id.as_str(), b.last_seq, b.retired_at))
                    .collect::<Vec<_>>(),
                vec![("max", 1, None), ("leaf", 3, Some(10))]
            );
            let log = records::read_changes(conn, &agent)?;
            assert_eq!(
                log.iter().map(|entry| entry.seq).collect::<Vec<_>>(),
                [1, 2, 3]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn native_posts_supersede_across_kinds_and_keep_status_and_artifact_caps() {
    let store = boot();
    let agent = agent(&store, "head", "head", AgentRole::Head);
    let owner = owner("head");
    let first = store
        .board_owner_post(
            &owner,
            &post("artifacts", "shared-id", "artifact", Some(4), 10),
        )
        .unwrap();
    assert_eq!(
        first,
        json!({"seq":1,"blockId":"shared-id","rev":4,"superseded":false})
    );
    assert!(store
        .board_owner_post(
            &owner,
            &post("status", "shared-id", "stale-rev", Some(4), 11)
        )
        .is_err());
    let revised = store
        .board_owner_post(&owner, &post("status", "shared-id", "status", Some(5), 12))
        .unwrap();
    assert_eq!(
        revised,
        json!({"seq":2,"blockId":"shared-id","rev":5,"superseded":true})
    );
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board_block"), 1);
    store
        .board_owner_post(&owner, &post("status", "second", "second", None, 13))
        .unwrap();
    write(&store, |tx| {
        tx.execute("INSERT INTO board_lane (agent,id,title,status,rev,position,updated_at,last_seq) VALUES (?1,'lane','lane','active',1,0,13,3)", [&agent])?;
        Ok(())
    });
    let collision = store
        .board_owner_post(&owner, &post("artifacts", "lane", "collision", None, 14))
        .unwrap_err();
    assert!(collision
        .message
        .starts_with("That block id belongs to a lane"));
    for n in 0..=ARTIFACT_LIVE_CAP {
        let id = format!("artifact-{n}");
        store
            .board_owner_post(&owner, &post("artifacts", &id, &id, None, 15 + n))
            .unwrap();
    }
    assert_eq!(
        scalar(
            &store,
            "SELECT COUNT(*) FROM board_block WHERE lane='status' AND retired_at IS NULL"
        ),
        1
    );
    assert_eq!(
        scalar(
            &store,
            "SELECT COUNT(*) FROM board_block WHERE lane='artifacts' AND retired_at IS NULL"
        ),
        ARTIFACT_LIVE_CAP
    );
    store.with_read(|conn| {
        let changes = records::read_changes(conn, &agent)?;
        let last_seq = 4 + ARTIFACT_LIVE_CAP;
        let last = &changes[changes.len()-2..];
        assert!(matches!( &last[0].change, Change::Block { aspects, after, .. }
            if aspects.contains(&BlockAspect::Retired) && after.value.block_id == "artifact-0" && after.value.last_seq == last_seq));
        assert!(matches!( &last[1].change, Change::Block { aspects, after, .. }
            if aspects.contains(&BlockAspect::Posted) && after.value.last_seq == last_seq));
        Ok(())
    }).unwrap();
}

#[test]
fn native_held_posts_keep_lane_clamp_rev_and_receipts_without_blocks_or_log() {
    let store = boot();
    agent(&store, "head", "head", AgentRole::Head);
    let owner = owner("head");
    for (i, (lane, body, rev)) in [
        (
            "status",
            json!({"text":"x".repeat(STATUS_TEXT_MAX_BYTES + 1)}),
            None,
        ),
        ("artifacts", json!({"text":"artifact description"}), None),
        (
            "artifacts",
            json!({"kind":"link","props":{"href":"example.org"},"rev":7}),
            Some(7),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut body = body;
        body["lane"] = json!(lane);
        body["sendId"] = json!(format!("held-{i}"));
        let request = serde_json::from_value(body).unwrap();
        let expected = json!({"seq":i+1,"blockId":null,"rev":rev,"superseded":false});
        assert_eq!(store.board_owner_post(&owner, &request).unwrap(), expected);
        assert_eq!(store.board_owner_post(&owner, &request).unwrap(), expected);
    }
    assert_eq!(
        scalar(
            &store,
            "SELECT status_truncations FROM board WHERE health_present"
        ),
        1
    );
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board_block"), 0);
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board_change_log"), 0);
    assert_eq!(
        scalar(
            &store,
            "SELECT LENGTH(CAST(text AS BLOB)) FROM board_held_post WHERE lane='status'"
        ),
        STATUS_TEXT_MAX_BYTES as i64
    );
    assert_eq!(
        scalar(
            &store,
            "SELECT COUNT(*) FROM board_held_post WHERE lane='artifacts'"
        ),
        2
    );
    assert_eq!(
        scalar(&store, "SELECT COUNT(*) FROM board_request_receipt"),
        3
    );
}

#[test]
fn native_receipt_expiry_does_not_slide_and_prune_releases_the_writer_between_batches() {
    let store = boot();
    let agent = agent(&store, "head", "head", AgentRole::Head);
    let owner = owner("head");
    let now = 100;
    let mut input = post("artifacts", "original", "receipt", None, now);
    let first = store.board_owner_post(&owner, &input).unwrap();
    input.now = Some(now + RECEIPT_WINDOW_MS - 1);
    assert_eq!(store.board_owner_post(&owner, &input).unwrap(), first);
    input.block_id = Some("conflict".into());
    assert!(store
        .board_owner_post(&owner, &input)
        .unwrap_err()
        .message
        .contains("different"));
    let after = now + RECEIPT_WINDOW_MS + 1;
    input.now = Some(after);
    input.block_id = Some("original".into());
    assert_eq!(store.board_owner_post(&owner, &input).unwrap()["seq"], 2);
    assert_eq!(
        scalar(&store, "SELECT written_at FROM board_request_receipt"),
        after
    );
    input.block_id = Some("conflict".into());
    input.now = Some(after + RECEIPT_WINDOW_MS);
    assert_eq!(store.board_owner_post(&owner, &input).unwrap()["seq"], 3);
    write(&store, |tx| {
        let mut stmt =
            tx.prepare("INSERT INTO board_request_receipt VALUES (?1, ?2, '', ?3, '{}')")?;
        for i in 0..=RECEIPT_PRUNE_BATCH {
            stmt.execute(params![agent, format!("expired-{i}"), after])?;
        }
        Ok(())
    });
    let prune_now = after + RECEIPT_WINDOW_MS;
    let before = store.writer_access_call_count();
    assert_eq!(
        store.prune_board_receipts(prune_now).unwrap(),
        RECEIPT_PRUNE_BATCH as usize + 1
    );
    assert_eq!(store.writer_access_call_count() - before, 2);
    assert_eq!(
        scalar(&store, "SELECT COUNT(*) FROM board_request_receipt"),
        1
    );
    assert_eq!(
        scalar(
            &store,
            "SELECT COUNT(*) FROM board_request_receipt WHERE send_id='receipt'"
        ),
        1
    );
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board_change_log"), 3);
}

#[test]
fn native_ask_writes_only_an_ask_board_sequence_and_replayable_outcome() {
    let store = boot();
    agent(&store, "head", "head", AgentRole::Head);
    let owner = owner("head");
    let input: RecordAskInput = serde_json::from_value(json!({
        "recipientKind":"user","askerSessionID":"head","question":"Proceed?","askedAt":3,
    }))
    .unwrap();
    let fingerprint = request_fingerprint(json!({"operation":"board.ask","ask":input}));
    let first = store
        .board_owner_ask(&owner, &input, "ask-send", &fingerprint, 12)
        .unwrap();
    assert_eq!(first.seq, 1);
    assert_eq!(first.block_id, format!("ask-{}", first.request_id));
    assert_eq!(
        store
            .board_owner_ask(&owner, &input, "ask-send", &fingerprint, 13)
            .unwrap(),
        first
    );
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM ask_requests"), 1);
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board_block"), 0);
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board_change_log"), 0);
    assert_eq!(
        scalar(&store, "SELECT written_at FROM board_request_receipt"),
        12
    );
    let text: String = store
        .with_read(|conn| {
            conn.query_row("SELECT outcome FROM board_request_receipt", [], |row| {
                row.get(0)
            })
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap(),
        json!({"requestId":first.request_id,"blockId":first.block_id,"seq":1})
    );
}
