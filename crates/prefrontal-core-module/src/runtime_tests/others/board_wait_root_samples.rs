use super::{check_board_wire_samples, marked_board_rig, SAMPLE_NOW};
use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
use prefrontal_core::rooms::{BoardUpdateInput, RoomIdentity};
use prefrontal_core_store::agent_registry::AgentRole;
use serde_json::{json, Value};

const WAITER: &str = "ag_root_waiter";
const BRIDGE: &str = "ag_root_bridge";
const LEAF: &str = "ag_root_leaf";
const ASK: &str = "ask_board_root_sample";
const QUESTION: &str = "Which release window works for you?";
const DROP_AT: i64 = SAMPLE_NOW + 25;

fn seed(store: &crate::SharedStore) {
    for (agent, session) in [(WAITER, "ses_waiter"), (BRIDGE, "ses_bridge"), (LEAF, "ses_leaf")] {
        store.seed_board_boot_agent_for_tests(agent, session, AgentRole::Head).unwrap();
    }
    let ask: RecordAskInput = serde_json::from_value(json!({
        "requestID": ASK, "recipientKind": "user", "askerSessionID": "ses_leaf",
        "question": QUESTION, "askedAt": SAMPLE_NOW - 5_000,
    })).unwrap();
    store.record(&ask).unwrap();
    store.with_board_write_for_test(|conn| {
        for (agent, lane, title) in [
            (WAITER, "ln_0000000000000001", "Release dependencies"),
            (BRIDGE, "ln_0000000000000002", "Release tasks"),
            (LEAF, "ln_0000000000000003", "Release calendar"),
        ] {
            conn.execute("INSERT INTO board(agent,op_seq) VALUES(?1,1)", [agent])?;
            conn.execute(
                "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
                 VALUES(?1,?2,?3,'Waiting',1,0,?4,1)",
                rusqlite::params![agent, lane, title, SAMPLE_NOW],
            )?;
        }
        conn.execute(
            "INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since) VALUES
             (?1,'it_0000000000000001','ln_0000000000000001',0,'Publish release notes','blocked',?4,'item:ag_root_bridge/it_0000000000000006','ag_root_bridge',?4),
             (?1,'it_0000000000000002','ln_0000000000000001',1,'Ship announcement','blocked',?4,'item:ag_root_bridge/it_0000000000000007','ag_root_bridge',?4),
             (?1,'it_0000000000000003','ln_0000000000000001',2,'Prepare old calendar','blocked',?4,'item:ag_root_leaf/it_0000000000000008','ag_root_leaf',?4),
             (?1,'it_0000000000000004','ln_0000000000000001',3,'Verify missing checklist','blocked',?4,'item:ag_root_leaf/it_0000000000000099','ag_root_leaf',?4),
             (?1,'it_0000000000000005','ln_0000000000000001',4,'Watch the status page','blocked',?4,'external:Public status page','external',?4),
             (?2,'it_0000000000000006','ln_0000000000000002',0,'Schedule the release','blocked',?4,'item:ag_root_leaf/it_0000000000000009','ag_root_leaf',?4 - 1000),
             (?2,'it_0000000000000007','ln_0000000000000002',1,'Review announcement','blocked',?4,'peer:ag_root_leaf','ag_root_leaf',?4 - 2000),
             (?3,'it_0000000000000008','ln_0000000000000003',0,'Build old calendar','pending',?4,NULL,NULL,NULL),
             (?3,'it_0000000000000009','ln_0000000000000003',1,'Pick a release window','blocked',?4,'ask:ask_board_root_sample','user',?4 - 3000)",
            rusqlite::params![WAITER, BRIDGE, LEAF, SAMPLE_NOW],
        )?;
        Ok(())
    }).unwrap();
}

fn drop_calendar(store: &crate::SharedStore) {
    let reply = store.board_owner_update(
        &RoomIdentity::new("opencode", "ses_leaf"),
        &BoardUpdateInput {
            now: Some(DROP_AT),
            ops: vec![json!({"op":"lane", "lane":{
                "id":"ln_0000000000000003", "title":"Release calendar", "status":"Waiting",
                "items":[{"id":"it_0000000000000009","text":"Pick a release window","state":"blocked","wait":{"ref":format!("ask:{ASK}")}}]
            }})],
        },
    ).unwrap();
    assert_eq!(reply.refused_count, 0, "{reply:?}");
}

fn assert_wait_cases(board: &Value) {
    let items = board["laneBlocks"][0]["items"]
        .as_array()
        .unwrap_or_else(|| panic!("expected a board with lane items: {board}"));
    assert_eq!(items.len(), 5);
    assert_eq!(items[0]["wait"]["ref"], "item:ag_root_bridge/it_0000000000000006");
    assert_eq!(items[0]["wait"]["root"], json!({
        "kind":"ask", "agent_id":LEAF, "ref":format!("ask:{ASK}"), "since_ms":SAMPLE_NOW - 3000,
        "ask":{"id":ASK, "question":QUESTION, "asked_at_ms":SAMPLE_NOW - 5000},
    }));
    assert!(items[0].get("eta_ms").is_none());
    assert!(items[0].get("eta_source").is_none());
    assert_eq!(items[0]["wait"]["target_item"], json!({"state":"blocked"}));
    assert_eq!(items[1]["wait"]["root"], json!({
        "kind":"peer", "agent_id":LEAF, "ref":"peer:ag_root_leaf", "since_ms":SAMPLE_NOW - 2000,
    }));
    assert_eq!(items[2]["wait"]["ref_state"], "terminal");
    assert_eq!(items[2]["wait"]["ref_end"], "removed");
    assert_eq!(items[2]["wait"]["ref_terminal_at_ms"], DROP_AT);
    assert!(items[2].get("eta_ms").is_none());
    assert!(items[2]["wait"].get("root").is_none());
    assert_eq!(items[3]["wait"]["ref_state"], "unknown");
    assert_eq!(items[3]["eta_ms"], SAMPLE_NOW + 21_600_000);
    assert_eq!(items[3]["eta_source"], "wait_unresolved");
    assert!(items[3]["wait"].get("root").is_none());
    assert_eq!(items[4]["wait"]["ref"], "external:Public status page");
    assert!(items[4]["wait"].get("root").is_none());
}

#[tokio::test]
async fn board_wait_root_samples_match_live_replies() {
    use prefrontal_core_module::{flow_sinks, status_line::StatusLineHolder};
    use std::sync::Arc;

    let mut rig = marked_board_rig().await;
    let state = rig.state();
    let store = &state.store;
    seed(store);
    let phone = rig.phone(93).await;
    let targets = json!({"agentIds": [WAITER]});
    let corr = rig.send(phone, "board.versions_watch", targets.clone()).await;
    let full = rig.next(phone, corr).await.notice();
    drop_calendar(store);
    let mut notice = rig.next(phone, corr).await.notice();
    let board = rig.read(phone, "board.state", json!({
        "agentId": WAITER, "ifVersion": full["boards"][0]["version"],
    })).await.unwrap();
    assert_wait_cases(&board);
    let versions = rig.read(phone, "board.versions", targets).await.unwrap();
    assert_eq!(versions["boards"], json!([{"agentId": WAITER, "version": board["version"]}]));
    assert_eq!(notice["boards"], versions["boards"]);
    assert_ne!(notice["boards"], full["boards"]);

    let read = flow_sinks::dispatch_test(
        store, &Arc::new(StatusLineHolder::default()), Some("reserved:basal"), flow_sinks::BOARD_READ_OP,
        json!({"agent":WAITER, "stamp":{"flow_id":"sample-root-reader", "flow_version":1, "code_hash":"0".repeat(64)}}),
        SAMPLE_NOW as u64,
    ).unwrap();
    assert_wait_cases(&read);
    assert_eq!(read["laneBlocks"], board["laneBlocks"]);
    super::placeholders(&mut notice);
    check_board_wire_samples("board-wait-root-v1", &[
        ("state.json", board.clone()), ("read.json", read), ("versions-watch.json", notice),
    ]);

    revise_leaf_question(store);
    let changed = rig.next(phone, corr).await.notice();
    let latest = rig.read(phone, "board.state", json!({"agentId":WAITER})).await.unwrap();
    assert_eq!(changed["boards"], json!([{"agentId": WAITER, "version": latest["version"]}]));
    let item = &latest["laneBlocks"][0]["items"][0];
    assert_eq!(item["wait"]["root"]["ask"]["question"], "Does Tuesday work?");
    assert!(item.get("eta_ms").is_none());
    rig.cancel(phone, corr).await;
    rig.module.shutdown().await;
}

fn revise_leaf_question(store: &crate::SharedStore) {
    store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE ask_requests SET question='Does Tuesday work?' WHERE request_id=?1", [ASK])?;
        Ok(())
    }).unwrap();
}
