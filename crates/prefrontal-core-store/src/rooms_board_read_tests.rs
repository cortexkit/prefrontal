use super::board_eta::{
    BOARD_ETA_FALLBACK_NOTE, BOARD_ETA_FROM_WAIT_NOTE, BOARD_EXECUTION_ETA_SQL, BOARD_WORK_ETA_SQL,
};
use super::*;
use crate::agent_registry::AgentRole;
use crate::board_records as records;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use std::cell::Cell;

#[path = "rooms_board_read_tests/ask_eta.rs"]
mod ask_eta;
#[path = "rooms_board_wait_root_tests.rs"]
mod wait_root;
#[path = "rooms_board_wait_terminal_tests.rs"]
mod wait_terminal;

thread_local! {
    static BLOCK_DECODES: Cell<usize> = const { Cell::new(0) };
    static TARGET_ROOMS: Cell<usize> = const { Cell::new(0) };
    static RESIDENCES: Cell<usize> = const { Cell::new(0) };
}

pub(super) fn count_block_decode() {
    BLOCK_DECODES.with(|n| n.set(n.get() + 1));
}

fn decoded_blocks() -> usize {
    BLOCK_DECODES.with(Cell::get)
}

pub(super) fn count_target_room_read() {
    TARGET_ROOMS.with(|n| n.set(n.get() + 1));
}

pub(super) fn count_residence_read() {
    RESIDENCES.with(|n| n.set(n.get() + 1));
}

fn fixture() -> (ScratchDir, AlfonsoCoreStore, RoomIdentity) {
    let dir = ScratchDir::new("board-reader-cost");
    let store = open_migrated_for_tests(&dev_descriptor(
        "board-reader-cost",
        dir.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let owner = RoomIdentity::new("opencode", "reader-owner");
    store
        .seed_board_agent_for_tests("reader-agent", &owner, AgentRole::Head)
        .unwrap();
    store
        .board_owner_post(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: None,
                props: Some(json!({"text":"Working"})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: "setup-status".into(),
                now: Some(100),
            },
        )
        .unwrap();
    (dir, store, owner)
}

fn agent_id(store: &AlfonsoCoreStore, owner: &RoomIdentity) -> String {
    store
        .find_live_agent_id_by_residence_session(&owner.harness, &owner.session_id)
        .unwrap()
        .unwrap()
}

fn post_lane(store: &AlfonsoCoreStore, owner: &RoomIdentity, id: &str, props: Value, now: i64) {
    let agent = agent_id(store, owner);
    store
        .with_board_write_for_test(|c| {
            let mut board = records::get_board(c, &agent)?.unwrap_or_default();
            board.op_seq += 1;
            records::put_board(c, &agent, &board)?;
            let prior = records::get_lane(c, &agent, id)?;
            let lane = records::Lane {
                id: id.into(),
                title: props["title"].as_str().unwrap().into(),
                status: props["status"].as_str().unwrap().into(),
                rev: prior.as_ref().map_or(1, |l| l.rev + 1),
                position: prior.as_ref().map_or(board.op_seq, |l| l.position),
                updated_at: now,
                last_seq: board.op_seq,
                owning_flow: None,
                retired_at: None,
            };
            records::put_lane(c, &agent, &lane)?;
            let old_items = records::list_live_items(c, &agent, id)?;
            for (position, item) in props["items"].as_array().into_iter().flatten().enumerate() {
                let str_at = |key: &str| item[key].as_str().map(str::to_owned);
                let wait = item
                    .get("wait")
                    .filter(|w| w.is_object())
                    .map(|w| records::Wait {
                        reference: w["ref"].as_str().map(str::to_owned),
                        on: w["on"].as_str().unwrap_or("waiting").into(),
                        since: w["since_ms"].as_i64().unwrap_or(now),
                        declined_by: None,
                        declined_at: None,
                        declined_reason: None,
                        resolution: None,
                        resolution_note: None,
                        resolved_at: None,
                    });
                records::put_item(
                    c,
                    &agent,
                    &records::Item {
                        id: str_at("id").unwrap_or_else(|| format!("{id}-{position}")),
                        lane_id: id.into(),
                        position: position as i64,
                        text: str_at("text").unwrap(),
                        state: serde_json::from_value(item["state"].clone()).unwrap(),
                        eta_ms: item["eta_ms"].as_i64(),
                        follow_up: str_at("follow_up"),
                        note_ref: str_at("note_ref"),
                        changed_at: item["changed_at_ms"].as_i64().unwrap_or(now),
                        content_changed_at: None,
                        eta_pushback_count: 0,
                        owning_flow: None,
                        retired_at: None,
                        wait,
                    },
                )?;
            }
            for item in old_items {
                if !props["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                    .any(|(position, v)| {
                        v["id"].as_str().map_or_else(
                            || item.id == format!("{id}-{position}"),
                            |key| key == item.id,
                        )
                    })
                {
                    c.execute(
                        "DELETE FROM board_item WHERE agent=?1 AND id=?2",
                        params![agent, item.id],
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[ignore = "requires BOARD_DUE_BENCH_DB pointing to a disposable live-store clone"]
fn board_due_live_copy_benchmark() {
    let path = std::env::var("BOARD_DUE_BENCH_DB").unwrap();
    assert!(path.ends_with("board-due-bench.db"));
    let path = std::fs::canonicalize(path).unwrap();
    let descriptor = dev_descriptor("board-due-bench", path.to_string_lossy());
    let boot = std::time::Instant::now();
    let store = AlfonsoCoreStore::open_cut_release(&descriptor).unwrap();
    println!(
        "migration_boot_ms={:.3}",
        boot.elapsed().as_secs_f64() * 1000.0
    );
    let agents = store.board_agent_watch_ids().unwrap();
    assert!(!agents.is_empty());
    for pass in 0..5 {
        let start = std::time::Instant::now();
        let mut items = 0;
        for agent in &agents {
            let (_, state) = store
                .board_agent_state_with_change_seq(agent, now_ms())
                .unwrap();
            items += state
                .lane_blocks
                .iter()
                .filter_map(|lane| match lane {
                    BoardLaneElement::Lane(lane) => Some(lane.items.len()),
                    _ => None,
                })
                .sum::<usize>();
            std::hint::black_box(state);
        }
        println!(
            "board_due_read pass={pass} boards={} items={items} elapsed_ms={:.3}",
            agents.len(),
            start.elapsed().as_secs_f64() * 1000.0
        );
    }
}

fn due_item(store: &AlfonsoCoreStore, owner: &RoomIdentity) -> BoardLaneItem {
    let state = store.board_agent_show(owner, 10_000).unwrap();
    match &state.lane_blocks[0] {
        BoardLaneElement::Lane(lane) => lane.items[0].clone(),
        _ => panic!("expected a lane"),
    }
}

fn own_wait_fixture() -> (ScratchDir, AlfonsoCoreStore, RoomIdentity) {
    let (dir, store, owner) = fixture();
    store.with_board_write_for_test(|c| {
        c.execute("UPDATE agent SET name='LANTERN' WHERE agent_id='reader-agent'", [])?;
        c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES('peer-agent','HARBOR','p','head','peer-project',1,1)", [])?;
        Ok(())
    }).unwrap();
    (dir, store, owner)
}

fn own_wait_item(id: &str, reference: &str) -> Value {
    json!({"id":id,"text":id,"state":"blocked","wait":{"on":"LANTERN","ref":reference,"since_ms":1000}})
}

fn post_own_wait_items(
    store: &AlfonsoCoreStore,
    owner: &RoomIdentity,
    items: Vec<Value>,
    now: i64,
) {
    post_lane(
        store,
        owner,
        "ln_11111111",
        json!({"title":"Chain","status":"open","items":items}),
        now,
    );
}

#[test]
fn board_own_item_wait_chain_resolves_real_peer_and_derived_due() {
    let (_dir, store, owner) = own_wait_fixture();
    post_own_wait_items(
        &store,
        &owner,
        vec![
            own_wait_item("84faee55", "item:reader-agent/4a2b6d3d"),
            own_wait_item("4a2b6d3d", "item:reader-agent/9e00e18c"),
            json!({"id":"9e00e18c","text":"sign-off","state":"blocked","wait":{"on":"HARBOR","ref":"peer:peer-agent","since_ms":2000}}),
        ],
        3000,
    );
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(2000 + 6 * 60 * 60 * 1000));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Wait));
    let wait = item.wait.unwrap();

    assert_eq!(wait.on, "HARBOR");
    assert_eq!(wait.display_name.as_deref(), Some("HARBOR"));
    assert_eq!(wait.agent_id.as_deref(), Some("peer-agent"));
    assert_eq!(wait.r#ref.as_deref(), Some("peer:peer-agent"));
    assert!(wait.root.is_none());
    assert_eq!(
        wait.via,
        Some(BoardLaneWaitVia {
            item_id: "4a2b6d3d".into(),
            text: "4a2b6d3d".into()
        })
    );
}

#[test]
fn board_own_item_wait_nonblocked_missing_and_retired_targets_keep_owner() {
    let (_dir, store, owner) = own_wait_fixture();
    for (index, state) in ["pending", "active", "done"].into_iter().enumerate() {
        post_own_wait_items(
            &store,
            &owner,
            vec![
                own_wait_item("source", "item:reader-agent/target"),
                json!({"id":"target","text":"target","state":state}),
            ],
            1000 + index as i64,
        );
        let wait = due_item(&store, &owner).wait.unwrap();
        assert_eq!(wait.on, "LANTERN");
        assert!(wait.via.is_none());
        assert_eq!(
            wait.ref_state,
            if state == "done" {
                BoardLaneRefState::Terminal
            } else {
                BoardLaneRefState::Pending
            }
        );
    }
    post_own_wait_items(
        &store,
        &owner,
        vec![own_wait_item("source", "item:reader-agent/absent")],
        2000,
    );
    let wait = due_item(&store, &owner).wait.unwrap();
    assert_eq!(wait.on, "LANTERN");
    assert!(wait.via.is_none());
    assert_eq!(wait.ref_state, BoardLaneRefState::Unknown);
    post_lane(
        &store,
        &owner,
        "ln_22222222",
        json!({"title":"old","status":"open","items":[own_wait_item("retired", "peer:peer-agent")]}),
        3000,
    );
    store
        .board_owner_retire(
            &owner,
            &BoardRetireInput {
                block_id: "ln_22222222".into(),
                send_id: "retire-target".into(),
                now: Some(4000),
            },
        )
        .unwrap();
    post_own_wait_items(
        &store,
        &owner,
        vec![own_wait_item("source", "item:reader-agent/retired")],
        5000,
    );
    let wait = due_item(&store, &owner).wait.unwrap();
    assert_eq!(wait.on, "LANTERN");
    assert!(wait.via.is_none());
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
}

#[test]
fn board_own_item_wait_cycle_and_depth_limit_keep_owner() {
    let (_dir, store, owner) = own_wait_fixture();
    for (index, items) in [
        vec![own_wait_item("source", "item:reader-agent/source")],
        vec![own_wait_item("source", "item:reader-agent/b"), own_wait_item("b", "item:reader-agent/source")],
        (0..=9).map(|i| if i == 9 {
            json!({"id":"9","text":"root","state":"blocked","wait":{"on":"HARBOR","ref":"peer:peer-agent","since_ms":2000}})
        } else {own_wait_item(&i.to_string(), &format!("item:reader-agent/{}", i+1))}).collect(),
    ].into_iter().enumerate() {
        post_own_wait_items(&store, &owner, items, 3000 + index as i64);
        let item = due_item(&store, &owner);
        assert_eq!(item.eta_ms, None);
        let wait = item.wait.unwrap();
        assert_eq!(wait.on, "LANTERN");
        assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
        assert!(wait.via.is_none());
    }
}

#[test]
fn board_own_item_wait_new_root_refreshes_projection_deadline_and_notices() {
    let (_dir, store, owner) = own_wait_fixture();
    post_own_wait_items(
        &store,
        &owner,
        vec![own_wait_item("source", "item:reader-agent/root")],
        1000,
    );
    post_lane(
        &store,
        &owner,
        "ln_22222222",
        json!({"title":"Root","status":"open","items":[
            {"id":"root","text":"root","state":"blocked","wait":{"on":"HARBOR","ref":"peer:peer-agent","since_ms":2000}}
        ]}),
        2000,
    );
    let before = store.board_agent_show(&owner, 10_000).unwrap();
    let source = |state: &AgentBoardState| {
        state
            .lane_blocks
            .iter()
            .filter_map(|lane| match lane {
                BoardLaneElement::Lane(lane) => {
                    lane.items.iter().find(|item| item.id == "source").cloned()
                }
                _ => None,
            })
            .next()
            .unwrap()
    };
    assert_eq!(source(&before).wait.unwrap().on, "HARBOR");
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,answered_at) VALUES('ask_root','user','reader-owner','Decide',3000,4000)", [])?;
        Ok(())
    }).unwrap();
    post_lane(
        &store,
        &owner,
        "ln_22222222",
        json!({"title":"Root","status":"open","items":[
            {"id":"root","text":"root","state":"blocked","wait":{"on":"user","ref":"ask:ask_root","since_ms":3000}}
        ]}),
        4000,
    );
    let after = store.board_agent_show(&owner, 10_000).unwrap();
    assert_ne!(before.version, after.version);
    let item = source(&after);
    assert_eq!(item.changed_at_ms, Some(1000));
    // Asked at 3000, answered at 4000.
    assert_eq!(item.eta_ms, Some(4000 + 3 * 60 * 60 * 1000));
    let wait = item.wait.unwrap();
    assert_eq!(wait.on, "user");
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    assert_eq!(wait.ref_terminal_at_ms, Some(4000));
    let waiters = store
        .board_waiting_items(&owner, &["ask:ask_root".into()])
        .unwrap();
    assert_eq!(waiters.direct, [("Root".to_owned(), "root".to_owned())]);
    assert_eq!(waiters.indirect_count, 1);
    store
        .replace_agent_placement(
            &serde_json::from_value(
                json!({"watermark":"1","last_success_ms":1,"lag_ms":0,"projects":[]}),
            )
            .unwrap(),
        )
        .unwrap();
    let fleet = store
        .read_fleet_status(
            &BTreeSet::from([crate::fleet_status::FleetGroup::Board]),
            None,
        )
        .unwrap();
    let boards = fleet.boards.unwrap();
    let chain = boards["reader-agent"]
        .lanes
        .lanes
        .iter()
        .find(|lane| lane.title == "Chain")
        .unwrap();
    assert_eq!(chain.on_user, 1);
}

#[test]
fn fleet_board_keep_for_later_excludes_direct_and_chained_waits() {
    use crate::{fleet_status::FleetGroup, KeepForLaterChange};

    let (_dir, store, owner) = own_wait_fixture();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at) VALUES('ask_root','user','reader-owner','Decide',1000)", [])
    }).unwrap();
    post_own_wait_items(
        &store,
        &owner,
        vec![own_wait_item("source", "item:reader-agent/root")],
        2000,
    );
    post_lane(
        &store,
        &owner,
        "ln_root",
        json!({"title":"Root","status":"open","items":[own_wait_item("root", "ask:ask_root")]}),
        3000,
    );
    post_lane(
        &store,
        &owner,
        "ln_other",
        json!({"title":"Other","status":"open","items":[own_wait_item("ci", "external:CI")]}),
        4000,
    );
    store
        .replace_agent_placement(
            &serde_json::from_value(
                json!({"watermark":"1","last_success_ms":1,"lag_ms":0,"projects":[]}),
            )
            .unwrap(),
        )
        .unwrap();
    let check = |count, first_lane| {
        let fleet = store
            .read_fleet_status(&BTreeSet::from([FleetGroup::Board]), None)
            .unwrap();
        let boards = fleet.boards.unwrap();
        let lanes = &boards["reader-agent"].lanes.lanes;
        for title in ["Root", "Chain"] {
            let lane = lanes.iter().find(|lane| lane.title == title).unwrap();
            assert_eq!(lane.blocked, 1, "{title}");
            assert_eq!(lane.on_user, count, "{title}");
        }
        let board = store.board_agent_show(&owner, 10_000).unwrap();
        assert!(
            matches!(&board.lane_blocks[0], BoardLaneElement::Lane(lane) if lane.title == first_lane)
        );
    };
    check(1, "Root");
    store
        .set_ask_keep_for_later("ask_root", KeepForLaterChange::Keep(None), 5000)
        .unwrap();
    check(0, "Other");
    store
        .set_ask_keep_for_later("ask_root", KeepForLaterChange::Clear, 6000)
        .unwrap();
    check(1, "Root");
}

#[test]
fn fleet_board_wait_counts_ignore_retired_lane_history() {
    let (_dir, store, owner) = own_wait_fixture();
    post_own_wait_items(
        &store,
        &owner,
        vec![own_wait_item("source", "item:reader-agent/root")],
        1000,
    );
    post_lane(
        &store,
        &owner,
        "ln_root",
        json!({"title":"Root","status":"open","items":[own_wait_item("root", "ask:ask_root")]}),
        2000,
    );
    let read = || {
        store
            .read_fleet_status(
                &BTreeSet::from([crate::fleet_status::FleetGroup::Board]),
                None,
            )
            .unwrap()
            .boards
            .unwrap()
    };
    store
        .replace_agent_placement(
            &serde_json::from_value(
                json!({"watermark":"1","last_success_ms":1,"lag_ms":0,"projects":[]}),
            )
            .unwrap(),
        )
        .unwrap();
    let baseline = read();
    let board = &baseline["reader-agent"];
    assert_eq!(
        board.status.as_ref().unwrap().status_text.as_deref(),
        Some("Working")
    );
    assert_eq!(board.lanes.lanes.len(), 2);
    store.with_board_write_for_test(|c| c.execute("WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n<2000)
        INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,retired_at)
        SELECT 'reader-agent','retired-'||n,'Retired','Closed',1,n+10,n,n,n FROM history", [])).unwrap();
    assert_eq!(read(), baseline);
}

#[test]
fn board_own_item_wait_work_deadline_moves_with_stall_monitor() {
    let (_dir, store, owner) = own_wait_fixture();
    post_own_wait_items(
        &store,
        &owner,
        vec![
            own_wait_item("source", "item:reader-agent/root"),
            json!({"id":"root","text":"root","state":"blocked","wait":{"on":"worker","ref":"work:bg_chain","since_ms":2000}}),
        ],
        3000,
    );
    assert_eq!(due_item(&store, &owner).eta_ms, None);
    for due in [9000, 19000] {
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "INSERT OR REPLACE INTO owned_execution_deadline VALUES('task','bg_chain',?1)",
                    [due],
                )
                .map(|_| ())
            })
            .unwrap();
        let item = due_item(&store, &owner);
        assert_eq!(item.eta_ms, Some(due));
        assert_eq!(item.wait.unwrap().on, "worker");
    }
}

#[test]
fn board_ask_due_follows_notice_setting_and_invalidates_cached_read() {
    let (_dir, store, owner) = fixture();
    let assert_due = |eta| {
        let board = store.board_agent_show(&owner, 10_000).unwrap();
        let BoardLaneElement::Lane(lane) = &board.lane_blocks[0] else {
            panic!("expected a lane");
        };
        for item in &lane.items {
            assert_eq!(item.eta_ms, Some(eta), "{}", item.id);
            assert_eq!(item.eta_source, Some(BoardEtaSource::Wait), "{}", item.id);
        }
    };
    let mut items = Vec::new();
    for recipient in ["supervisor", "parent_session"] {
        store.with_board_write_for_test(|c| {
            c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at) VALUES(?1,?1,'reader-owner','Decide',1000)", [recipient])?;
            Ok(())
        }).unwrap();
        items.push(own_wait_item(recipient, &format!("ask:{recipient}")));
    }
    post_own_wait_items(&store, &owner, items, 1000);
    assert_due(1000 + 3 * 60 * 60_000);
    let minutes = Arc::new(std::sync::atomic::AtomicI64::new(7));
    let read = minutes.clone();
    store.set_board_notice_settings_reader(Arc::new(move || {
        crate::user_notice::decision_wait_delay_ms(Some(
            &json!({"notices":{"decision_wait_minutes":read.load(Ordering::Relaxed)}}),
        ))
    }));
    assert_due(1000 + 7 * 60_000);
    minutes.store(19, Ordering::Relaxed);
    assert_due(1000 + 19 * 60_000);
}

#[test]
fn board_open_user_ask_chain_stays_undated_until_the_ask_closes() {
    use crate::ask::{UpdateUserAskInput, UpdateUserAskResult};
    use crate::flow_install::{test_basal_authority, FlowBoardStamp};
    use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};

    let (_dir, store, owner) = fixture();
    let peer = RoomIdentity::new("opencode", "reader-peer");
    store
        .seed_board_agent_for_tests("peer-agent", &peer, AgentRole::Head)
        .unwrap();
    let ask: RecordAskInput = serde_json::from_value(json!({
        "requestID":"ask_due", "recipientKind":"user", "askerSessionID":"reader-owner", "askerAgentID":"reader-agent",
        "question":"Decide", "askedAt":1000
    }))
    .unwrap();
    store.record(&ask).unwrap();
    post_lane(
        &store,
        &owner,
        "ln_11111111",
        json!({"title":"Due","status":"open","items":[
            {"id":"due","text":"Decide","state":"blocked","eta_ms":2000,"wait":{"on":"user","ref":"ask:ask_due"}},
            {"id":"bridge","text":"Bridge","state":"blocked","eta_ms":3000,"wait":{"on":"reader-agent","ref":"item:reader-agent/due"}}
        ]}),
        1000,
    );
    post_lane(
        &store,
        &peer,
        "ln_22222222",
        json!({"title":"Peer","status":"open","items":[
            {"id":"peer-wait","text":"Wait","state":"blocked","eta_ms":4000,"wait":{"on":"reader-agent","ref":"item:reader-agent/bridge"}}
        ]}),
        1000,
    );

    let stamp = FlowBoardStamp {
        flow_id: "reader-flow".into(),
        flow_version: 1,
        code_hash: "0".repeat(64),
    };
    let delay = 3 * 60 * 60_000;
    let updated_at = 10 * 86_400_000 + 1000;
    let now = updated_at + delay + 1;
    let assert_due = |expected: Option<i64>, open_question: Option<&str>| {
        for (agent, id) in [("reader-agent", "due"), ("peer-agent", "peer-wait")] {
            let (board, _) = store
                .read_flow_board_with_authority(
                    &stamp,
                    agent,
                    now,
                    test_basal_authority(None, None),
                )
                .unwrap();
            let board: AgentBoardState = serde_json::from_value(board).unwrap();
            let BoardLaneElement::Lane(lane) = &board.lane_blocks[0] else {
                panic!("expected a lane");
            };
            assert_eq!(lane.items[0].id, id);
            for item in &lane.items {
                assert_eq!(item.eta_ms, expected, "{agent}/{}", item.id);
                assert_eq!(item.eta_source, expected.map(|_| BoardEtaSource::Wait));
            }
            if agent == "peer-agent" {
                let wait = lane.items[0].wait.as_ref().unwrap();
                assert_eq!(wait.r#ref.as_deref(), Some("item:reader-agent/bridge"));
                assert_eq!(wait.target_item.as_ref().unwrap().eta_ms, expected);
                let root = wait.root.as_ref().unwrap();
                assert_eq!(root.r#ref, "ask:ask_due");
                assert_eq!(
                    root.ask.as_ref().map(|ask| ask.question.as_str()),
                    open_question
                );
            }
        }
        let rows = store
            .flow_board_waits_on_agent("reader-agent", None, 3, now)
            .unwrap();
        let row = &rows
            .iter()
            .find(|(_, row)| row["item_id"] == "peer-wait")
            .unwrap()
            .1;
        assert_eq!(row["eta_ms"], json!(expected));
        assert!(row.get("eta_source").is_none(), "{row}");
    };
    assert_due(None, Some("Decide"));
    let update = UpdateUserAskInput {
        request_id: "ask_due".into(),
        asker_session_id: "reader-owner".into(),
        question: "Decide with the latest evidence".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        default_decision: None,
        options: None,
        answer_kind: None,
        urgency: None,
        silence_policy: None,
        attachments: None,
        artifact_ids: None,
        at: updated_at,
    };
    assert!(matches!(
        store.update_user_ask(&update, 0).unwrap(),
        UpdateUserAskResult::Updated(_)
    ));
    assert_due(None, Some(&update.question));
    for column in [
        "answered_at",
        "canceled_at",
        "auto_proceeded_at",
        "consumed_at",
    ] {
        store.with_board_write_for_test(|c| {
            c.execute("UPDATE ask_requests SET answered_at=NULL, canceled_at=NULL, auto_proceeded_at=NULL, consumed_at=NULL WHERE request_id='ask_due'", [])?;
            c.execute(&format!("UPDATE ask_requests SET {column}=?1 WHERE request_id='ask_due'"), [updated_at + 1])?;
            Ok(())
        }).unwrap();
        assert_due(Some(updated_at + 1 + delay), None);
    }
}

#[test]
fn board_work_due_moves_with_stored_monitor_deadline_and_falls_back_when_missing() {
    let (_dir, store, owner) = fixture();
    post_lane(
        &store,
        &owner,
        "ln_11111111",
        json!({"title":"Due","status":"open","items":[{"text":"Work","state":"blocked","eta_ms":5,"wait":{"on":"worker","ref":"work:bg_due"}}]}),
        1000,
    );
    assert_eq!(due_item(&store, &owner).eta_ms, Some(5));
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO owned_execution_deadline VALUES('task','bg_due',901000)",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert_eq!(due_item(&store, &owner).eta_ms, Some(901000));
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE owned_execution_deadline SET due_at_ms=961000 WHERE execution_id='bg_due'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    assert_eq!(due_item(&store, &owner).eta_ms, Some(961000));
    assert_eq!(
        due_item(&store, &owner).eta_source,
        Some(BoardEtaSource::Wait)
    );
    store
        .with_board_write_for_test(|c| {
            c.execute("DELETE FROM owned_execution_deadline", [])
                .map(|_| ())
        })
        .unwrap();
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(5));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Manual));
}

#[test]
fn board_consult_due_uses_monitor_snapshot() {
    let (_dir, store, owner) = fixture();
    post_lane(
        &store,
        &owner,
        "ln_11111111",
        json!({"title":"Due","status":"open","items":[{"text":"Consult","state":"blocked","eta_ms":5,"wait":{"on":"athena","ref":"consult:ct_due"}}]}),
        1000,
    );
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO owned_execution_deadline VALUES('consult','ct_due',901000)",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(901000));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Wait));
}

#[test]
fn board_dispatching_campaign_keeps_owner_eta_until_wait_has_a_deadline() {
    let (_dir, store, owner) = fixture();
    store.with_board_write_for_test(|conn| {
        conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,round,phase_epoch,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES ('ct_dispatch','spec','primary',?1,'/fixture','{}','{}','dispatch',0,0,1000,1000,'/fixture','fixture-project',0)", [&owner.session_id])?;
        Ok(())
    }).unwrap();

    let update = |op| {
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(1000),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 0, "{outcome:?}");
        outcome
    };
    let created = update(
        json!({"op":"lane","lane":{"title":"Campaign","status":"dispatching","items":[
            {"text":"Wait for spec campaign","state":"blocked","wait":{"ref":"consult:ct_dispatch"},"eta_ms":2000}
        ]}}),
    );
    let lane_id = created.results[0]["result"]["blockId"].as_str().unwrap();
    assert_eq!(
        created.results[0]["result"]["note"],
        BOARD_ETA_FALLBACK_NOTE
    );
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(2000));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Manual));

    let patched = update(
        json!({"op":"item","lane":lane_id,"item":"Wait for spec campaign","eta":"1970-01-01T00:00:03Z"}),
    );
    assert_eq!(
        patched.results[0]["result"]["note"],
        BOARD_ETA_FALLBACK_NOTE
    );
    assert_eq!(due_item(&store, &owner).eta_ms, Some(3000));

    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE consult SET phase='close' WHERE consult_id='ct_dispatch'",
                [],
            )?;
            conn.execute(
                "INSERT INTO owned_execution_deadline VALUES('consult','ct_dispatch',901000)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(901000));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Wait));

    let patched =
        update(json!({"op":"item","lane":lane_id,"item":"Wait for spec campaign","eta_ms":4000}));
    assert_eq!(
        patched.results[0]["result"]["note"],
        BOARD_ETA_FROM_WAIT_NOTE
    );
    assert_eq!(due_item(&store, &owner).eta_ms, Some(901000));

    store.with_board_write_for_test(|conn| {
        conn.execute("DELETE FROM owned_execution_deadline WHERE kind='consult' AND execution_id='ct_dispatch'", [])?;
        Ok(())
    }).unwrap();
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(4000));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Manual));
}

#[test]
fn board_manual_eta_kept_for_peer_external_pending_and_active() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch("CREATE TABLE flow_template_instance(flow_id TEXT, next_fire_at_ms INTEGER, fire_is_due INTEGER);")
        .unwrap();
    for (state, reference) in [
        ("blocked", "peer:head"),
        ("blocked", "external:CI"),
        ("pending", "ask:absent"),
        ("active", "work:absent"),
        ("blocked", "flow:timer"),
        ("blocked", "artifact:artifact"),
    ] {
        let raw = json!({"state":state,"eta_ms":1234,"wait":{"ref":reference}});
        assert!(!board_eta_from_wait(&c, &raw).unwrap());
        assert_eq!(
            board_item_eta(&c, &raw, false, &mut BoardItemResolver::default()).unwrap(),
            Some((1234, BoardEtaSource::Manual))
        );
    }
}

#[test]
fn board_item_wait_due_keeps_target_resolution_and_cycle_guard() {
    let c = Connection::open_in_memory().unwrap();
    let mut resolver = BoardItemResolver::default();
    resolver
        .residences
        .insert("head".into(), Some("room".into()));
    let block = Arc::new(LiveBoardBlock {
        block_id: "ln_11111111".into(),
        lane: BoardLane::Lanes,
        kind: "lane".into(),
        rev: 1,
        updated_at_ms: 0,
        digest: None,
        props: json!({}),
        last_seq: 0,
        retired: false,
    });
    resolver.rooms.insert(
        "room".into(),
        BTreeMap::from([(
            "target".into(),
            Some(BoardItemTarget {
                item: json!({"state":"pending","eta_ms":4321}),
                block,
            }),
        )]),
    );
    let raw =
        json!({"state":"blocked","eta_ms":99,"wait":{"ref":"item:head/target","since_ms":2000}});
    assert_eq!(
        board_item_eta(&c, &raw, false, &mut resolver).unwrap(),
        Some((4321, BoardEtaSource::Wait))
    );
    let target = resolver
        .rooms
        .get_mut("room")
        .unwrap()
        .get_mut("target")
        .unwrap()
        .as_mut()
        .unwrap();
    target.item["state"] = json!("blocked");
    target.item["wait"] = json!({"ref":"item:head/missing"});
    assert_eq!(
        board_item_eta(&c, &raw, false, &mut resolver).unwrap(),
        Some((4321, BoardEtaSource::Wait))
    );
    resolver
        .rooms
        .get_mut("room")
        .unwrap()
        .get_mut("target")
        .unwrap()
        .as_mut()
        .unwrap()
        .item["wait"]["ref"] = json!("item:head/target");
    assert_eq!(
        board_item_eta(&c, &raw, false, &mut resolver).unwrap(),
        Some((99, BoardEtaSource::Manual))
    );
    resolver
        .rooms
        .get_mut("room")
        .unwrap()
        .get_mut("target")
        .unwrap()
        .as_mut()
        .unwrap()
        .item = json!({"state":"active"});
    assert_eq!(
        board_item_eta(&c, &raw, false, &mut resolver).unwrap(),
        Some((2000 + 6 * 60 * 60 * 1000, BoardEtaSource::WaitItemNoEta))
    );
}

#[test]
fn board_derived_eta_inputs_are_ignored_for_lane_and_item_and_manual_rules_return() {
    use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
    let (_dir, store, owner) = fixture();
    let ask: RecordAskInput = serde_json::from_value(json!({"requestID":"ask_due","recipientKind":"user","askerSessionID":"reader-owner","question":"Decide","askedAt":1000})).unwrap();
    store.record(&ask).unwrap();
    let update = |ops| {
        store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops,
                    now: Some(1000),
                },
            )
            .unwrap()
    };
    let outcome = update(vec![
        json!({"op":"lane","lane":{"title":"Due","status":"open","items":[{"text":"Decide","state":"blocked","wait":{"ref":"ask:ask_due"},"eta":"not a timestamp","eta_ms":i64::MAX}]}}),
    ]);
    assert_eq!(outcome.refused_count, 0, "{outcome:?}");
    assert!(outcome.results[0]["result"].get("note").is_none());
    let id = outcome.results[0]["result"]["blockId"].as_str().unwrap();
    for eta in [json!("invalid"), Value::Null] {
        let outcome = update(vec![
            json!({"op":"item","lane":id,"item":"Decide","eta":eta,"eta_ms":i64::MAX}),
        ]);
        assert_eq!(outcome.refused_count, 0, "{outcome:?}");
        store
            .with_read(|c| {
                let items = records::list_live_items(c, "reader-agent", id)?;

                assert_eq!(items[0].eta_ms, None);
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(due_item(&store, &owner).eta_ms, None);
    assert_eq!(
        update(vec![
            json!({"op":"item","lane":id,"item":"Decide","state":"active","eta_ms":2000})
        ])
        .refused_count,
        0
    );
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(2000));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Manual));
    assert_eq!(
        update(vec![
            json!({"op":"item","lane":id,"item":"Decide","eta_ms":i64::MAX})
        ])
        .refused_count,
        0
    );
    assert_eq!(due_item(&store, &owner).eta_ms, Some(21_601_000));
}

fn timer_wait_fixture() -> (ScratchDir, AlfonsoCoreStore, RoomIdentity) {
    let fixture = own_wait_fixture();
    fixture.1.with_board_write_for_test(|c| {
        c.execute("INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state,next_fire_at_ms,fire_is_due) VALUES('timer','reminder',1,'reader-agent',9999999999999,1,'live',?1,1)", [1000 + 3 * 24 * 60 * 60_000_i64])?;
        Ok(())
    }).unwrap();
    fixture
}

#[test]
fn board_wait_ref_changes_drop_manual_eta() {
    for operation in ["item", "lane"] {
        for reference in ["flow:timer", "ask:ask_due"] {
            let (_dir, store, owner) = timer_wait_fixture();
            store.with_board_write_for_test(|c| {
                c.execute("UPDATE flow_template_instance SET template='remind-at',version=4,fire_is_due=0 WHERE flow_id='timer'", [])?;
                c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at) VALUES('ask_due','user','reader-owner','Decide',1000)", [])?;
                Ok(())
            }).unwrap();
            let update = |op| {
                let outcome = store
                    .board_owner_update(
                        &owner,
                        &BoardUpdateInput {
                            ops: vec![op],
                            now: Some(3000),
                        },
                    )
                    .unwrap();
                assert_eq!(outcome.refused_count, 0, "{outcome:?}");
                outcome
            };
            let created = update(
                json!({"op":"lane","lane":{"title":"Due","status":"open","items":[{
                    "text":"Decide","state":"blocked","wait":{"ref":"external:CI"},"eta_ms":2000
                }]}}),
            );
            let lane_id = created.results[0]["result"]["blockId"].as_str().unwrap();
            assert_eq!(
                due_item(&store, &owner).eta_source,
                Some(BoardEtaSource::Manual)
            );
            let outcome = update(if operation == "item" {
                json!({"op":"item","lane":lane_id,"item":"Decide","state":"blocked","wait":{"ref":reference}})
            } else {
                json!({"op":"lane","lane":{"id":lane_id,"title":"Due","status":"open","items":[{
                    "text":"Decide","state":"blocked","wait":{"ref":reference}
                }]}})
            });
            let item = due_item(&store, &owner);
            assert_eq!(item.eta_ms, None, "{operation} to {reference}");
            assert_eq!(item.eta_source, None);
            store
                .with_read(|c| {
                    let items = records::list_live_items(c, "reader-agent", lane_id)?;
                    assert_eq!(items[0].eta_ms, None);
                    Ok(())
                })
                .unwrap();
            assert!(
                outcome.results[0]["result"].get("note").is_none(),
                "{outcome:?}"
            );
        }
    }
}

#[test]
fn board_unchanged_wait_keeps_manual_eta_and_new_wait_accepts_explicit_eta() {
    let (_dir, store, owner) = timer_wait_fixture();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE flow_template_instance SET fire_is_due=0 WHERE flow_id='timer'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let update = |op| {
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(1000),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 0, "{outcome:?}");
        outcome
    };
    let created = update(
        json!({"op":"lane","lane":{"title":"Due","status":"open","items":[{
            "text":"Decide","state":"blocked","wait":{"ref":"external:CI"},"eta_ms":2000
        }]}}),
    );
    let lane_id = created.results[0]["result"]["blockId"].as_str().unwrap();
    for op in [
        json!({"op":"lane","lane":{"id":lane_id,"title":"Due","status":"still waiting","items":[{
            "text":"Decide","state":"blocked","wait":{"ref":"external:CI"}
        }]}}),
        json!({"op":"item","lane":lane_id,"item":"Decide","state":"blocked","wait":{"ref":"external:CI"}}),
        json!({"op":"item","lane":lane_id,"item":"Decide","follow_up":"Check the build"}),
    ] {
        update(op);
        let item = due_item(&store, &owner);
        assert_eq!(item.eta_ms, Some(2000));
        assert_eq!(item.eta_source, Some(BoardEtaSource::Manual));
    }
    for op in [
        json!({"op":"item","lane":lane_id,"item":"Decide","state":"blocked","wait":{"ref":"flow:timer"},"eta_ms":3000}),
        json!({"op":"lane","lane":{"id":lane_id,"title":"Due","status":"open","items":[{
            "text":"Decide","state":"blocked","wait":{"ref":"external:approval"},"eta":"1970-01-01T00:00:03Z"
        }]}}),
    ] {
        let outcome = update(op);
        let item = due_item(&store, &owner);
        assert_eq!(item.eta_ms, Some(3000));
        assert_eq!(item.eta_source, Some(BoardEtaSource::Manual));
        assert!(outcome.results[0]["result"].get("note").is_none());
    }
    for op in [
        json!({"op":"item","lane":lane_id,"item":"Decide","state":"blocked","wait":{"ref":"external:another event"}}),
        json!({"op":"lane","lane":{"id":lane_id,"title":"Due","status":"open","items":[{
            "text":"Decide","state":"blocked","wait":{"ref":"external:another event"}
        }]}}),
    ] {
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(1000),
                },
            )
            .unwrap();
        assert_eq!(
            outcome.refused_count, 1,
            "a new external wait needs its own ETA: {outcome:?}"
        );
        assert_eq!(due_item(&store, &owner).eta_ms, Some(3000));
    }
}

#[test]
fn board_eta_note_only_describes_explicit_ignored_eta() {
    let (_dir, store, owner) = timer_wait_fixture();
    let update = |op| {
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(1000),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 0, "{outcome:?}");
        outcome
    };
    let created = update(
        json!({"op":"lane","lane":{"title":"Due","status":"open","items":[
            {"text":"Timer","state":"blocked","wait":{"ref":"flow:timer"}},
            {"text":"Manual","state":"active"}
        ]}}),
    );
    assert!(
        created.results[0]["result"].get("note").is_none(),
        "{created:?}"
    );
    let lane_id = created.results[0]["result"]["blockId"].as_str().unwrap();
    for op in [
        json!({"op":"item","lane":lane_id,"item":"Timer","follow_up":"Wait for date"}),
        json!({"op":"item","lane":lane_id,"item":"Timer","state":"blocked","wait":{"ref":"flow:timer"}}),
        json!({"op":"item","lane":lane_id,"item":"Timer","eta":"invalid"}),
        json!({"op":"item","lane":lane_id,"item":"Timer","eta":null}),
        json!({"op":"item","lane":lane_id,"item":"Manual","eta_ms":2000}),
        json!({"op":"lane","lane":{"id":lane_id,"title":"Due","status":"waiting"}}),
        json!({"op":"lane","lane":{"id":lane_id,"title":"Due","status":"open","items":[
            {"text":"Timer","state":"blocked","wait":{"ref":"flow:timer"}},
            {"text":"Manual","state":"active","eta_ms":2000}
        ]}}),
    ] {
        let outcome = update(op);
        assert!(
            outcome.results[0]["result"].get("note").is_none(),
            "{outcome:?}"
        );
    }
    for op in [
        json!({"op":"item","lane":lane_id,"item":"Timer","eta_ms":2000}),
        json!({"op":"lane","lane":{"id":lane_id,"title":"Due","status":"open","items":[
            {"text":"Timer","state":"blocked","wait":{"ref":"flow:timer"},"eta_ms":2000},
            {"text":"Manual","state":"active"}
        ]}}),
    ] {
        let outcome = update(op);
        assert_eq!(
            outcome.results[0]["result"]["note"],
            BOARD_ETA_FROM_WAIT_NOTE
        );
    }
}

#[test]
fn board_eta_note_batch_requires_valid_sent_eta() {
    let (_dir, store, owner) = timer_wait_fixture();
    let update = |ops| {
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops,
                    now: Some(1000),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 0, "{outcome:?}");
        outcome
    };
    let created = update(vec![
        json!({"op":"lane","lane":{"title":"Batch","status":"open","items":[
            {"text":"First","state":"blocked","wait":{"ref":"flow:timer"}},
            {"text":"Second","state":"blocked","wait":{"ref":"flow:timer"}},
            {"text":"Third","state":"blocked","wait":{"ref":"flow:timer"}}
        ]}}),
    ]);
    let lane = created.results[0]["result"]["blockId"].as_str().unwrap();
    let batch = |eta: Value| {
        ["First", "Second", "Third"].into_iter().map(|item| {
        json!({"op":"item","lane":lane,"item":item,"state":"blocked","wait":{"ref":"flow:timer"},"eta":eta})
    }).collect()
    };
    let cleared = update(batch(Value::Null));
    assert!(
        cleared
            .results
            .iter()
            .all(|result| result["result"].get("note").is_none()),
        "{cleared:?}"
    );
    let supplied = update(batch(json!("1970-01-01T00:00:02Z")));
    assert!(
        supplied
            .results
            .iter()
            .all(|result| result["result"]["note"] == BOARD_ETA_FROM_WAIT_NOTE),
        "{supplied:?}"
    );
}

#[test]
fn board_timer_wait_read_and_chain_follow_schedule_changes() {
    let (_dir, store, owner) = timer_wait_fixture();
    post_own_wait_items(
        &store,
        &owner,
        vec![
            own_wait_item("source", "item:reader-agent/middle"),
            own_wait_item("middle", "item:reader-agent/target"),
            own_wait_item("target", "flow:timer"),
        ],
        1000,
    );
    let first = store.board_agent_show(&owner, 10_000).unwrap();
    let BoardLaneElement::Lane(lane) = &first.lane_blocks[0] else {
        panic!("expected lane")
    };
    for item in &lane.items {
        assert_eq!(item.eta_ms, Some(259201000));
        assert_eq!(item.eta_source, Some(BoardEtaSource::Wait));
    }
    assert_eq!(
        lane.items[0].wait.as_ref().unwrap().r#ref.as_deref(),
        Some("flow:timer")
    );
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE flow_template_instance SET next_fire_at_ms=345601000 WHERE flow_id='timer'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let next = store.board_agent_show(&owner, 10_000).unwrap();
    assert_ne!(first.version, next.version);
    let BoardLaneElement::Lane(lane) = &next.lane_blocks[0] else {
        panic!("expected lane")
    };
    assert!(lane.items.iter().all(|item| item.eta_ms == Some(345601000)));
}

#[test]
fn board_timer_wait_lane_and_item_ignore_eta_until_schedule_clears() {
    let (_dir, store, owner) = timer_wait_fixture();
    let update = |ops| {
        store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops,
                    now: Some(1000),
                },
            )
            .unwrap()
    };
    let result = update(vec![
        json!({"op":"lane","lane":{"title":"Timer","status":"open","items":[{
            "text":"Wait for date","state":"blocked","wait":{"ref":"flow:timer"},"eta":"invalid","eta_ms":i64::MAX
        }]}}),
    ]);
    assert_eq!(result.refused_count, 0, "{result:?}");
    assert!(result.results[0]["result"].get("note").is_none());
    let id = result.results[0]["result"]["blockId"].as_str().unwrap();
    for op in [
        json!({"op":"item","lane":id,"item":"Wait for date","eta_ms":i64::MAX,"eta":"invalid"}),
        json!({"op":"item","lane":id,"item":"Wait for date","state":"blocked","wait":{"ref":"flow:timer"},"eta_ms":i64::MAX}),
        json!({"op":"lane","lane":{"id":id,"title":"Timer","status":"open","items":[{"text":"Wait for date","state":"blocked","wait":{"ref":"flow:timer"},"eta_ms":i64::MAX}]}}),
    ] {
        let invalid = op["eta"] == "invalid";
        let result = update(vec![op]);
        assert_eq!(result.refused_count, 0, "{result:?}");
        if invalid {
            assert!(result.results[0]["result"].get("note").is_none());
        } else {
            assert_eq!(
                result.results[0]["result"]["note"],
                BOARD_ETA_FROM_WAIT_NOTE
            );
        }
        let item = due_item(&store, &owner);
        assert_eq!(item.eta_ms, Some(259201000));
        assert_eq!(item.eta_source, Some(BoardEtaSource::Wait));
        store
            .with_read(|c| {
                let items = records::list_live_items(c, "reader-agent", id)?;
                assert_eq!(items[0].eta_ms, None);
                Ok(())
            })
            .unwrap();
    }
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE flow_template_instance SET next_fire_at_ms=NULL WHERE flow_id='timer'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(due_item(&store, &owner).eta_ms, None);
    for op in [
        json!({"op":"item","lane":id,"item":"Wait for date","eta_ms":i64::MAX}),
        json!({"op":"lane","lane":{"id":id,"title":"Timer","status":"open","items":[{"text":"Wait for date","state":"blocked","wait":{"ref":"flow:timer"},"eta_ms":i64::MAX}]}}),
    ] {
        assert_eq!(update(vec![op]).refused_count, 0);
        assert_eq!(due_item(&store, &owner).eta_ms, Some(21_601_000));
    }
    assert_eq!(
        update(vec![
            json!({"op":"item","lane":id,"item":"Wait for date","eta_ms":2000})
        ])
        .refused_count,
        0
    );
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(2000));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Manual));
}

#[test]
fn board_execution_due_query_seeks_primary_key() {
    let (_dir, store, _) = fixture();
    store
        .with_read(|c| {
            let plan = c
                .prepare(&format!("EXPLAIN QUERY PLAN {BOARD_EXECUTION_ETA_SQL}"))?
                .query_map(params!["task", "bg_due"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .join("\n");
            assert!(
                plan.contains("SEARCH owned_execution_deadline USING PRIMARY KEY"),
                "{plan}"
            );
            assert!(!plan.contains("SCAN "), "{plan}");

            let joined = c
                .prepare(&format!("EXPLAIN QUERY PLAN {BOARD_WORK_ETA_SQL}"))?
                .query_map(["wi_due"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .join("\n");
            assert!(
                joined.contains("SEARCH x USING") && joined.contains("SEARCH d USING PRIMARY KEY"),
                "{joined}"
            );
            assert!(!joined.contains("SCAN "), "{joined}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn default_board_read_excludes_retired_blocks() {
    let (_dir, store, owner) = fixture();
    let post = serde_json::from_value(json!({"lane":"artifacts","kind":"artifact","blockId":"archived","props":{},"sendId":"archive-post","now":200})).unwrap();
    store.board_owner_post(&owner, &post).unwrap();
    store
        .board_owner_retire(
            &owner,
            &BoardRetireInput {
                block_id: "archived".into(),
                send_id: "archive-retire".into(),
                now: Some(300),
            },
        )
        .unwrap();
    let (_, live) = store
        .board_agent_state_with_change_seq("reader-agent", 400)
        .unwrap();
    assert!(live.blocks.iter().all(|b| b.block_id != "archived"));
    let AgentBoardStateReply::State(retained) = store
        .board_agent_state(
            "reader-agent",
            &BoardStateInput {
                include_retired: true,
                ..Default::default()
            },
        )
        .unwrap()
    else {
        panic!("expected history")
    };
    assert!(retained
        .blocks
        .iter()
        .any(|b| b.block_id == "archived" && b.retired));
}

#[test]
fn idle_expiry_reads_no_blocks_or_writer_but_resolves_late_ended_waits() {
    use crate::flow_templates::{InstanceEvent, InstanceRecord};
    use std::sync::{mpsc, Arc};
    use std::time::Duration;
    let (_dir, store, owner) = fixture();
    let record = InstanceRecord {
        flow_id: "ended-flow".into(),
        template: "watch".into(),
        version: 1,
        agent_id: "reader-agent".into(),
        expires_at: 10000,
        seq: 1,
        params: None,
        next_fire_at_ms: None,
        fire_is_due: false,
    };
    store
        .flow_template_apply_event(InstanceEvent::Ended, &record, 200)
        .unwrap();
    let props = json!({"title":"late","status":"active","items":[
        {"id":"late","text":"late","state":"blocked","wait":{"on":"flow","ref":"flow:ended-flow"}}
    ]});
    post_lane(&store, &owner, "late", props.clone(), 300);
    let other = RoomIdentity::new("opencode", "other-owner");
    store
        .seed_board_agent_for_tests("other-agent", &other, AgentRole::Head)
        .unwrap();
    store
        .board_owner_post(
            &other,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: None,
                props: Some(json!({"text":"Other"})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: "other-status".into(),
                now: Some(300),
            },
        )
        .unwrap();
    post_lane(&store, &other, "foreign-wait", props, 300);
    let before = store
        .with_board_write_for_test(|c| records::get_lane(c, "reader-agent", "late"))
        .unwrap()
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "CREATE TEMP TRIGGER fail_wait_post BEFORE INSERT ON board_change_log
            WHEN NEW.subject_kind='lane' AND NEW.subject_id='late'
            BEGIN SELECT RAISE(ABORT,'wait post failed'); END;",
            )
        })
        .unwrap();
    assert!(store.flow_template_expire(400).is_err());
    store
        .with_board_write_for_test(|c| {
            assert_eq!(
                records::get_lane(c, "reader-agent", "late")?.unwrap(),
                before
            );
            c.execute_batch("DROP TRIGGER fail_wait_post;")
        })
        .unwrap();
    assert_eq!(store.flow_template_expire(400).unwrap(), 0);
    let after = store
        .with_board_write_for_test(|c| records::get_lane(c, "reader-agent", "late"))
        .unwrap()
        .unwrap();
    let foreign = store
        .with_board_write_for_test(|c| records::get_lane(c, "other-agent", "foreign-wait"))
        .unwrap()
        .unwrap();
    assert_eq!(
        foreign.rev, 1,
        "an ended flow cannot resolve another owner's wait"
    );
    let wait = |agent| {
        store
            .with_read(|c| Ok(records::get_item(c, agent, "late")?.unwrap().wait.unwrap()))
            .unwrap()
    };
    assert_eq!(wait("other-agent").resolution, None);
    assert_eq!(after.rev, before.rev + 1);
    assert_eq!(after.last_seq, before.last_seq + 1);
    assert_eq!(
        wait("reader-agent").resolution.as_deref(),
        Some("ended_without_resolving")
    );
    assert_eq!(wait("reader-agent").resolved_at, Some(400));
    let end_time = store
        .with_board_write_for_test(|c| {
            c.query_row(
                "SELECT ended_at_ms FROM flow_wait_end WHERE flow_id='ended-flow'",
                [],
                |r| r.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(
        end_time, 200,
        "late resolution must not rewrite the end marker"
    );
    store
        .with_conn_mut(|c| {
            use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
            c.authorizer(Some(|ctx: AuthContext<'_>| {
                if matches!(
                    ctx.action,
                    AuthAction::Read {
                        table_name: "board_block" | "board_lane",
                        ..
                    }
                ) {
                    Authorization::Deny
                } else {
                    Authorization::Allow
                }
            }))?;
            let waits = flow_wait::plan_template_waits(c, 500);
            c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            assert!(
                waits?.is_empty(),
                "idle expiry should not load lane or block bodies"
            );
            Ok(())
        })
        .unwrap();
    let before_decodes = decoded_blocks();
    assert_eq!(store.flow_template_expire(500).unwrap(), 0);
    assert_eq!(
        decoded_blocks(),
        before_decodes,
        "idle expiry parsed board projections"
    );

    let store = Arc::new(store);
    let (locked_tx, locked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let writer_store = Arc::clone(&store);
    let writer = std::thread::spawn(move || {
        writer_store
            .with_board_write_for_test(|_| {
                locked_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap()
    });
    locked_rx.recv().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let sweep = std::thread::spawn(move || {
        let before = decoded_blocks();
        let result = store.flow_template_expire(600);
        done_tx.send((result, decoded_blocks() - before)).unwrap();
    });
    let idle = done_rx.recv_timeout(Duration::from_secs(2));
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    sweep.join().unwrap();
    let (result, decodes) = idle.expect("idle expiry attempted to acquire the writer connection");
    assert_eq!(result.unwrap(), 0);
    assert_eq!(decodes, 0);
}

#[test]
fn detail_reads_only_the_requested_native_revision_lineage() {
    let (_dir, store, owner) = fixture();
    for (i, block) in ["wanted", "unrelated", "wanted"].into_iter().enumerate() {
        let input = serde_json::from_value(json!({"lane":"artifacts","kind":"artifact","blockId":block,"props":{},"sendId":format!("post-{i}"),"now":200+i})).unwrap();
        store.board_owner_post(&owner, &input).unwrap();
    }
    let reply = store
        .board_agent_show_detail(
            &owner,
            &BoardDetailInput {
                block_ids: vec!["wanted".into(), "missing".into(), "wanted".into()],
            },
            300,
        )
        .unwrap();
    let expected = vec![
        json!({"seq":2,"rev":1,"retired":false,"supersedes":null}),
        json!({"seq":4,"rev":2,"retired":false,"supersedes":2}),
    ];
    assert_eq!(reply.blocks.len(), 2);
    assert_eq!(reply.blocks[0].revision_lineage, expected);
    assert_eq!(reply.blocks[1], reply.blocks[0]);
    assert_eq!(reply.missing, ["missing"]);
}

#[test]
fn a_lane_can_hold_two_items_waiting_on_one_flow() {
    let (_dir, store, owner) = fixture();
    let flow = crate::flow_templates::InstanceRecord {
        flow_id: "two-items".into(),
        template: "watch".into(),
        version: 1,
        agent_id: "reader-agent".into(),
        expires_at: 1000,
        seq: 1,
        params: None,
        next_fire_at_ms: None,
        fire_is_due: false,
    };
    store
        .flow_template_apply_event(crate::flow_templates::InstanceEvent::Created, &flow, 100)
        .unwrap();
    let update = serde_json::from_value(
        json!({"now":200,"ops":[{"op":"lane","lane":{"title":"Two waits","status":"open","items":[
        {"text":"One","state":"blocked","wait":{"ref":"flow:two-items"}},
        {"text":"Two","state":"blocked","wait":{"ref":"flow:two-items"}}]}}]}),
    )
    .unwrap();
    assert_eq!(
        store
            .board_owner_update(&owner, &update)
            .unwrap()
            .refused_count,
        0
    );
    store
        .flow_template_apply_event(
            crate::flow_templates::InstanceEvent::Ended,
            &crate::flow_templates::InstanceRecord { seq: 2, ..flow },
            300,
        )
        .unwrap();
    let resolved = store.with_read(|c| c.query_row("SELECT count(*) FROM board_item WHERE agent='reader-agent' AND wait_ref='flow:two-items' AND wait_resolution IS NOT NULL", [], |r| r.get::<_,i64>(0))).unwrap();
    assert_eq!(resolved, 2);
}

#[test]
fn expiry_preflight_preserves_deadlines_end_markers_and_notices() {
    use crate::flow_templates::{InstanceEvent, InstanceRecord};
    let (_dir, store, _owner) = fixture();
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES('deadline-agent','Deadline','d','head','p',1,1)", [])?;
        Ok(())
    }).unwrap();
    let mut record = InstanceRecord {
        flow_id: "deadline-flow".into(),
        template: "watch".into(),
        version: 1,
        agent_id: "deadline-agent".into(),
        expires_at: 1000,
        seq: 1,
        params: None,
        next_fire_at_ms: None,
        fire_is_due: false,
    };
    store
        .flow_template_apply_event(InstanceEvent::Created, &record, 100)
        .unwrap();
    assert_eq!(store.flow_template_expire(999).unwrap(), 0);
    assert_eq!(store.flow_template_expire(1000).unwrap(), 1);
    store
        .with_board_write_for_test(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT ended_at_ms FROM flow_wait_end WHERE flow_id='deadline-flow'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                1000
            );
            c.execute(
                "DELETE FROM flow_wait_end WHERE flow_id='deadline-flow'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.flow_template_expire(1001).unwrap(), 0);
    store
        .with_board_write_for_test(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT ended_at_ms FROM flow_wait_end WHERE flow_id='deadline-flow'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                1001
            );
            Ok(())
        })
        .unwrap();
    record.seq = 2;
    record.expires_at = 2000;
    store
        .flow_template_apply_event(InstanceEvent::Extended, &record, 1500)
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT count(*) FROM flow_wait_end WHERE flow_id='deadline-flow'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(store.flow_template_expire(2000).unwrap(), 1);
}
