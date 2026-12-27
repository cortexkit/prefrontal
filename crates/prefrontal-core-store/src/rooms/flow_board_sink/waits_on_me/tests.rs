use super::*;
use crate::agent_registry::AgentRole;
use crate::{dev_descriptor, open_cut_migrated_for_tests, ScratchDir};

fn fixture(name: &str) -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new(name);
    let store = open_cut_migrated_for_tests(&dev_descriptor(
        name,
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn seed_agent(store: &AlfonsoCoreStore, id: &str) {
    store
        .seed_board_boot_agent_for_tests(id, &format!("session-{id}"), AgentRole::Head)
        .unwrap();
}

fn scan_waits(store: &AlfonsoCoreStore, agent: &str, now: i64) -> Vec<(WaitKey, Value)> {
    store
        .with_read(|conn| {
            let mut owners = conn.prepare(
                "SELECT a.agent_id, a.name FROM board b JOIN agent a ON a.agent_id=b.agent
                 WHERE a.terminal_reason IS NULL ORDER BY a.agent_id",
            )?;
            let mut owners = owners.query([])?;
            let mut peers = HashMap::new();
            let mut matches = Vec::new();
            while let Some(row) = owners.next()? {
                let owner: String = row.get(0)?;
                let name: String = row.get(1)?;
                let head = crate::residence_session::board_head(conn, &owner)?;
                let mut render = waits::LaneRender::new(
                    conn,
                    &owner,
                    head.as_ref(),
                    now,
                    store.board_decision_wait_delay_ms(),
                )?;
                let mut lanes = records::list_live_lanes(conn, &owner)?;
                lanes.sort_unstable_by(|a, b| a.id.cmp(&b.id));
                for lane in lanes {
                    let mut items = records::list_live_items(conn, &owner, &lane.id)?;
                    items.sort_unstable_by(|a, b| a.id.cmp(&b.id));
                    for item in items {
                        if item.state != BoardLaneItemState::Blocked {
                            continue;
                        }
                        let Some(wait) = item.wait.as_ref() else {
                            continue;
                        };
                        let Some(reference) = wait.reference.as_deref() else {
                            continue;
                        };
                        if !names_agent(conn, reference, agent, &mut peers)? {
                            continue;
                        }
                        let eta = render.item(item.clone())?.eta_ms;
                        let entry = json!({
                            "agent_id":owner, "name":name, "lane_title":lane.title,
                            "item_id":item.id, "text":item.text, "wait_ref":reference,
                            "eta_ms":eta, "waited_ms":now.saturating_sub(wait.since).max(0),
                        });
                        matches.push(([owner.clone(), lane.id.clone(), item.id], entry));
                    }
                }
            }
            Ok(matches)
        })
        .unwrap()
}

#[test]
fn seeks_match_lane_scan_for_all_refs_and_cursor_pages() {
    let (_dir, store) = fixture("board-wait-equivalence");
    for id in ["target_agent", "a-owner", "z-owner", "terminal-owner"] {
        seed_agent(&store, id);
    }
    store.with_board_write_for_test(|conn| {
        conn.execute_batch(
            "UPDATE agent_identity_replica_agent SET name='Release Lead'
                WHERE agent_id IN ('target_agent', 'terminal-owner');
             UPDATE agent_identity_replica_agent SET terminal_reason='deleted',terminal_at_ms=3
                WHERE agent_id='terminal-owner';
             INSERT INTO board(agent) VALUES ('target_agent'), ('a-owner'), ('z-owner'), ('terminal-owner');
             INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,retired_at) VALUES
                ('target_agent','target','Targets','open',1,0,1,1,NULL),
                ('a-owner','a','First lane','open',1,2,1,1,NULL),
                ('a-owner','z','Second lane','open',1,1,1,1,NULL),
                ('a-owner','retired','Retired lane','open',1,0,1,1,3),
                ('z-owner','a','Other board','open',1,0,1,1,NULL),
                ('terminal-owner','a','Terminal board','open',1,0,1,1,NULL);
             INSERT INTO board_item(agent,id,lane_id,position,text,state,eta_ms,changed_at)
                VALUES ('target_agent','li_target','target',0,'Target with ETA','active',500,1);",
        )?;
        let mut insert = conn.prepare(
            "INSERT INTO board_item(agent,id,lane_id,position,text,state,retired_at,
                 changed_at,wait_ref,wait_on,wait_since)
             VALUES (?1,?2,?3,?4,?2,?5,?6,1,?7,'waiting',?8)",
        )?;
        for (position, (owner, id, lane, state, retired, reference, since)) in [
            ("a-owner", "z-peer-id", "a", "blocked", None, Some("peer:target_agent"), 4),
            ("a-owner", "a-item", "a", "blocked", None, Some("item:target_agent/li_target"), 2),
            ("a-owner", "peer-name", "z", "blocked", None, Some("peer:Release Lead"), 5),
            ("z-owner", "normalized-peer-name", "a", "blocked", None, Some("peer:  RELEASE LEAD  "), 200),
            ("a-owner", "retired-item", "a", "blocked", Some(3), Some("item:target_agent/li_target"), 1),
            ("a-owner", "retired-lane-item", "retired", "blocked", None, Some("peer:target_agent"), 1),
            ("terminal-owner", "terminal-owner-item", "a", "blocked", None, Some("peer:target_agent"), 1),
            ("a-owner", "done-item", "a", "done", None, Some("peer:target_agent"), 1),
            ("a-owner", "active-item", "a", "active", None, Some("item:target_agent/li_target"), 1),
            ("a-owner", "empty-target", "a", "blocked", None, Some("item:target_agent/"), 1),
            ("a-owner", "no-separator", "a", "blocked", None, Some("item:target_agent"), 1),
            ("a-owner", "other-target", "a", "blocked", None, Some("item:target_agent_other/li_target"), 1),
            ("a-owner", "other-peer", "a", "blocked", None, Some("peer:z-owner"), 1),
            ("a-owner", "unknown-peer", "a", "blocked", None, Some("peer:Unknown Agent"), 1),
            ("a-owner", "no-ref", "a", "blocked", None, None, 1),
        ].into_iter().enumerate() {
            insert.execute(params![owner, id, lane, position as i64, state, retired, reference, since])?;
        }
        for kind in ["ask", "flow", "work", "external", "consult"] {
            insert.execute(params!["a-owner", kind, "a", 0, "blocked", None::<i64>,
                format!("{kind}:target_agent"), 1])?;
        }
        Ok(())
    }).unwrap();

    let expected = scan_waits(&store, "target_agent", 100);
    assert_eq!(
        expected
            .iter()
            .map(|(key, _)| key[2].as_str())
            .collect::<Vec<_>>(),
        ["a-item", "z-peer-id", "peer-name", "normalized-peer-name"],
    );
    assert_eq!(expected[0].1["eta_ms"], 500);
    assert_eq!(expected[3].1["waited_ms"], 0);
    for after in std::iter::once(None).chain(expected.iter().map(|(key, _)| Some(key))) {
        for take in [0, 1, 2, 20] {
            let page: Vec<_> = expected
                .iter()
                .filter(|(key, _)| after.is_none_or(|after| key > after))
                .take(if take == 0 { usize::MAX } else { take })
                .cloned()
                .collect();
            assert_eq!(
                store
                    .flow_board_waits_on_agent("target_agent", after, take, 100)
                    .unwrap(),
                page,
                "after={after:?}, take={take}",
            );
        }
    }
}

#[test]
fn declined_peer_wait_does_not_take_a_page_slot_and_recreated_wait_returns() {
    use crate::entorhinal_residence::EntorhinalResidence;

    let (_dir, store) = fixture("board-declined-peer-wait");
    let owner = |id| RoomIdentity::new("opencode", format!("session-{id}"));
    let target = "target-agent";
    seed_agent(&store, target);
    for id in ["a-requester", "z-requester"] {
        seed_agent(&store, id);
        store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: id.into(),
                status: "held_here".into(),
                holder: Some("fixture".into()),
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms: 1,
            })
            .unwrap();
    }
    let run = |caller: &RoomIdentity, now, request| {
        let reply = store
            .board_owner_update(
                caller,
                &BoardUpdateInput {
                    ops: vec![request],
                    now: Some(now),
                },
            )
            .unwrap();
        assert_eq!(reply.refused_count, 0, "{:?}", reply.results);
        reply.results[0]["result"].clone()
    };
    let peer_ref = format!("peer:{target}");
    let start_wait = |id| {
        run(
            &owner(id),
            1_000,
            json!({"op":"lane","lane":{
                "title":"Waits","status":"","items":[
                    {"text":"Awaiting delivery","state":"blocked","wait":{"ref":peer_ref}}
                ]
            }}),
        )
    };
    let first = start_wait("a-requester");
    let second = start_wait("z-requester");
    let first_id = first["items"][0]["id"].as_str().unwrap();
    let second_id = second["items"][0]["id"].as_str().unwrap();
    let page = |after, now| {
        store
            .flow_board_waits_on_agent(target, after, 1, now)
            .unwrap()
    };
    let paired = |now| store.fleet_waits_on_agent(target, now).unwrap();

    let before = page(None, 1_000);
    assert_eq!(before[0].1["item_id"], first_id);
    assert_eq!(page(Some(&before[0].0), 1_000)[0].1["item_id"], second_id);
    assert_eq!(paired(1_000).len(), 2);

    run(
        &owner(target),
        2_000,
        json!({"op":"decline",
            "ref":format!("item:a-requester/{first_id}"),"reason":"Unavailable"
        }),
    );

    let after = page(None, 2_000);
    assert_eq!(after[0].1["item_id"], second_id);
    assert!(page(Some(&after[0].0), 2_000).is_empty());
    let after_paired = paired(2_000);
    assert_eq!(after_paired.len(), 1);
    assert_eq!(after_paired[0]["item_id"], second_id);

    let requester = owner("a-requester");
    let board = store.board_agent_show(&requester, 2_000).unwrap();
    let BoardLaneElement::Lane(lane) = &board.lane_blocks[0] else {
        panic!("expected a lane");
    };
    let item = &lane.items[0];
    assert_eq!(item.id, first_id);
    assert_eq!(item.state, BoardLaneItemState::Blocked);
    let wait = item.wait.as_ref().unwrap();
    assert_eq!(wait.r#ref.as_deref(), Some(peer_ref.as_str()));
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    assert_eq!(wait.declined_by.as_deref(), Some(target));
    assert_eq!(wait.declined_at_ms, Some(2_000));
    assert_eq!(wait.declined_reason.as_deref(), Some("Unavailable"));
    assert_eq!(wait.resolution, None);

    let lane_id = first["blockId"].as_str().unwrap();
    run(
        &requester,
        3_000,
        json!({"op":"item","lane":lane_id,"item":first_id,"state":"active"}),
    );
    run(
        &requester,
        4_000,
        json!({"op":"item","lane":lane_id,"item":first_id,"state":"blocked",
            "wait":{"ref":peer_ref}
        }),
    );
    assert_eq!(page(None, 4_000)[0].1["item_id"], first_id);
    let recreated_paired = paired(4_000);
    assert_eq!(recreated_paired.len(), 2);
    assert_eq!(recreated_paired[0]["item_id"], first_id);
}

#[test]
fn item_wait_no_eta_is_due_to_target_owner_until_the_target_gets_a_due_time() {
    const SINCE: i64 = 10_000;
    const DUE: i64 = SINCE + 6 * 60 * 60 * 1000;
    let (_dir, store) = fixture("board-item-wait-no-eta");
    for id in ["target-owner", "waiter", "upstream"] {
        seed_agent(&store, id);
    }
    store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "INSERT INTO board(agent) VALUES ('target-owner'), ('waiter'), ('upstream');
             INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq) VALUES
                ('target-owner','target-lane','Targets','open',1,0,1,1),
                ('waiter','waiting-lane','Waiting','open',1,0,1,1),
                ('upstream','upstream-lane','Upstream','open',1,0,1,1);
             INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at)
                VALUES ('target-owner','target','target-lane',0,'Target','active',1);",
            )?;
            conn.execute(
                "INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,
                                    wait_ref,wait_on,wait_since) VALUES
                ('waiter','waiting','waiting-lane',0,'Waiting','blocked',1,
                 'item:target-owner/target','target-owner',?1),
                ('upstream','upstream','upstream-lane',0,'Upstream','blocked',1,
                 'item:waiter/waiting','waiter',?1 + 100)",
                [SINCE],
            )?;
            Ok(())
        })
        .unwrap();

    let read = |agent| {
        let rows = store
            .flow_board_waits_on_agent(agent, None, 10, DUE)
            .unwrap();
        assert_eq!(rows.len(), 1);
        rows.into_iter().next().unwrap().1
    };
    let projected_wait = || {
        let (_, board) = store
            .board_agent_state_with_change_seq("waiter", DUE)
            .unwrap();
        json!(board)["laneBlocks"][0]["items"][0]["wait"].clone()
    };
    assert_eq!(read("target-owner")["eta_ms"], DUE);
    assert_eq!(read("target-owner")["eta_source"], "wait_item_no_eta");
    assert_eq!(read("target-owner")["lane_id"], "waiting-lane");
    assert_eq!(read("waiter")["eta_ms"], DUE);
    assert!(read("waiter").get("eta_source").is_none());
    assert_eq!(projected_wait()["target_item"], json!({"state":"active"}));

    let update = |sql: &str| {
        store
            .with_board_write_for_test(|conn| conn.execute_batch(sql))
            .unwrap();
    };
    update("UPDATE board_item SET eta_ms=20000 WHERE agent='target-owner'");
    assert_eq!(read("target-owner")["eta_ms"], 20_000);
    assert!(read("target-owner").get("eta_source").is_none());
    assert_eq!(read("waiter")["eta_ms"], 20_000);
    assert_eq!(
        projected_wait()["target_item"],
        json!({"state":"active","eta_ms":20_000})
    );

    update(
        "UPDATE board_item SET eta_ms=NULL,state='blocked',wait_on='waiter',
                wait_ref='peer:waiter',wait_since=30000 WHERE agent='target-owner'",
    );
    assert_eq!(read("target-owner")["eta_ms"], 30_000 + 6 * 60 * 60 * 1000);
    assert!(read("target-owner").get("eta_source").is_none());

    update(
        "UPDATE board_item SET state='done',wait_on=NULL,wait_ref=NULL,wait_since=NULL
                WHERE agent='target-owner'",
    );
    assert!(read("target-owner")["eta_ms"].is_null());
    assert!(read("target-owner").get("eta_source").is_none());
    assert!(read("waiter")["eta_ms"].is_null());
}

/// The six hours without an ETA ask another agent for one. Behind an agent's own
/// undated item they'd only make everything that waits on it look late.
#[test]
fn a_wait_on_ones_own_undated_item_has_no_date() {
    const SINCE: i64 = 10_000;
    const DUE: i64 = SINCE + 6 * 60 * 60 * 1000;
    let (_dir, store) = fixture("board-own-item-wait-no-eta");
    for id in ["target-owner", "waiter"] {
        seed_agent(&store, id);
    }
    let write = |sql: String| {
        store
            .with_board_write_for_test(|conn| conn.execute_batch(&sql))
            .unwrap();
    };
    write(format!(
        "INSERT INTO board(agent) VALUES ('target-owner'), ('waiter');
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq) VALUES
            ('target-owner','theirs','Theirs','open',1,0,1,1),
            ('waiter','mine','Mine','open',1,0,1,1);
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at) VALUES
            ('target-owner','target','theirs',0,'Target','active',1),
            ('waiter','release','mine',0,'Release','active',1);
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,
                                wait_ref,wait_on,wait_since) VALUES
            ('waiter','fix','mine',1,'Fix','blocked',1,'item:waiter/release','waiter',{SINCE})"
    ));
    let fix = || {
        let (_, board) = store
            .board_agent_state_with_change_seq("waiter", DUE + 1)
            .unwrap();
        let board = json!(board);
        let items = board["laneBlocks"][0]["items"].as_array().unwrap();
        let fix = items.iter().find(|item| item["id"] == "fix").unwrap();
        (fix["eta_ms"].clone(), fix["eta_source"].clone())
    };
    assert_eq!(fix(), (Value::Null, Value::Null));

    // Another agent's undated item at the end of the chain still gives the date.
    write(format!(
        "UPDATE board_item SET state='blocked',wait_on='target-owner',
                wait_ref='item:target-owner/target',wait_since={SINCE}
                WHERE agent='waiter' AND id='release'"
    ));
    assert_eq!(fix().0, DUE);
}

/// Work that was started again has no date at first. The eta that an item kept from
/// before must not come back into view then: it has often passed.
#[test]
fn a_chain_that_ends_at_undated_work_is_not_late_by_an_older_eta() {
    let (_dir, store) = fixture("board-item-chain-undated-work");
    for id in ["owner", "waiter"] {
        seed_agent(&store, id);
    }
    let write = |sql: &str| {
        store
            .with_board_write_for_test(|conn| conn.execute_batch(sql))
            .unwrap();
    };
    write(
        "INSERT INTO board(agent) VALUES ('owner'), ('waiter');
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq) VALUES
            ('owner','theirs','Theirs','open',1,0,1,1),
            ('waiter','mine','Mine','open',1,0,1,1);
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,eta_ms,
                                wait_ref,wait_on,wait_since) VALUES
            ('owner','slice','theirs',0,'Slice','blocked',1,NULL,'work:wi_again','worker',1),
            ('owner','release','theirs',1,'Release','blocked',1,10,'item:owner/slice','owner',1),
            ('waiter','update','mine',0,'Update','blocked',1,20,'item:owner/release','owner',1)",
    );
    let eta = |agent: &str, id: &str| {
        let (_, board) = store.board_agent_state_with_change_seq(agent, 100).unwrap();
        let board = json!(board);
        let items = board["laneBlocks"][0]["items"].as_array().unwrap();
        items.iter().find(|item| item["id"] == id).unwrap()["eta_ms"].clone()
    };
    assert_eq!(eta("owner", "release"), Value::Null);
    assert_eq!(eta("waiter", "update"), Value::Null);

    write("UPDATE board_item SET eta_ms=200 WHERE id='slice'");
    for (agent, id) in [
        ("owner", "slice"),
        ("owner", "release"),
        ("waiter", "update"),
    ] {
        assert_eq!(eta(agent, id), 200, "{id}");
    }
}

#[test]
fn waits_on_me_seeks_both_ranges_and_bounds_cold_page_reads() {
    use prefrontal_core::write_ledger::with_store_label;

    const AGENT: &str = "agent_00";
    let ledger = crate::write_ledger::IsolatedRegistry::install();
    let (_dir, store) = fixture("board-wait-index-pages");
    let owners: Vec<_> = (0..41).map(|id| format!("agent_{id:02}")).collect();
    for owner in &owners {
        seed_agent(&store, owner);
    }
    store.with_board_write_for_test(|conn| {
        let mut lane = conn.prepare(
            "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,retired_at)
             VALUES (?1,?2,?2,'open',1,?3,1,1,?4)",
        )?;
        let mut item = conn.prepare(
            "INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,
                                    retired_at,wait_ref,wait_on,wait_since)
             VALUES (?1,?2,?3,?4,?5,?6,1,?7,?8,?9,?10)",
        )?;
        let text = "x".repeat(96);
        for (i, owner) in owners.iter().enumerate() {
            conn.execute("INSERT INTO board(agent) VALUES (?1)", [owner])?;
            // Seven live lanes and 210 retired lanes per board. Scattered primary keys
            // put live items on the same table pages as history.
            for j in 0..217i64 {
                let lane_id = format!("lane-{j:03}");
                let retired = (j >= 7).then_some(2);
                lane.execute(params![owner, lane_id, j, retired])?;
                for k in 0..if retired.is_some() { 3i64 } else { 8 } {
                    let id = format!("li_{:08x}", ((8 * j + k) * 2_654_435_761) & 0xffff_ffff);
                    let reference = match (j, k) {
                        (0, 1) => Some(format!("item:{}/li_target", owners[(i + 1) % owners.len()])),
                        (0, 2) => Some(format!("peer:{}", owners[(i + 2) % owners.len()])),
                        (_, k) if k % 4 == 0 => Some(format!("ask:ask_{j:03}_{k}")),
                        _ => None,
                    };
                    let state = if reference.is_some() { "blocked" } else { "active" };
                    item.execute(params![owner, id, lane_id, k, text, state, retired, reference,
                        reference.as_ref().map(|_| "waiting"), reference.as_ref().map(|_| 1)])?;
                }
            }
        }
        Ok(())
    }).unwrap();

    store
        .with_read(|conn| {
            let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {WAIT_CANDIDATES_SQL}"))?;
            let details = stmt
                .query_map(
                    params![
                        "item:agent_00/",
                        "item:agent_000",
                        None::<String>,
                        None::<String>,
                        None::<String>
                    ],
                    |row| row.get::<_, String>(3),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                details
                    .iter()
                    .filter(|detail| detail.contains("SEARCH board_item USING")
                        && detail.contains("board_item_blocked_wait_ref")
                        && detail.contains("wait_ref>? AND wait_ref<?"))
                    .count(),
                2,
                "{details:#?}",
            );
            Ok(())
        })
        .unwrap();

    let cold_read = |label, read: &dyn Fn() -> Vec<(WaitKey, Value)>| {
        // A write commit clears the readers' page caches without changing the waits.
        store
            .with_board_write_for_test(|conn| {
                conn.execute("UPDATE board SET op_seq=op_seq+1 WHERE agent=?1", [AGENT])?;
                Ok(())
            })
            .unwrap();
        let rows = with_store_label(label, read);
        let domain = format!("store:{label}");
        let misses = ledger
            .registry
            .pending()
            .into_iter()
            .find(|row| row.domain == domain)
            .expect("the waits read must credit page misses")
            .read_bytes
            / 4096;
        (rows, misses)
    };
    let (expected, scan_pages) =
        cold_read("board-wait-lane-scan", &|| scan_waits(&store, AGENT, 100));
    let (actual, seek_pages) = cold_read("board-wait-index-seek", &|| {
        store
            .flow_board_waits_on_agent(AGENT, None, 3, 100)
            .unwrap()
    });
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 2);
    assert!(
        seek_pages < 150 && seek_pages * 4 < scan_pages,
        "indexed lookup read {seek_pages} pages, lane scan read {scan_pages}"
    );
}
