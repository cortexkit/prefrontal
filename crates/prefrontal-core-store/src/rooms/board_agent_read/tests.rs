use super::*;
use crate::agent_registry::{AgentResidence, AgentRole};
use crate::board_test_fixture::Fixture;

fn boot(fixture: &Fixture) -> AlfonsoCoreStore {
    AlfonsoCoreStore::open(&fixture.descriptor).unwrap()
}

fn seed(store: &AlfonsoCoreStore, agent: &str, session: &str, role: AgentRole) {
    store
        .seed_board_boot_agent_for_tests(agent, session, role)
        .unwrap();
}

fn write(store: &AlfonsoCoreStore, write: impl FnOnce(&Connection) -> rusqlite::Result<()>) {
    store
        .with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            write(&tx)?;
            tx.commit()
        })
        .unwrap();
}

fn ask(session: &str, question: &str, now: i64) -> RecordAskInput {
    serde_json::from_value(json!({"recipientKind":"user", "askerSessionID":session, "question":question, "askedAt":now})).unwrap()
}

fn state(store: &AlfonsoCoreStore, agent: &str, input: BoardStateInput) -> AgentBoardState {
    let AgentBoardStateReply::State(state) = store.board_agent_state(agent, &input).unwrap() else {
        panic!("expected full board")
    };
    state
}

#[test]
fn board_agent_ack_clamps_without_touching_board_change_signals() {
    let fixture = Fixture::fresh();
    let store = boot(&fixture);
    seed(&store, "ag_a", "owner", AgentRole::Head);
    let owner = RoomIdentity::new("opencode", "owner");
    for send_id in ["first", "second"] {
        let input =
            serde_json::from_value(json!({"lane":"status", "text":"Working", "sendId":send_id}))
                .unwrap();
        store.board_owner_post(&owner, &input).unwrap();
    }
    let changes = store.board_change_snapshot().unwrap();
    let outbox_and_generation = || {
        store.with_read(|conn| {
        let mut query = conn.prepare("SELECT outbox_seq,payload_json FROM bus_outbox WHERE family='board' ORDER BY outbox_seq")?;
        let rows = query.query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok((rows, crate::board_generations::agent_validator(conn, "ag_a")?))
    }).unwrap()
    };
    let writes = outbox_and_generation();
    assert!(!writes.0.is_empty());
    let (seq, before) = store
        .board_agent_state_with_change_seq("ag_a", 100)
        .unwrap();
    assert_eq!(before.served_seq, 2);
    for (requested, expected) in [(1, 1), (100, 2), (100, 2), (0, 2)] {
        assert_eq!(store.board_agent_ack("ag_a", requested).unwrap(), expected);
        let health = store.board_agent_health("ag_a").unwrap();
        assert_eq!((health.head_seq, health.human_seen_seq), (2, expected));
        let (after_seq, after) = store
            .board_agent_state_with_change_seq("ag_a", 100)
            .unwrap();
        assert_eq!(
            (after_seq, after.served_seq, &after.version),
            (seq, 2, &before.version)
        );
        assert_eq!(store.board_change_snapshot().unwrap(), changes);
        assert_eq!(outbox_and_generation(), writes);
    }
}

#[test]
fn board_agent_ack_refuses_invalid_and_missing_targets_without_initializing_heads() {
    let fixture = Fixture::fresh();
    let store = boot(&fixture);
    seed(&store, "ag_empty", "empty", AgentRole::Head);
    write(&store, |conn| {
        conn.execute(
            "INSERT INTO agent_identity_replica_agent (agent_id,name,name_version,name_normalization_version,tag,labels_json,role,workspace_id,created_at_ms,updated_at_ms,generation,row_json)
             VALUES ('ag_workspace','Workspace',1,1,'test','[]','workspace_head','workspace',1,1,1,'{}')",
            [],
        )?;
        Ok(())
    });
    seed(&store, "ag_hired", "hired", AgentRole::Hiree);
    seed(&store, "ag_assistant", "assistant", AgentRole::Assistant);
    assert_eq!(
        store.board_agent_ack("ag_empty", -1).unwrap_err().code,
        RoomStoreErrorCode::InvalidRequest
    );
    for agent in ["ag_empty", "ag_workspace", "ag_hired"] {
        assert_eq!(store.board_agent_ack(agent, 100).unwrap(), 0);
    }
    for agent in ["ag_assistant", "ag_absent"] {
        assert_eq!(
            store.board_agent_ack(agent, 100).unwrap_err().code,
            RoomStoreErrorCode::NotFound
        );
    }
    let rows: i64 = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM board) + (SELECT count(*) FROM board_seen)",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(rows, 0);
}

fn work(
    conn: &Connection,
    id: &str,
    session: &str,
    directory: &str,
    at: i64,
) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional) VALUES (?1,?2,?3,?2,'fixture-project',0)", params![session, directory, at])?;
    conn.execute("INSERT INTO work_items(id,type,title,status,claimed_by,created_by,created_at,updated_at) VALUES (?1,'task',?1,'in_progress',?2,?2,?3,?3)", params![id, session, at])?;
    Ok(())
}

#[test]
fn board_agent_read_versions_batches_keep_hits_and_misses_on_one_snapshot() {
    let fixture = Fixture::fresh();
    let store = boot(&fixture);
    for (agent, session) in [("ag_a", "a"), ("ag_b", "b")] {
        seed(&store, agent, session, AgentRole::Head);
    }
    let before_a = store.board_agent_state_with_change_seq("ag_a", 10).unwrap();
    let before_b = store
        .with_read(|conn| {
            store.build_agent_board(
                conn,
                "ag_b",
                Board::default(),
                false,
                store.board_decision_wait_delay_ms(),
            )
        })
        .unwrap();
    assert!(store
        .agent_board_state_cache
        .entries
        .lock()
        .unwrap()
        .contains_key("ag_a"));
    assert!(!store
        .agent_board_state_cache
        .entries
        .lock()
        .unwrap()
        .contains_key("ag_b"));
    let renders = store.board_state_read_calls.load(Ordering::Relaxed);
    let versions = store
        .agent_versions_in_snapshot(&["ag_a", "ag_b", "ag_b"], |index| {
            if index == 0 {
                write(&store, |conn| {
                    for agent in ["ag_a", "ag_b"] {
                        records::put_board(
                            conn,
                            agent,
                            &Board {
                                op_seq: 1,
                                ..Board::default()
                            },
                        )?;
                    }
                    Ok(())
                });
            }
        })
        .unwrap()
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        versions,
        [
            before_a.1.version.clone(),
            before_b.version.clone(),
            before_b.version.clone()
        ]
    );
    assert_eq!(
        store.board_state_read_calls.load(Ordering::Relaxed),
        renders + 1,
        "only cold B is rendered, once, from the batch snapshot"
    );
    assert!(
        !store
            .agent_board_state_cache
            .entries
            .lock()
            .unwrap()
            .contains_key("ag_b"),
        "B was rebuilt from a superseded generation"
    );
    let versions = store
        .board_agent_versions(&["ag_a", "ag_b"])
        .unwrap()
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_ne!(versions[0], before_a.1.version);
    assert_ne!(versions[1], before_b.version);
    assert!(store
        .agent_board_state_cache
        .entries
        .lock()
        .unwrap()
        .contains_key("ag_b"));
    let after = store.board_agent_state_with_change_seq("ag_a", 11).unwrap();
    assert!(after.0 > before_a.0);
    assert_eq!(
        (after.1.served_seq, after.1.version),
        (1, versions[0].clone())
    );
}

#[test]
fn board_agent_read_follow_head_without_moving_the_board_or_stranding_waits() {
    let fixture = Fixture::fresh();
    let store = boot(&fixture);
    seed(&store, "ag_a", "old", AgentRole::Head);
    seed(&store, "ag_b", "peer", AgentRole::Head);
    let old = RoomIdentity::new("opencode", "old");
    let outcome = store
        .board_owner_ask(
            &old,
            &ask("old", "Old question", 100),
            "old-ask",
            "old-fingerprint",
            100,
        )
        .unwrap();
    assert_eq!(
        store.board_agent_health("ag_a").unwrap().open_asks[0].request_id,
        outcome.request_id
    );
    write(&store, |conn| {
        work(conn, "wi_old", "old", "/old", 101)?;
        work(conn, "wi_new", "new", "/new", 201)?;
        crate::ask::record_ask_conn(conn, &ask("new", "New question", 200))?;
        records::put_board(
            conn,
            "ag_b",
            &Board {
                op_seq: 1,
                ..Board::default()
            },
        )?;
        for agent in ["ag_a", "ag_b"] {
            conn.execute("INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq) VALUES(?1,'lane','Plan','Ready',1,0,1,1)", [agent])?;
        }
        conn.execute("INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,eta_ms) VALUES('ag_a','target','lane',0,'Finish','done',50,200)", [])?;
        conn.execute("INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since) VALUES('ag_b','waiter','lane',0,'Waiting','blocked',10,'item:ag_a/target','stored on',10)", [])?;
        Ok(())
    });
    let before = store
        .board_agent_state_with_change_seq("ag_a", 250)
        .unwrap();
    let peer_before = state(&store, "ag_b", BoardStateInput::default());
    assert_eq!(
        before
            .1
            .blocks
            .iter()
            .map(|b| b.block_id.as_str())
            .collect::<Vec<_>>(),
        [outcome.block_id.as_str(), "wi_old"]
    );
    assert!(before.1.work_summary.is_some());
    let old_residence = store
        .get_agent_row("ag_a")
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let moved = AgentResidence {
        address_json: json!({"server":"server","session":"new","version":1}).to_string(),
        epoch: old_residence.epoch + 1,
        ..old_residence.clone()
    };
    store
        .set_runner_head_residence("ag_a", Some(&old_residence), &moved, 251)
        .unwrap();
    let version = store
        .board_agent_versions(&["ag_a"])
        .unwrap()
        .remove(0)
        .unwrap();
    let after = store
        .board_agent_state_with_change_seq("ag_a", 252)
        .unwrap();
    assert!(
        after.0 > before.0,
        "the residence transaction advances board_change_seq without an op"
    );
    assert_ne!(version, before.1.version);
    assert_eq!(after.1.version, version);
    assert_eq!(after.1.served_seq, before.1.served_seq);
    assert_eq!(after.1.lane_blocks, before.1.lane_blocks);
    assert_eq!(after.1.blocks[0].props["question"], "New question");
    assert_eq!(after.1.blocks[1].block_id, "wi_new");
    assert_eq!(
        store.board_agent_health("ag_a").unwrap().open_asks[0].asked_at,
        200
    );
    let peer_after = state(&store, "ag_b", BoardStateInput::default());
    assert_eq!(peer_after.version, peer_before.version);
    let peer_wire = serde_json::to_value(peer_after).unwrap();
    assert_eq!(
        peer_wire["laneBlocks"][0]["items"][0]["wait"]["ref_state"],
        "terminal"
    );
    assert_eq!(
        peer_wire["laneBlocks"][0]["items"][0]["wait"]["on"],
        "stored on"
    );
    assert_eq!(peer_wire["laneBlocks"][0]["items"][0]["eta_ms"], 200);
    assert_eq!(
        store.board_agent_show(&old, 252).unwrap_err().code,
        RoomStoreErrorCode::Forbidden
    );
    write(&store, |conn| {
        conn.execute("INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated) VALUES('bg_manage','new','pending',1,1)", [])?;
        Ok(())
    });
    let managed = state(&store, "ag_a", BoardStateInput::default());
    assert_eq!(managed.lane_blocks, before.1.lane_blocks);
    assert!(managed.blocks.is_empty());
    assert!(managed.work_summary.is_none());
    assert!(store
        .board_agent_health("ag_a")
        .unwrap()
        .open_asks
        .is_empty());
    assert_eq!(
        store
            .board_agent_detail(
                "ag_a",
                &BoardDetailInput {
                    block_ids: vec!["lane".into()]
                }
            )
            .unwrap()
            .blocks
            .len(),
        1
    );
    write(&store, |conn| {
        conn.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('remote','remote','paired')", [])?;
        conn.execute("UPDATE agent_residence SET residence_machine_id='remote',residence_epoch=residence_epoch+1 WHERE agent_id='ag_a'", [])?;
        Ok(())
    });
    let remote = serde_json::to_value(state(&store, "ag_b", BoardStateInput::default())).unwrap();
    let remote_waiter = &remote["laneBlocks"][0]["items"][0];
    assert_eq!(remote_waiter["wait"]["ref_state"], "unknown");
    assert_eq!(remote_waiter["eta_ms"], 10 + 21_600_000);
    assert_eq!(remote_waiter["eta_source"], "wait_unresolved");
}

#[test]
fn board_agent_read_detail_lineage_includes_exactly_one_revision_for_item_patch() {
    let fixture = Fixture::fresh();
    let store = boot(&fixture);
    seed(&store, "ag_a", "head", AgentRole::Head);
    let owner = RoomIdentity::new("opencode", "head");
    let update = |now, ops| {
        store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    now: Some(now),
                    ops,
                },
            )
            .unwrap()
    };
    let created = update(
        10,
        vec![
            json!({"op":"lane","lane":{"title":"Plan","status":"Ready","items":[{"text":"First","state":"pending"}]}}),
        ],
    );
    assert_eq!(created.refused_count, 0, "{created:?}");
    let id = created.results[0]["result"]["blockId"].as_str().unwrap();
    let input = BoardDetailInput {
        block_ids: vec![id.into(), "absent".into()],
    };
    let before = store.board_agent_detail("ag_a", &input).unwrap();
    assert_eq!(before.missing, ["absent"]);
    assert_eq!(
        before.blocks[0].revision_lineage,
        [json!({"seq":1,"rev":1,"retired":false,"supersedes":null})]
    );
    let item = before.blocks[0].block.props["items"][0]["id"]
        .as_str()
        .unwrap();
    let patched = update(
        20,
        vec![json!({"op":"item","lane":id,"item":item,"state":"active"})],
    );
    assert_eq!(patched.refused_count, 0, "{patched:?}");
    let detail = store.board_agent_detail("ag_a", &input).unwrap();
    assert_eq!(detail.blocks[0].block.props["items"][0]["state"], "active");
    assert_eq!(
        detail.blocks[0].revision_lineage,
        [
            before.blocks[0].revision_lineage[0].clone(),
            json!({"seq":2,"rev":2,"retired":false,"supersedes":1})
        ]
    );
}

#[test]
fn board_agent_read_bv2_excludes_ask_age_and_rotten_but_hashes_decline() {
    let fixture = Fixture::fresh();
    let store = boot(&fixture);
    seed(&store, "ag_a", "head", AgentRole::Head);
    let owner = RoomIdentity::new("opencode", "head");
    store
        .board_owner_ask(
            &owner,
            &ask("head", "Proceed?", 10),
            "ask",
            "fingerprint",
            10,
        )
        .unwrap();
    write(&store, |conn| {
        conn.execute("INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq) VALUES('ag_a','lane','Plan','Ready',1,0,1,1)", [])?;
        conn.execute("INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since,wait_declined_by,wait_declined_at) VALUES('ag_a','waiter','lane',0,'Waiting','blocked',11,'peer:ag_b','peer',11,'ag_b',12)", [])?;
        conn.execute("INSERT INTO board_enforcement_state(session_id,last_idle_transition_ms) VALUES ('head',13)", [])?;
        Ok(())
    });
    let early = state(
        &store,
        "ag_a",
        BoardStateInput {
            now: Some(50),
            ..Default::default()
        },
    );
    let late = state(
        &store,
        "ag_a",
        BoardStateInput {
            now: Some(BOARD_WAIT_ROT_MS + 100),
            ..Default::default()
        },
    );
    assert_ne!(
        early.blocks[0].props["ageMs"],
        late.blocks[0].props["ageMs"]
    );
    assert_ne!(early.lane_blocks, late.lane_blocks);
    assert_eq!(early.fingerprint().unwrap(), late.fingerprint().unwrap());
    assert_eq!(early.version, late.version);
    write(&store, |conn| {
        conn.execute(
            "UPDATE board_item SET wait_declined_reason='Busy' WHERE agent='ag_a'",
            [],
        )?;
        Ok(())
    });
    let version = store
        .board_agent_versions(&["ag_a"])
        .unwrap()
        .remove(0)
        .unwrap();
    assert_ne!(
        early.version, version,
        "only decline metadata changed, not op_seq"
    );
}

#[test]
fn board_agent_read_head_without_a_board_tracks_work_without_creating_a_row() {
    let fixture = Fixture::fresh();
    let store = boot(&fixture);
    seed(&store, "ag_a", "head", AgentRole::Head);
    write(&store, |conn| {
        work(conn, "wi_current", "head", "/project", 10)
    });
    let before = store.board_agent_state_with_change_seq("ag_a", 11).unwrap();
    write(&store, |conn| {
        conn.execute(
            "UPDATE work_items SET title='New title' WHERE id='wi_current'",
            [],
        )?;
        Ok(())
    });
    let after = store.board_agent_state_with_change_seq("ag_a", 12).unwrap();
    assert!(after.0 > before.0);
    assert_ne!(after.1.version, before.1.version);
    assert_eq!(after.1.blocks[0].props["title"], "New title");
    assert_eq!(after.1.served_seq, 0);
    assert!(store
        .with_read(|conn| records::get_board(conn, "ag_a"))
        .unwrap()
        .is_none());
}
