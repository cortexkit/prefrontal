use super::*;

fn read_lane(store: &AlfonsoCoreStore, owner: &RoomIdentity) -> BoardLaneBlock {
    store
        .board_agent_show(owner, 10_000_000)
        .unwrap()
        .lane_blocks
        .into_iter()
        .find_map(|element| match element {
            BoardLaneElement::Lane(lane) => Some(lane),
            _ => None,
        })
        .unwrap()
}

fn waiting_item<'a>(lane: &'a BoardLaneBlock, id: &str) -> &'a BoardLaneItem {
    lane.items.iter().find(|item| item.id == id).unwrap()
}

#[test]
fn wait_on_superseded_consult_reads_as_ended() {
    let (_dir, store, owner) = fixture();
    store
        .with_board_write_for_test(|c| {
            for (id, phase) in [("ct_done", "done"), ("ct_superseded", "superseded"), ("ct_live", "gather")] {
                c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                    VALUES(?1,'spec','primary','reader-owner','/fixture','{}','{}',?2,1000,2000,'/fixture','project_fixture',0)", params![id, phase])?;
            }
            Ok(())
        })
        .unwrap();
    post_lane(
        &store,
        &owner,
        "ln_11111111",
        json!({"title":"Specs","status":"open","items":[
            {"id":"done","text":"done","state":"blocked","wait":{"on":"athena","ref":"consult:ct_done","since_ms":1000}},
            {"id":"superseded","text":"superseded","state":"blocked","wait":{"on":"athena","ref":"consult:ct_superseded","since_ms":1000}},
            {"id":"live","text":"live","state":"blocked","wait":{"on":"athena","ref":"consult:ct_live","since_ms":1000}}
        ]}),
        1000,
    );
    store
        .with_board_write_for_test(|c| {
            records::replace_attachments(
                c,
                "reader-agent",
                "ln_11111111",
                &["ct_superseded".into(), "ct_live".into()],
            )
        })
        .unwrap();

    let lane = read_lane(&store, &owner);
    for (id, state, ended_at) in [
        ("done", BoardLaneRefState::Terminal, Some(2000)),
        ("superseded", BoardLaneRefState::Terminal, Some(2000)),
        ("live", BoardLaneRefState::Pending, None),
    ] {
        let wait = waiting_item(&lane, id).wait.as_ref().unwrap();
        assert_eq!(wait.ref_state, state, "{id}");
        assert_eq!(wait.ref_terminal_at_ms, ended_at, "{id}");
    }
    let [superseded, live] = lane.attached.as_slice() else {
        panic!("expected two consult attachments");
    };
    assert_eq!(superseded.status, "superseded");
    assert!(superseded.terminal);
    assert_eq!(superseded.updated_at_ms, 2000);
    assert_eq!(live.status, "gather");
    assert!(!live.terminal);
}

#[test]
fn wait_on_pruned_answered_ask_still_reads_as_ended() {
    let (_dir, store, owner) = fixture();
    store
        .with_board_write_for_test(|c| {
            // Asks to the person are kept forever, so the pruned ask is a
            // worker's question to its parent session.
            c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,question,asked_at,answered_at,resolution_at) VALUES
                ('ask_kept','user','reader-owner',NULL,'Kept?',1000,2000,9000),
                ('ask_pruned','parent_session','reader-owner','parent','Pruned?',1000,2000,3000),
                ('ask_open','user','reader-owner',NULL,'Open?',1000,NULL,NULL)", [])?;
            Ok(())
        })
        .unwrap();
    post_lane(
        &store,
        &owner,
        "ln_11111111",
        json!({"title":"Asks","status":"open","items":[
            {"id":"kept","text":"kept","state":"blocked","wait":{"on":"user","ref":"ask:ask_kept","since_ms":1000}},
            {"id":"pruned","text":"pruned","state":"blocked","wait":{"on":"user","ref":"ask:ask_pruned","since_ms":1000}},
            {"id":"open","text":"open","state":"blocked","wait":{"on":"user","ref":"ask:ask_open","since_ms":1000}}
        ]}),
        1000,
    );

    assert_eq!(store.prune_resolved_asks(5000, 10).unwrap(), 1);
    assert!(!store
        .with_read(|c| board_wait_target_exists(c, &owner, "ask:ask_pruned"))
        .unwrap());
    let lane = read_lane(&store, &owner);
    for (id, state, ended_at) in [
        ("kept", BoardLaneRefState::Terminal, Some(2000)),
        ("pruned", BoardLaneRefState::Terminal, Some(1000)),
        ("open", BoardLaneRefState::Pending, None),
    ] {
        let wait = waiting_item(&lane, id).wait.as_ref().unwrap();
        assert_eq!(wait.ref_state, state, "{id}");
        assert_eq!(wait.ref_terminal_at_ms, ended_at, "{id}");
    }
}

#[test]
fn wait_on_an_ask_the_owner_cannot_read_is_flagged_unreadable() {
    let (_dir, store, owner) = fixture();
    store
        .with_board_write_for_test(|c| {
            c.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,question,asked_at,answered_at) VALUES
                ('ask_own','user','reader-owner',NULL,'Own?',1000,NULL),
                ('ask_worker','parent_session','worker-session','reader-owner','Worker?',1000,NULL),
                ('ask_foreign','user','other-session',NULL,'Foreign?',1000,NULL),
                ('ask_foreign_closed','user','other-session',NULL,'Closed?',1000,2000)", [])?;
            Ok(())
        })
        .unwrap();
    post_lane(
        &store,
        &owner,
        "ln_11111111",
        json!({"title":"Asks","status":"open","items":[
            {"id":"own","text":"own","state":"blocked","wait":{"on":"user","ref":"ask:ask_own","since_ms":1000}},
            {"id":"worker","text":"worker","state":"blocked","wait":{"on":"user","ref":"ask:ask_worker","since_ms":1000}},
            {"id":"foreign","text":"foreign","state":"blocked","wait":{"on":"user","ref":"ask:ask_foreign","since_ms":1000}},
            {"id":"closed","text":"closed","state":"blocked","wait":{"on":"user","ref":"ask:ask_foreign_closed","since_ms":1000}}
        ]}),
        1000,
    );

    let lane = read_lane(&store, &owner);
    // Only a still-pending ask filed by another session, which the owner's ask
    // tool would refuse to show, carries the flag. A closed one is already ended.
    for (id, state, unreadable) in [
        ("own", BoardLaneRefState::Pending, false),
        ("worker", BoardLaneRefState::Pending, false),
        ("foreign", BoardLaneRefState::Pending, true),
        ("closed", BoardLaneRefState::Terminal, false),
    ] {
        let wait = waiting_item(&lane, id).wait.as_ref().unwrap();
        assert_eq!(wait.ref_state, state, "{id}");
        assert_eq!(wait.ref_unreadable, unreadable, "{id}");
    }
    let wire = serde_json::to_value(waiting_item(&lane, "own")).unwrap();
    assert!(wire["wait"].get("ref_unreadable").is_none(), "{wire}");
}

fn end_agent(store: &AlfonsoCoreStore, id: &str, merged_into: Option<&str>) {
    store
        .with_board_write_for_test(|c| {
            let replica: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='view' AND name='agent')",
                [],
                |r| r.get(0),
            )?;
            let table = if replica {
                "agent_identity_replica_agent"
            } else {
                "agent"
            };
            let reason = if merged_into.is_some() { "merged" } else { "deleted" };
            assert_eq!(
                c.execute(
                    &format!("UPDATE {table} SET terminal_reason=?2, terminal_at_ms=2000, merged_into_agent_id=?3 WHERE agent_id=?1"),
                    params![id, reason, merged_into],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
}

fn assert_waits_on_ended_agent(merged_into: Option<&str>) {
    let (_dir, store, owner) = fixture();
    let target = RoomIdentity::new("opencode", "target-owner");
    store
        .seed_board_agent_for_tests("target-agent", &target, AgentRole::Head)
        .unwrap();
    post_lane(
        &store,
        &target,
        "ln_22222222",
        json!({"title":"Target","status":"open","items":[{"id":"tx","text":"tx","state":"pending"}]}),
        1000,
    );
    post_lane(
        &store,
        &owner,
        "ln_11111111",
        json!({"title":"Waits","status":"open","items":[
            {"id":"peer","text":"peer","state":"blocked","wait":{"on":"target-agent","ref":"peer:target-agent","since_ms":1000}},
            {"id":"item","text":"item","state":"blocked","eta_ms":20_000,"wait":{"on":"target-agent","ref":"item:target-agent/tx","since_ms":1000}}
        ]}),
        1000,
    );
    let lane = read_lane(&store, &owner);
    for id in ["peer", "item"] {
        let wait = waiting_item(&lane, id).wait.as_ref().unwrap();
        assert_eq!(wait.ref_state, BoardLaneRefState::Pending, "{id}");
        assert_eq!(wait.ref_terminal_at_ms, None, "{id}");
    }

    end_agent(&store, "target-agent", merged_into);

    let lane = read_lane(&store, &owner);
    // The ended target item has no ETA, so both waits take the six-hour
    // no-ETA due time, not the item wait's own date.
    for (id, eta) in [("peer", 21_601_000), ("item", 21_601_000)] {
        let item = waiting_item(&lane, id);
        let wait = item.wait.as_ref().unwrap();
        assert_eq!(wait.ref_state, BoardLaneRefState::Terminal, "{id}");
        assert_eq!(wait.ref_terminal_at_ms, Some(2000), "{id}");
        assert_eq!(wait.since_ms, 1000, "{id}");
        assert_eq!(wait.agent_id.as_deref(), Some("target-agent"), "{id}");
        assert_eq!(item.eta_ms, Some(eta), "{id}");
    }
}

#[test]
fn peer_and_item_waits_on_deleted_agent_read_as_ended() {
    assert_waits_on_ended_agent(None);
}

#[test]
fn peer_and_item_waits_on_merged_agent_read_as_ended() {
    assert_waits_on_ended_agent(Some("reader-agent"));
}
