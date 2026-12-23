async fn marked_board_rig() -> Rig {
    use prefrontal_core_store::AlfonsoCoreStore;
    let (handler, root) = crate::bind_identity_tests::initialized_handler_with_store(
        |descriptor| {
            AlfonsoCoreStore::open(descriptor)
        },
        |_| {},
    );
    Rig::start(handler, root).await
}

#[tokio::test]
async fn marked_board_versions_watch_wakes_on_native_post_and_matches_versions_read() {
    use prefrontal_core_store::agent_registry::AgentRole;
    let mut rig = marked_board_rig().await;
    let state = rig.state();
    state
        .store
        .seed_board_boot_agent_for_tests("ag_watch", "ses_watch", AgentRole::Head)
        .unwrap();
    assert_eq!(
        WatchOp::BoardVersions.input_tables().unwrap(),
        ["board_owner_generation", "entorhinal_residence"]
    );
    let phone = rig.phone(41).await;
    let targets = json!({"agentIds": ["ag_watch", "ag_missing"]});
    let corr = rig
        .send(phone, "board.versions_watch", targets.clone())
        .await;
    let full = rig.next(phone, corr).await.notice();
    assert_eq!(full["boards"][0]["agentId"], "ag_watch");
    assert_eq!(full["boards"][1]["error"]["code"], "not_found");

    state.store.board_owner_post(
        &RoomIdentity::new("opencode", "ses_watch"),
        &serde_json::from_value(json!({"lane":"status", "kind":"status", "props":{"text":"Working"}, "blockId":"status", "sendId":"native-watch"})).unwrap(),
    ).unwrap();
    let hint = rig
        .next_within(
            phone,
            corr,
            board::BOARD_MIN_INTERVAL + Duration::from_millis(500),
        )
        .await
        .expect("a native board write wakes the watch")
        .notice();
    let read = rig.read(phone, "board.versions", targets).await.unwrap();
    assert_eq!(hint["boards"], json!([read["boards"][0]]));
    assert_ne!(hint["boards"][0]["version"], full["boards"][0]["version"]);
    assert_eq!(
        rig.read(phone, "board.ack", json!({"agentId":"ag_watch", "seq":99}))
            .await
            .unwrap(),
        json!({"agentId":"ag_watch", "seenSeq":1})
    );
    assert_eq!(
        rig.read(phone, "board.ack", json!({"agentId":"ag_watch", "seq":-1}))
            .await,
        Err("invalid_request".into())
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn marked_board_versions_watch_hints_flow_wait_end_without_a_board_write() {
    use prefrontal_core_store::agent_registry::AgentRole;
    let mut rig = marked_board_rig().await;
    let state = rig.state();
    let store = &state.store;
    store
        .seed_board_boot_agent_for_tests("ag_waiter", "ses_waiter", AgentRole::Head)
        .unwrap();
    store.with_board_write_for_test(|conn| conn.execute("INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state) VALUES('watched-flow','watcher',1,'ag_waiter',9999999999999,1,'live')", [])).unwrap();
    let update = store.board_owner_update(
        &RoomIdentity::new("opencode", "ses_waiter"),
        &serde_json::from_value(json!({"ops":[{"op":"lane", "lane":{
            "title":"Waiting", "status":"Working", "items":[
                {"text":"Wait for watcher", "state":"blocked", "wait":{"ref":"flow:watched-flow"}}
            ]
        }}]})).unwrap(),
    ).unwrap();
    assert_eq!(update.refused_count, 0, "{update:?}");
    let phone = rig.phone(41).await;
    let target = json!({"agentId":"ag_waiter"});
    let before = rig
        .read(phone, "board.state", target.clone())
        .await
        .unwrap();
    let wait = "/laneBlocks/0/items/0/wait";
    assert_eq!(before.pointer(wait).unwrap()["ref_state"], "pending");
    let corr = rig
        .send(
            phone,
            "board.versions_watch",
            json!({"agentIds":["ag_waiter"]}),
        )
        .await;
    let full = rig.next(phone, corr).await.notice();
    assert_eq!(full["boards"][0]["version"], before["version"]);

    // Isolate the end marker from writes to the install, flow instance or board.
    let feed = store.change_feed().subscribe(Some(&["flow_wait_end"]));
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO flow_wait_end(flow_id,ended_at_ms) VALUES('watched-flow',?1)",
                [i64::try_from(crate::now_ms()).unwrap()],
            )
        })
        .unwrap();
    assert!(feed
        .take()
        .expect("an end marker publishes to the feed")
        .tables
        .contains("flow_wait_end"));
    let hint = rig
        .next_within(
            phone,
            corr,
            board::BOARD_MIN_INTERVAL + Duration::from_millis(500),
        )
        .await
        .expect("the end marker wakes the board watch")
        .notice();
    let after = rig.read(phone, "board.state", target).await.unwrap();
    assert_eq!(after["servedSeq"], before["servedSeq"]);
    assert_eq!(after.pointer(wait).unwrap()["ref_state"], "terminal");
    assert_eq!(
        after.pointer(wait).unwrap()["resolution"],
        "ended_without_resolving"
    );
    assert_ne!(after["version"], before["version"]);
    assert_eq!(
        hint["boards"],
        json!([{"agentId":"ag_waiter", "version":after["version"]}])
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn marked_rooms_refuse_a_retained_board_and_end_an_open_posts_watch() {
    let mut rig = marked_board_rig().await;
    let state = rig.state();
    let phone = rig.phone(41).await;
    let room = "rm_retained_board";
    seed_room(&state, room);
    let input =
        json!({"roomId": room, "sinceSeq": 0, "harness":"opencode", "sessionId":"ses_room_host"});
    let corr = rig.send(phone, "rooms.posts_watch", input.clone()).await;
    rig.next(phone, corr).await.notice();

    // Simulate the room becoming invisible while the subscription is live,
    // without deleting the retained history or swapping the process's store.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute("UPDATE rooms SET mode='board' WHERE room_id=?1", [room])
        })
        .unwrap();
    assert!(matches!(rig.next(phone, corr).await, Reply::End));
    for method in [
        "rooms.read_for_user",
        "rooms.read",
        "rooms.board",
        "rooms.ack",
        "rooms.mark_read",
        "rooms.post",
        "rooms.invite",
        "rooms.leave",
    ] {
        assert_eq!(
            rig.read(phone, method, input.clone()).await,
            Err("not_found".into()),
            "{method}"
        );
    }
    assert_eq!(state.store.room_mode(room).unwrap(), Some(RoomKind::Board));
    rig.module.shutdown().await;
}

#[tokio::test]
async fn basal_board_read_pages_native_boards_by_agent_with_entry_keys() {
    use prefrontal_core_module::{
        flow_sinks::{dispatch_test, BOARD_READ_OP},
        status_line::StatusLineHolder,
    };
    use prefrontal_core_store::{
        agent_registry::AgentRole, dev_descriptor, AlfonsoCoreStore, ScratchDir,
    };
    let dir = ScratchDir::new("basal-board-read-boot");
    let descriptor = dev_descriptor(
        "basal-board-read-boot",
        dir.join("store.sqlite").to_string_lossy(),
    );
    let native = Arc::new(AlfonsoCoreStore::open(&descriptor).unwrap());
    for agent in ["ag_a", "ag_b", "ag_native"] {
        native
            .seed_board_boot_agent_for_tests(agent, agent, AgentRole::Head)
            .unwrap();
    }
    let status = |send_id: &str| {
        serde_json::from_value(json!({
        "lane":"status", "kind":"status", "props":{"text":"Working"}, "blockId":"status", "sendId":send_id,
    })).unwrap()
    };
    for agent in ["ag_a", "ag_b"] {
        native
            .board_owner_post(&RoomIdentity::new("opencode", agent), &status(agent))
            .unwrap();
    }
    let hash = "0".repeat(64);
    let holder = Arc::new(StatusLineHolder::default());
    let read = |store: Arc<AlfonsoCoreStore>, cursor: Option<String>| {
        let holder = Arc::clone(&holder);
        let input = json!({"stamp":{"flow_id":"board-reader","flow_version":1,"code_hash":hash},"limit":1,"cursor":cursor});
        async move {
            dispatch_test(
                &store,
                &holder,
                Some("reserved:basal"),
                BOARD_READ_OP,
                input,
                400,
            )
            .unwrap()
        }
    };

    native
        .board_owner_post(
            &RoomIdentity::new("opencode", "ag_native"),
            &status("native-only"),
        )
        .unwrap();
    let new = read(native.clone(), None).await;
    let outer = |mut reply: Value| {
        reply.as_object_mut().unwrap().remove("seq");
        reply["boards"][0].as_object_mut().unwrap().remove("board");
        reply
    };
    assert_eq!(outer(new.clone()), json!({
        "boards":[{"agent_id":"ag_a","name":"ag_a"}], "next_cursor":"ag_a", "page_cap":16,
    }));
    assert_eq!(new["boards"][0]["name"], "ag_a");
    assert_eq!(
        new["boards"][0]["board"],
        serde_json::to_value(
            native
                .board_agent_state_with_change_seq("ag_a", 400)
                .unwrap()
                .1,
        )
        .unwrap()
    );
    assert!(new["boards"][0]["board"].get("sessionId").is_none());
    let second = read(native.clone(), Some("ag_a".into())).await;
    assert_eq!(second["boards"][0]["agent_id"], "ag_b");
    assert_eq!(second["next_cursor"], "ag_b");
    let third = read(native, Some("ag_b".into())).await;
    assert_eq!(third["boards"][0]["board"]["agentId"], "ag_native");
    assert!(third["next_cursor"].is_null());
}
