use crate::SharedStore;

mod board_wait_root_samples {
    include!("board_wait_root_samples.rs");
}

const SAMPLE_NOW: i64 = 1_700_000_000_000;
const SAMPLE_AGENT: &str = "ag_board_sample";
const SAMPLE_SESSION: &str = "ses_board_sample";
const MISSING_SAMPLE_AGENT: &str = "ag_missing";
const SAMPLE_ETA_ITEM: &str = "it_0000000000000002";

fn check_board_wire_samples(folder: &str, samples: &[(&str, Value)]) {
    use sha2::{Digest, Sha256};

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
    let update = std::env::var_os("UPDATE_NATIVE_BOARD_SAMPLES").map(PathBuf::from);
    let dir = update.as_deref().unwrap_or(&root).join(folder);
    if update.is_some() {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let check = |file: &str, bytes: &str| {
        let path = dir.join(file);
        if update.is_some() {
            std::fs::write(&path, bytes).unwrap();
        } else {
            let stored = std::fs::read_to_string(&path)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            assert_eq!(stored, bytes, "{} drifted from the handler", path.display());
        }
    };
    let mut sums = String::new();
    for (file, reply) in samples {
        let bytes = format!("{}\n", serde_json::to_string_pretty(reply).unwrap());
        check(file, &bytes);
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
    }
    check("SHA256SUMS", &sums);
}

fn post_wire_sample_status(store: &SharedStore, rev: i64, text: &str) {
    use prefrontal_core::rooms::types::{BoardPostInput, BoardWriteLane};

    store
        .board_owner_post(
            &RoomIdentity::new("opencode", SAMPLE_SESSION),
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: Some(rev),
                props: Some(json!({"text": text})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: format!("sample-status-{rev}"),
                now: Some(SAMPLE_NOW + rev),
            },
        )
        .unwrap();
}

fn seed_wire_sample_lane(store: &SharedStore) {
    use prefrontal_core::rooms::types::{BoardEnforcementCountersInput, BoardUpdateInput};

    // Use fixed IDs for the existing items so handler replies and fingerprints
    // stay reproducible. The normal lane write produces the item and lane history.
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
            VALUES(?1,'ln_0000000000000001','Release checks','In progress',1,0,?2,1)",
                rusqlite::params![SAMPLE_AGENT, SAMPLE_NOW],
            )?;
            conn.execute(
                "INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at) VALUES
            (?1,'it_0000000000000001','ln_0000000000000001',0,'Run sample checks','active',?2),
            (?1,'it_0000000000000002','ln_0000000000000001',1,'Review release notes','pending',?2)",
                rusqlite::params![SAMPLE_AGENT, SAMPLE_NOW],
            )?;
            Ok(())
        })
        .unwrap();
    let owner = RoomIdentity::new("opencode", SAMPLE_SESSION);
    let update = store.board_owner_update(&owner, &BoardUpdateInput {
        ops: vec![json!({"op":"lane", "lane": {
            "id":"ln_0000000000000001", "title":"Release checks", "status":"In progress",
            "items":[
                {"id":"it_0000000000000001", "text":"Run sample checks", "state":"done"},
                {"id":"it_0000000000000002", "text":"Review release notes", "state":"active"},
            ],
        }})],
        now: Some(SAMPLE_NOW + 3),
    }).unwrap();
    assert_eq!(update.refused_count, 0, "{update:?}");
    store
        .board_owner_counters(
            &owner,
            &BoardEnforcementCountersInput {
                turn_final_questions_without_ask: 1,
                rung3_nudges: 0,
                send_id: "sample-health".into(),
                now: Some(SAMPLE_NOW + 4),
            },
        )
        .unwrap();
}

#[tokio::test]
async fn native_board_wire_samples_match_live_replies() {
    use prefrontal_core_store::agent_registry::AgentRole;

    let mut rig = marked_board_rig().await;
    let state = rig.state();
    let store = &state.store;
    store
        .seed_board_boot_agent_for_tests(SAMPLE_AGENT, SAMPLE_SESSION, AgentRole::Head)
        .unwrap();
    post_wire_sample_status(store, 1, "Review in progress");
    post_wire_sample_status(store, 2, "Ready for sign-off");
    seed_wire_sample_lane(store);
    let phone = rig.phone(53).await;
    let board_params = json!({"agentId": SAMPLE_AGENT});
    let targets = json!({"agentIds": [SAMPLE_AGENT, MISSING_SAMPLE_AGENT]});

    let board = rig
        .read(phone, "board.state", board_params.clone())
        .await
        .unwrap();
    assert_eq!(board["servedSeq"], 4);
    let unchanged_item = &board["laneBlocks"][0]["items"][1];
    assert!(unchanged_item.get("eta_pushback_count").is_none());
    assert_eq!(unchanged_item["content_changed_at_ms"], SAMPLE_NOW + 3);
    let versions = rig
        .read(phone, "board.versions", targets.clone())
        .await
        .unwrap();
    assert_eq!(
        versions["boards"][0],
        json!({"agentId": SAMPLE_AGENT, "version": board["version"]})
    );
    assert_eq!(versions["boards"][1]["agentId"], MISSING_SAMPLE_AGENT);
    assert_eq!(versions["boards"][1]["error"]["code"], "not_found");
    let detail = rig
        .read(
            phone,
            "board.detail",
            json!({"agentId": SAMPLE_AGENT, "blockIds": ["status.main", "missing"]}),
        )
        .await
        .unwrap();
    assert_eq!(
        detail["blocks"][0]["revisionLineage"][1]["supersedes"], 1,
        "{detail}"
    );
    let ack = rig
        .read(
            phone,
            "board.ack",
            json!({"agentId": SAMPLE_AGENT, "seq": 100}),
        )
        .await
        .unwrap();
    assert_eq!(
        ack,
        json!({"agentId": SAMPLE_AGENT, "seenSeq": board["servedSeq"]})
    );
    let health = rig
        .read(phone, "board.health", board_params.clone())
        .await
        .unwrap();
    assert_eq!(health["humanSeenSeq"], ack["seenSeq"]);
    assert_eq!(
        rig.read(phone, "board.state", board_params).await.unwrap(),
        board
    );

    check_board_wire_samples(
        "board-agent-v1",
        &[
            ("state.json", board.clone()),
            ("versions.json", versions),
            ("detail.json", detail),
            ("health.json", health),
            ("ack.json", ack),
        ],
    );
    let first_read = wire_sample_board_read(store, &board);
    capture_wire_sample_timeline(&mut rig, phone).await;
    let pushed = capture_wire_sample_watch(&mut rig, phone, targets).await;
    let pushed_read = wire_sample_board_read(store, &pushed);
    capture_wire_sample_versions(&mut rig, phone, pushed).await;
    let unreadable_ask = wire_sample_unreadable_ask_read(store);
    check_board_wire_samples(
        "board-read-v2",
        &[
            ("reply.json", first_read),
            ("eta-pushback.json", pushed_read),
            ("ask-unreadable.json", unreadable_ask),
        ],
    );
    rig.module.shutdown().await;
}

/// A board whose two items wait on pending asks: one filed by the owner's own
/// session, one filed by a session the owner's ask tool can't see. Only the
/// second wait carries `ref_unreadable`.
fn wire_sample_unreadable_ask_read(store: &SharedStore) -> Value {
    use prefrontal_core::ask::types::RecordAskInput;
    use prefrontal_core_module::{
        flow_sinks::{dispatch_test, BOARD_READ_OP},
        status_line::StatusLineHolder,
    };
    use prefrontal_core_store::agent_registry::AgentRole;

    const AGENT: &str = "ag_unreadable_ask";
    const SESSION: &str = "ses_unreadable_ask";
    store
        .seed_board_agent_for_tests(AGENT, &RoomIdentity::new("opencode", SESSION), AgentRole::Head)
        .unwrap();
    for (request_id, asker) in [
        ("ask_sample_own", SESSION),
        ("ask_sample_foreign", "ses_other_head"),
    ] {
        let ask: RecordAskInput = serde_json::from_value(json!({
            "requestID": request_id, "recipientKind": "user", "askerSessionID": asker,
            "question": "Choose the next step?", "askedAt": SAMPLE_NOW - 1_000,
        }))
        .unwrap();
        store.record(&ask).unwrap();
    }
    store.with_board_write_for_test(|conn| {
        conn.execute("INSERT INTO board(agent,op_seq) VALUES(?1,1)", [AGENT])?;
        conn.execute("INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq) VALUES(?1,'ln_0000000000000004','Questions for the user','Waiting',1,0,?2,1)", rusqlite::params![AGENT, SAMPLE_NOW])?;
        conn.execute("INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since) VALUES
            (?1,'it_0000000000000005','ln_0000000000000004',0,'Wait on an ask this agent filed','blocked',?2,'ask:ask_sample_own','user',?2),
            (?1,'it_0000000000000006','ln_0000000000000004',1,'Wait on an ask another session filed','blocked',?2,'ask:ask_sample_foreign','user',?2)", rusqlite::params![AGENT, SAMPLE_NOW])?;
        Ok(())
    }).unwrap();
    let hash = "0".repeat(64);
    let request = json!({"agent": AGENT,
        "stamp": {"flow_id": "sample-board-reader", "flow_version": 1, "code_hash": hash}});
    let reply = dispatch_test(
        store,
        &Arc::new(StatusLineHolder::default()),
        Some("reserved:basal"),
        BOARD_READ_OP,
        request,
        SAMPLE_NOW as u64,
    )
    .unwrap();
    assert_eq!(reply["agentId"], AGENT, "{reply}");
    let items = &reply["laneBlocks"][0]["items"];
    assert_eq!(items[0]["wait"]["ref_state"], "pending", "{reply}");
    assert!(items[0]["wait"].get("ref_unreadable").is_none(), "{reply}");
    assert_eq!(items[1]["wait"]["ref_state"], "pending", "{reply}");
    assert_eq!(items[1]["wait"]["ref_unreadable"], true, "{reply}");
    reply
}

fn wire_sample_board_read(store: &SharedStore, board: &Value) -> Value {
    use prefrontal_core_module::{
        flow_sinks::{dispatch_test, BOARD_READ_OP},
        status_line::StatusLineHolder,
    };

    let hash = "0".repeat(64);
    let request =
        json!({"stamp":{"flow_id":"sample-board-reader","flow_version":1,"code_hash":hash}});
    let reply = dispatch_test(
        store,
        &Arc::new(StatusLineHolder::default()),
        Some("reserved:basal"),
        BOARD_READ_OP,
        request,
        SAMPLE_NOW as u64,
    )
    .unwrap();
    assert_eq!(
        reply["boards"],
        json!([{"agent_id": SAMPLE_AGENT, "name": SAMPLE_AGENT, "board": board}])
    );
    assert_eq!(reply["page_cap"], 16);
    assert_eq!(reply["next_cursor"], Value::Null);
    reply
}

async fn capture_wire_sample_timeline(rig: &mut Rig, phone: RouteHandle) {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

    let request = json!({"agentId": SAMPLE_AGENT, "limit": 2});
    let first = rig
        .read(phone, "agent.details", request.clone())
        .await
        .unwrap();
    let cursor = first["timeline"]["nextCursor"].as_str().unwrap();
    let decode = |cursor: &str| -> Value {
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(cursor).unwrap()).unwrap()
    };
    assert_eq!(
        decode(cursor),
        json!([1, SAMPLE_AGENT, "timeline", 3, "board", "1"])
    );
    let mut next_request = request.clone();
    next_request["timelineCursor"] = json!(cursor);
    let next = rig
        .read(phone, "agent.details", next_request.clone())
        .await
        .unwrap();
    assert_eq!(next["timeline"]["events"][0]["id"], "b2.0");
    assert_eq!(next["timeline"]["events"][1]["id"], "b1.0");
    assert!(next["timeline"].get("nextCursor").is_none());
    let mut legacy_request = request.clone();
    legacy_request["timelineCursor"] = json!(URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&json!([1, SAMPLE_AGENT, "timeline", 3, "", "1"])).unwrap()));
    let restarted = rig
        .read(phone, "agent.details", legacy_request.clone())
        .await
        .unwrap();
    assert_eq!(restarted["timeline"], first["timeline"]);
    let sample = |params, result: Value| {
        json!({
            "request": {"method": "agent.details", "params": params},
            "reply": {"result": {"timeline": result["timeline"]}},
        })
    };
    check_board_wire_samples(
        "agent-timeline-v2",
        &[
            ("timeline-first.json", sample(request, first)),
            ("timeline-next.json", sample(next_request, next)),
            (
                "timeline-pre-switch-cursor.json",
                sample(legacy_request, restarted),
            ),
        ],
    );
}

async fn capture_wire_sample_watch(rig: &mut Rig, phone: RouteHandle, targets: Value) -> Value {
    let method = "board.versions_watch";
    let corr = rig.send(phone, method, targets.clone()).await;
    let mut full = rig.next(phone, corr).await.notice();
    assert_eq!(full["full"], true);
    assert_eq!(
        full["boards"],
        rig.read(phone, "board.versions", targets.clone())
            .await
            .unwrap()["boards"]
    );
    post_wire_sample_status(&rig.state().store, 3, "Signed off");
    let mut changes = rig.next(phone, corr).await.notice();
    let versions = rig.read(phone, "board.versions", targets).await.unwrap();
    assert_eq!(changes["boards"], json!([versions["boards"][0]]));
    assert!(changes.get("full").is_none());
    assert!(cursor_seq(&changes) > cursor_seq(&full));
    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));

    let corr = rig
        .send(phone, method, json!({"agentIds": [MISSING_SAMPLE_AGENT]}))
        .await;
    let mut unknown = rig.next(phone, corr).await.notice();
    assert_eq!(unknown["boards"], json!([full["boards"][1]]));
    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));

    let route = rig.unauthenticated(54).await;
    let target = json!({"agentIds": [SAMPLE_AGENT]});
    let corr = rig.send(route, method, target.clone()).await;
    let mut refused = rig.next(route, corr).await.notice();
    assert_eq!(
        refused["boards"],
        rig.read(route, "board.versions", target).await.unwrap()["boards"]
    );
    assert!(refused["boards"][0]["error"]["code"].is_string());
    let (mut eta_pushback, pushed) = capture_wire_sample_eta_pushback(rig, phone).await;
    for notice in [&mut full, &mut changes, &mut unknown, &mut refused, &mut eta_pushback] {
        placeholders(notice);
    }
    check_board_wire_samples(
        "board-versions-watch-v2",
        &[
            ("full.json", full),
            ("changes.json", changes),
            ("error-entry.json", unknown),
            ("refused-entry.json", refused),
            ("eta-pushback.json", eta_pushback),
        ],
    );
    pushed
}

async fn capture_wire_sample_eta_pushback(rig: &mut Rig, phone: RouteHandle) -> (Value, Value) {
    use prefrontal_core::rooms::types::BoardUpdateInput;

    let state = rig.state();
    let set_eta = |time: i64, minutes: i64| {
        let update = state.store.board_owner_update(
            &RoomIdentity::new("opencode", SAMPLE_SESSION),
            &BoardUpdateInput {
                ops: vec![json!({"op":"item","lane":"ln_0000000000000001",
                                  "item":SAMPLE_ETA_ITEM,"eta_ms":SAMPLE_NOW + 60_000 * minutes})],
                now: Some(SAMPLE_NOW + time),
            },
        ).unwrap();
        assert_eq!(update.refused_count, 0, "{update:?}");
    };
    set_eta(5, 10);
    set_eta(6, 20);
    let corr = rig.send(phone, "board.versions_watch", json!({"agentIds": [SAMPLE_AGENT]})).await;
    let full = rig.next(phone, corr).await.notice();
    set_eta(7, 30);
    let notice = rig.next(phone, corr).await.notice();
    assert_ne!(notice["boards"][0]["version"], full["boards"][0]["version"]);
    assert!(cursor_seq(&notice) > cursor_seq(&full));
    let pushed = rig.read(phone, "board.state", json!({
        "agentId": SAMPLE_AGENT, "ifVersion": full["boards"][0]["version"]
    })).await.unwrap();
    assert_eq!(notice["boards"], json!([{"agentId": SAMPLE_AGENT, "version": pushed["version"]}]));
    let item = &pushed["laneBlocks"][0]["items"][1];
    assert_eq!(item["id"], SAMPLE_ETA_ITEM);
    assert_eq!(item["eta_ms"], SAMPLE_NOW + 30 * 60_000);
    assert_eq!(item["eta_pushback_count"], 2);
    assert_eq!(item["changed_at_ms"], SAMPLE_NOW + 7);
    assert_eq!(item["content_changed_at_ms"], SAMPLE_NOW + 3);
    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));
    (notice, pushed)
}

async fn capture_wire_sample_versions(rig: &mut Rig, phone: RouteHandle, pushed: Value) {
    use prefrontal_core::ask::types::RecordAskInput;
    use prefrontal_core_store::agent_registry::AgentRole;

    const HEAD: &str = "ag_unwritten_head";
    const RUNNER: &str = "ag_unwritten_runner";
    const TERMINAL: &str = "ag_terminal_waits";
    const SESSION: &str = "ses_terminal_waits";
    let state = rig.state();
    let store = &state.store;
    for (agent, harness, session) in [
        (HEAD, "opencode", "ses_unwritten_head"),
        (RUNNER, "claude-code", "ses_unwritten_runner"),
        (TERMINAL, "opencode", SESSION),
    ] {
        store
            .seed_board_agent_for_tests(
                agent,
                &RoomIdentity::new(harness, session),
                AgentRole::Head,
            )
            .unwrap();
    }
    let head = rig
        .read(phone, "board.state", json!({"agentId": HEAD}))
        .await
        .unwrap();
    let runner = rig
        .read(phone, "board.state", json!({"agentId": RUNNER}))
        .await
        .unwrap();
    assert_eq!(head["blocks"], json!([]));
    assert_eq!(runner["servedSeq"], 0);
    let unchanged = rig
        .read(
            phone,
            "board.state",
            json!({"agentId": HEAD, "ifVersion": head["version"]}),
        )
        .await
        .unwrap();
    assert_eq!(
        unchanged,
        json!({"agentId": HEAD, "unchanged": true, "version": head["version"]})
    );
    let versions = rig
        .read(
            phone,
            "board.versions",
            json!({"agentIds": [HEAD, RUNNER, MISSING_SAMPLE_AGENT]}),
        )
        .await
        .unwrap();
    assert_eq!(versions["boards"][0]["version"], head["version"]);
    assert_eq!(versions["boards"][1]["version"], runner["version"]);
    assert_eq!(versions["boards"][2]["error"]["code"], "not_found");

    for request_id in ["ask_sample_rotten", "ask_sample_recent_idle"] {
        let ask: RecordAskInput = serde_json::from_value(json!({
            "requestID": request_id, "recipientKind": "user", "askerSessionID": SESSION,
            "question": "Choose the next step?", "askedAt": SAMPLE_NOW - 1_000,
        }))
        .unwrap();
        store.record(&ask).unwrap();
    }
    store.with_board_write_for_test(|conn| {
        // Keep the ask references valid, but omit the consumed asks from board state.
        for (id, at) in [("ask_sample_rotten", SAMPLE_NOW), ("ask_sample_recent_idle", SAMPLE_NOW + 2)] {
            conn.execute("UPDATE ask_requests SET answer='yes',answered_at=?1,consumed_at=?2 WHERE request_id=?3", rusqlite::params![at, SAMPLE_NOW + 3, id])?;
        }
        conn.execute("INSERT INTO board_enforcement_state(session_id,last_observed_idle,last_idle_transition_ms) VALUES(?1,1,?2)", rusqlite::params![SESSION, SAMPLE_NOW + 1])?;
        conn.execute("INSERT INTO board(agent,op_seq) VALUES(?1,1)", [TERMINAL])?;
        conn.execute("INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq) VALUES(?1,'ln_0000000000000003','Terminal ref waits','Waiting',1,0,?2,1)", rusqlite::params![TERMINAL, SAMPLE_NOW])?;
        conn.execute("INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since) VALUES
            (?1,'it_0000000000000003','ln_0000000000000003',0,'Wait on an ask answered before going idle','blocked',?2,'ask:ask_sample_rotten','user',?2),
            (?1,'it_0000000000000004','ln_0000000000000003',1,'Wait on an ask answered after going idle','blocked',?2,'ask:ask_sample_recent_idle','user',?2)", rusqlite::params![TERMINAL, SAMPLE_NOW])?;
        Ok(())
    }).unwrap();
    let rotten = rig
        .read(phone, "board.state", json!({"agentId": TERMINAL}))
        .await
        .unwrap();
    let items = rotten["laneBlocks"][0]["items"].as_array().unwrap();
    assert_eq!(items[0]["wait"]["rotten"], true, "{rotten}");
    assert!(items[1]["wait"].get("rotten").is_none(), "{rotten}");
    check_board_wire_samples(
        "board-versions-v3",
        &[
            ("state.json", head),
            ("state-runner.json", runner),
            ("unchanged.json", unchanged),
            ("versions.json", versions),
            ("state-rotten-wait.json", rotten),
            ("state-eta-pushback.json", pushed),
        ],
    );
}
