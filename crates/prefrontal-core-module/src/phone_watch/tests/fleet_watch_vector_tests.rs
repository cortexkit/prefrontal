//! Fleet reads and watch frames captured as app samples.

use super::*;

#[tokio::test]
async fn fleet_status_watch_sets_and_clears_the_last_turn_failure() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    store
        .register_inbox_test_head("agent-a", "opencode", "ses-a")
        .unwrap();
    store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[{"project_id":"project-agent-a", "workspace_id":null, "roots":["/p1"]}]
            }))
            .unwrap(),
        )
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
            model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES('agent-a','runner','opencode','ses-a','/p1','{}','{}','fixture',1,1,1)",
        [],
    )
        })
        .unwrap();
    let binding = store.runner_head_binding("agent-a").unwrap().unwrap();
    let end = |run, at, failure: Option<(&str, &str)>| {
        use prefrontal_core_store::user_notice::own::TurnFailure;
        store
            .observe_runner_head_turn_end(
                &binding,
                run,
                failure.map(|(code, message)| TurnFailure::Program { code, message }),
                at,
                |_| "fixture".into(),
            )
            .unwrap();
    };

    let phone = rig.phone(189).await;
    let desktop = rig.desktop(190).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let initial = rig.next(phone, corr).await.notice();
    assert_eq!(initial["kind"], "resync");
    assert_eq!(initial["agents"][0]["agentId"], "agent-a");
    assert!(initial["agents"][0].get("last_turn_failed").is_none());

    end(
        "failed-run",
        PLACEHOLDER_TIME,
        Some(("model_error", "Fixture error")),
    );
    let set = rig.next(phone, corr).await.notice();
    let failure = json!({"at_ms":PLACEHOLDER_TIME, "code":"model_error", "message":"Fixture error", "in_a_row":1,
        "causes":[{"code":"turn_failed", "group":"other", "values":{"in_a_row":1}}]});
    assert_eq!(set["kind"], "changes");
    assert_eq!(
        set["agents"],
        json!([{"agentId":"agent-a", "last_turn_failed":failure}])
    );
    let failed = rig.read(desktop, "fleet.status", json!({})).await.unwrap();
    assert_eq!(failed["token"], set["cursor"]);
    assert_eq!(failed["agents"][0]["last_turn_failed"], failure);
    fleet_status_vector("response.last-turn-failed", &failed);

    state.manager.fleet_view().refresh_now().await;
    let unchanged = rig
        .read(phone, "fleet.status", json!({"token":failed["token"]}))
        .await
        .unwrap();
    assert_eq!(
        unchanged,
        json!({"token":failed["token"], "unchanged":true})
    );

    end("good-run", PLACEHOLDER_TIME + 1, None);
    let clear = rig.next(phone, corr).await.notice();
    assert_eq!(clear["kind"], "changes");
    assert_eq!(
        clear["agents"],
        json!([{"agentId":"agent-a", "last_turn_failed":null}])
    );
    let recovered = rig.read(desktop, "fleet.status", json!({})).await.unwrap();
    assert_ne!(recovered["token"], failed["token"]);
    assert_eq!(recovered["token"], clear["cursor"]);
    assert_eq!(recovered["agents"], initial["agents"]);
    fleet_status_vector("response.last-turn-recovered", &recovered);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn fleet_watch_vectors_capture_degraded_groups_and_recovery() {
    // A background refresh could publish an older read after refresh_now, so
    // this view refreshes only when the test asks.
    let (handler, root) = crate::bind_identity_tests::initialized_handler_with_manager(|manager| {
        manager.use_manual_fleet_view_for_test()
    });
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    raw_sql(
        &rig,
        "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
         VALUES ('machine-local','local','local');
         INSERT INTO agent (agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,
             residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
         VALUES ('agent-a','agent-a','tag','head','project-a','machine-local','opencode',
             '{\"server\":\"server-1\",\"session\":\"ses-a\",\"version\":1}',0,'live',100,100),
             ('agent-b','agent-b','tag','head','project-b','machine-local','opencode',
             '{\"server\":\"server-1\",\"session\":\"ses-b\",\"version\":1}',0,'live',100,100);",
    );
    state
        .store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[
                    {"project_id":"project-a", "workspace_id":null, "roots":["/p1"]},
                    {"project_id":"project-b", "workspace_id":null, "roots":["/p2"]}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
    for session in ["ses-a", "ses-b"] {
        state
            .store
            .board_owner_post(
                &RoomIdentity::new("opencode", session),
                &serde_json::from_value(json!({
                    "lane":"status", "kind":"status", "props":{"text":session},
                    "blockId":"status.main", "sendId":format!("status-{session}"), "now":100
                }))
                .unwrap(),
            )
            .unwrap();
    }
    record_user_ask(&state, "ask-degraded-a", "ses-a");
    record_user_ask(&state, "ask-healthy-b", "ses-b");
    state.manager.fleet_view().refresh_now().await;
    let phone = rig.phone(189).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let initial = rig.next(phone, corr).await.notice();
    assert_eq!(initial["kind"], "resync");
    assert_eq!(initial["agents"].as_array().unwrap().len(), 2);
    for row in initial["agents"].as_array().unwrap() {
        assert_eq!(row["pendingAskCount"], 1);
        assert_eq!(row["latestActivityMs"], 1000);
        assert!(row.get("board").is_some());
        assert!(row.get("unavailableGroups").is_none());
    }

    // Corrupt both sources in one commit so the watch cannot see half a change.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute_batch("PRAGMA ignore_check_constraints=ON")?;
            let result = conn.execute_batch(
                "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
             VALUES('agent-a','ln_bad','Bad lane','Pending',1,0,100,2);
             INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at)
             VALUES('agent-a','bad-item','ln_bad',0,'Bad item','unreadable',100);
             UPDATE ask_requests SET asked_at='unreadable' WHERE request_id='ask-degraded-a';",
            );
            conn.execute_batch("PRAGMA ignore_check_constraints=OFF")?;
            result
        })
        .unwrap();
    state.manager.fleet_view().refresh_now().await;
    let degraded = rig.next(phone, corr).await.notice();
    assert_eq!(degraded["kind"], "changes");
    assert_eq!(degraded["final"], true);
    assert_eq!(
        degraded["agents"],
        json!([{
            "agentId":"agent-a", "board":null, "pendingAskCount":null,
            "latestActivityMs":null, "unavailableGroups":["board","asks"]
        }])
    );
    vector(WatchOp::FleetStatus, "degraded-changes", &degraded);

    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(full["unchanged"], false);
    assert_eq!(full["token"], degraded["cursor"]);
    assert_eq!(full["agents"].as_array().unwrap().len(), 2);
    let bad = &full["agents"][0];
    assert_eq!(bad["agentId"], "agent-a");
    assert_eq!(bad["unavailableGroups"], json!(["board", "asks"]));
    for field in ["board", "pendingAskCount", "latestActivityMs"] {
        assert!(bad.get(field).is_none(), "{field} must be omitted: {bad}");
    }
    assert_eq!(bad["work"], initial["agents"][0]["work"]);
    assert_eq!(full["agents"][1], initial["agents"][1]);
    fleet_status_vector("response.degraded-head", &full);

    let fresh = rig.send(phone, "fleet.status_watch", json!({})).await;
    let resync = rig.next(phone, fresh).await.notice();
    assert_eq!(resync["kind"], "resync");
    assert_eq!(resync["agents"], full["agents"]);
    vector(WatchOp::FleetStatus, "degraded-resync", &resync);
    rig.cancel(phone, fresh).await;

    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "DELETE FROM board_item WHERE agent='agent-a' AND id='bad-item';
         DELETE FROM board_lane WHERE agent='agent-a' AND id='ln_bad';
         UPDATE ask_requests SET asked_at=1000 WHERE request_id='ask-degraded-a';",
            )
        })
        .unwrap();
    state.manager.fleet_view().refresh_now().await;
    let recovered = rig.next(phone, corr).await.notice();
    assert_eq!(recovered["kind"], "changes");
    assert_eq!(recovered["final"], true);
    assert_eq!(
        recovered["agents"],
        json!([{
            "agentId":"agent-a", "board":initial["agents"][0]["board"],
            "pendingAskCount":1, "latestActivityMs":1000, "unavailableGroups":null
        }])
    );
    vector(WatchOp::FleetStatus, "recovered-changes", &recovered);
    let restored = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(restored["agents"], initial["agents"]);
    assert_eq!(restored["token"], recovered["cursor"]);
    assert_ne!(restored["token"], full["token"]);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn fleet_status_waiting_modules_full_and_watch_vectors_match_real_handlers() {
    use prefrontal_core_store::entorhinal_residence::{
        EntorhinalResidence, WaitingModule, WaitingModuleDetail,
    };

    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    store
        .register_inbox_test_head("agent-a", "opencode", "ses-a")
        .unwrap();
    store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[{"project_id":"project-agent-a", "workspace_id":null, "roots":["/p1"]}]
            }))
            .unwrap(),
        )
        .unwrap();

    let mut claim = EntorhinalResidence {
        agent_id: "agent-a".into(),
        status: "held_here".into(),
        holder: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
        holder_box: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
        holder_name: Some("Computer A".into()),
        epoch: 1,
        observed_at_ms: 700,
    };
    let record = |claim: &EntorhinalResidence, modules: &[WaitingModule]| {
        assert_eq!(
            store
                .record_entorhinal_residence_batch(std::iter::once((
                    claim,
                    Some(false),
                    Some(modules),
                    false,
                )))
                .unwrap(),
            [true]
        );
    };
    store.record_entorhinal_residence(&claim).unwrap();
    let phone = rig.phone(189).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let initial = rig.next(phone, corr).await.notice();
    assert_eq!(initial["kind"], "resync");
    assert_eq!(initial["agents"][0]["agentId"], "agent-a");
    assert!(initial["agents"][0].get("waitingModules").is_none());
    assert_eq!(initial["agents"][0]["waitingModulesKnown"], false);

    let mut automations = WaitingModule {
        module: "automations".into(),
        since_ms: 701,
        reason: "not_installed".into(),
        detail: None,
    };
    let browser = WaitingModule {
        module: "browser".into(),
        since_ms: 702,
        reason: "format_unreadable".into(),
        detail: None,
    };
    let two_waiting = json!([
        {"module":"automations", "sinceMs":701, "reason":"not_installed"},
        {"module":"browser", "sinceMs":702, "reason":"format_unreadable"}
    ]);
    record(&claim, &[browser, automations.clone()]);
    let set = rig.next(phone, corr).await.notice();
    assert_eq!(set["kind"], "changes");
    assert_eq!(set["final"], true);
    assert_eq!(
        set["agents"],
        json!([{"agentId":"agent-a", "waitingModules":two_waiting, "waitingModulesKnown":true}])
    );
    vector(WatchOp::FleetStatus, "waiting-modules-set", &set);

    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(full["token"], set["cursor"]);
    assert_eq!(full["agents"][0]["waitingModules"], two_waiting);
    assert_eq!(full["agents"][0]["waitingModulesKnown"], true);
    fleet_status_vector("response.waiting-modules", &full);

    store.invalidate_waiting_modules().unwrap();
    let unknown = rig.next(phone, corr).await.notice();
    assert_eq!(
        unknown["agents"],
        json!([{"agentId":"agent-a", "waitingModules":null, "waitingModulesKnown":false}])
    );
    vector(WatchOp::FleetStatus, "waiting-modules-unknown", &unknown);
    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(full["token"], unknown["cursor"]);
    assert_eq!(full["agents"][0]["waitingModulesKnown"], false);
    assert!(full["agents"][0].get("waitingModules").is_none());
    fleet_status_vector("response.waiting-modules-unknown", &full);

    record(&claim, &[]);
    let known_empty = rig.next(phone, corr).await.notice();
    assert_eq!(
        known_empty["agents"],
        json!([{"agentId":"agent-a", "waitingModulesKnown":true}])
    );
    vector(
        WatchOp::FleetStatus,
        "waiting-modules-known-empty",
        &known_empty,
    );

    record(&claim, std::slice::from_ref(&automations));
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(
        changed["agents"],
        json!([{"agentId":"agent-a", "waitingModules":[two_waiting[0]]}])
    );

    automations.reason = "import_failed".into();
    record(&claim, std::slice::from_ref(&automations));
    let reason_changed = rig.next(phone, corr).await.notice();
    assert_eq!(
        reason_changed["agents"],
        json!([{"agentId":"agent-a", "waitingModules":[
            {"module":"automations", "sinceMs":701, "reason":"import_failed"}
        ]}])
    );

    automations.detail = Some(WaitingModuleDetail {
        code: "archive_unreadable".into(),
        message: Some("Could not read the archive".into()),
    });
    record(&claim, std::slice::from_ref(&automations));
    let detail_changed = rig.next(phone, corr).await.notice();
    let import_failed = json!([
        {"module":"automations", "sinceMs":701, "reason":"import_failed",
         "detail":{"code":"archive_unreadable", "message":"Could not read the archive"}}
    ]);
    assert_eq!(
        detail_changed["agents"],
        json!([{"agentId":"agent-a", "waitingModules":import_failed}])
    );
    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(full["token"], detail_changed["cursor"]);
    assert_eq!(full["agents"][0]["waitingModules"], import_failed);
    fleet_status_vector("response.waiting-modules-import-failed", &full);

    claim.holder_name = Some("Renamed Computer".into());
    record(&claim, std::slice::from_ref(&automations));
    let renamed = rig.next(phone, corr).await.notice();
    assert_eq!(renamed["agents"][0]["computer"]["name"], "Renamed Computer");
    assert!(renamed["agents"][0].get("waitingModules").is_none());

    record(&claim, &[]);
    let cleared = rig.next(phone, corr).await.notice();
    assert_eq!(cleared["kind"], "changes");
    assert_eq!(cleared["final"], true);
    assert_eq!(
        cleared["agents"],
        json!([{"agentId":"agent-a", "waitingModules":null}])
    );
    vector(WatchOp::FleetStatus, "waiting-modules-clear", &cleared);
    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(full["token"], cleared["cursor"]);
    assert_eq!(full["agents"][0]["waitingModulesKnown"], true);
    assert!(full["agents"][0].get("waitingModules").is_none());
    rig.module.shutdown().await;
}

#[tokio::test]
async fn fleet_status_watch_tells_when_a_turn_stands_still_and_goes_on() {
    use prefrontal_core_store::runner_head::{RunnerHeadObservation, RunnerHeadPause};
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    store
        .register_inbox_test_head("agent-a", "opencode", "ses-a")
        .unwrap();
    store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[{"project_id":"project-agent-a", "workspace_id":null, "roots":["/p1"]}]
            }))
            .unwrap(),
        )
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
            model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES('agent-a','runner','opencode','ses-a','/p1',?1,'{}','fixture',1,1,1)",
        [r#"{"provider":"example","model":"example"}"#],
    )?;
            c.execute(
                "INSERT INTO runner_head_observation(agent_id) VALUES('agent-a')",
                [],
            )
        })
        .unwrap();
    let binding = store.runner_head_binding("agent-a").unwrap().unwrap();
    let observe = |pause: Option<i64>, run: &str| {
        let observation = RunnerHeadObservation {
            paused_run: pause.map(|next_ms| RunnerHeadPause {
                run_id: "run-a".into(),
                waiting_send: None,
                reason: "account_limit".into(),
                since_ms: PLACEHOLDER_TIME,
                next_ms: Some(next_ms),
            }),
            current_run: Some(run.into()),
            ..Default::default()
        };
        assert!(store
            .record_runner_head_observation(&binding, &observation)
            .unwrap());
    };

    let phone = rig.phone(191).await;
    let desktop = rig.desktop(192).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let initial = rig.next(phone, corr).await.notice();
    assert!(initial["agents"][0].get("paused").is_none());

    let next = PLACEHOLDER_TIME + 60_000;
    observe(Some(next), "run-a");
    let set = rig.next(phone, corr).await.notice();
    let paused = json!({"reason":"account_limit", "since_ms":PLACEHOLDER_TIME, "next_ms":next});
    assert_eq!(
        set["agents"],
        json!([{"agentId":"agent-a", "paused":paused}])
    );
    let read = rig.read(desktop, "fleet.status", json!({})).await.unwrap();
    assert_eq!(read["agents"][0]["paused"], paused);
    fleet_status_vector("response.paused", &read);
    let details = rig
        .read(desktop, "agent.details", json!({"agentId":"agent-a"}))
        .await
        .unwrap();
    assert_eq!(details["turn_paused"], paused);
    assert_eq!(details["paused"], json!([]));

    // Other news about the chat comes at every step and isn't the fleet's.
    let changes = store.change_feed().subscribe(Some(&["fonso_turn_pause"]));
    observe(Some(next), "run-b");
    assert!(changes.take().is_none());

    observe(None, "run-b");
    let clear = rig.next(phone, corr).await.notice();
    assert_eq!(
        clear["agents"],
        json!([{"agentId":"agent-a", "paused":null}])
    );
    rig.module.shutdown().await;
}
