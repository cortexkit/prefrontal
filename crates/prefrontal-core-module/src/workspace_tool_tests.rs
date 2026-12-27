use super::*;
use crate::fleet_share_test_support::{TestFleet, BOX_ID};
use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};

const HEAD: &str = "agent_workspace_peer";
const PROJECT: &str = "project-workspace-peer";
const WORKSPACE_ID: &str = "workspace-test";

fn claim(f: &Fixture, agent_id: &str, status: &str, epoch: i64) {
    record_claim(&f.state.store, agent_id, status, epoch);
}

fn record_claim(store: &SharedStore, agent_id: &str, status: &str, epoch: i64) {
    store.set_entorhinal_residence_current(true);
    store
        .record_entorhinal_residence(
            &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                agent_id: agent_id.into(),
                status: status.into(),
                holder: None,
                holder_box: Some(BOX_ID.into()),
                holder_name: None,
                epoch,
                observed_at_ms: 10,
            },
        )
        .unwrap();
}

#[tokio::test]
async fn fleet_share_workspace_never_serves_stale_local_rows_for_an_away_head() {
    let f = Fixture::with_manager(&["workspace"], |manager| {
        manager.fleet_share = TestFleet::new(None).client()
    })
    .await;
    assign_workspace_head(&f);
    seed_target(&f);
    claim(&f, HEAD, "held_elsewhere", 1);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let handle = f.bind(&mut module, RUNNER, 975).await;
    for action in ["board", "work", "asks"] {
        let (_, reply) = call(
            &mut module,
            handle,
            "workspace",
            json!({"action":action,"agent_id":HEAD}),
        )
        .await;
        let value = &reply["structuredContent"];
        assert_eq!(value["residence"], "held_elsewhere", "{reply}");
        assert!(
            value.get("board").is_none()
                && value.get("items").is_none()
                && value.get("asks").is_none(),
            "{reply}"
        );
    }
    let (_, reply) = call(&mut module, handle, "workspace", json!({"action":"agents"})).await;
    let peer = reply["structuredContent"]["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["agent_id"] == HEAD)
        .unwrap();
    assert_eq!(peer["health"], "held_elsewhere", "{peer}");
    module.shutdown().await;
}

#[tokio::test]
async fn fleet_share_workspace_reads_all_three_views_from_the_holder() {
    let holder = Fixture::new(&[]).await;
    assign_workspace_head(&holder);
    seed_target(&holder);
    claim(&holder, HEAD, "held_here", 1);
    let fleet = TestFleet::new(Some(holder.state.store.clone()));
    let origin = Fixture::with_manager(&["workspace"], |manager| {
        manager.fleet_share = fleet.client()
    })
    .await;
    assign_workspace_head(&origin);
    seed_target(&origin);
    origin
        .state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE ask_requests SET question='stale local ask' WHERE request_id='ask_open'",
                [],
            )
        })
        .unwrap();
    claim(&origin, HEAD, "held_elsewhere", 1);
    let mut module = ModuleHarness::start(|_| origin.handler.clone(), std::iter::empty()).await;
    let handle = origin.bind(&mut module, RUNNER, 975).await;
    use prefrontal_core_store::workspace_read::{WorkspaceRead, WorkspaceSnapshot};
    for (action, local_read) in [
        ("board", WorkspaceRead::Board(HEAD)),
        ("work", WorkspaceRead::Work(HEAD)),
        ("asks", WorkspaceRead::Asks(HEAD)),
    ] {
        let WorkspaceSnapshot::Local(mut expected) = holder
            .state
            .store
            .workspace_read(&holder.agent_id, local_read, now_ms() as i64)
            .unwrap()
            .unwrap()
        else {
            panic!("holder read must be local")
        };
        let (_, mut reply) = call(
            &mut module,
            handle,
            "workspace",
            json!({"action":action,"agent_id":HEAD}),
        )
        .await;
        let mut actual = reply["structuredContent"].take();
        if action == "board" {
            // Ask ages are computed at two separate read times; compare the rows
            // without their elapsed-time displays.
            for value in [&mut actual, &mut expected] {
                for block in value["board"]["blocks"]
                    .as_array_mut()
                    .expect("board blocks")
                {
                    if let Some(props) = block["props"].as_object_mut() {
                        props.remove("ageMs");
                    }
                }
            }
        }
        assert_eq!(actual, expected, "{reply}");
    }
    // The local workspace still controls admission even when the holder answers.
    place_project(&origin, "workspace-other");
    let (_, reply) = call(
        &mut module,
        handle,
        "workspace",
        json!({"action":"asks","agent_id":HEAD}),
    )
    .await;
    assert_eq!(reply["errorCode"], "target_outside_workspace", "{reply}");
    module.shutdown().await;
}

/// The other computer can take seconds to answer. A caller that loses the tool
/// or its session meanwhile gets no rows: neither that computer's, nor local
/// ones when the target came home during the wait.
#[tokio::test]
async fn workspace_refuses_a_caller_that_lost_its_permission_while_the_holder_answered() {
    let holder = Fixture::new(&[]).await;
    assign_workspace_head(&holder);
    seed_target(&holder);
    claim(&holder, HEAD, "held_here", 1);
    let fleet = TestFleet::new(Some(holder.state.store.clone()));
    let origin = Fixture::with_manager(&["workspace"], |manager| {
        manager.fleet_share = fleet.client()
    })
    .await;
    assign_workspace_head(&origin);
    seed_target(&origin);
    let granted = origin
        .state
        .store
        .runner_head_binding(&origin.agent_id)
        .unwrap()
        .unwrap();
    let mut withdrawn = granted.clone();
    withdrawn.plan["composition"]["providers"][1]["tools"] = json!([{"name":"work"}]);
    withdrawn.plan_identity = "plan-without-workspace".into();
    let mut module = ModuleHarness::start(|_| origin.handler.clone(), std::iter::empty()).await;
    let handle = origin.bind(&mut module, RUNNER, 976).await;

    let mut epoch = 0;
    for (action, loses_runner, comes_home, code) in [
        (
            "work",
            false,
            false,
            prefrontal_core_module::carrier_ops::NOT_PERMITTED,
        ),
        (
            "work",
            false,
            true,
            prefrontal_core_module::carrier_ops::NOT_PERMITTED,
        ),
        ("asks", true, false, "not_workspace_head"),
    ] {
        origin
            .state
            .store
            .record_runner_head_plan(&granted, 3)
            .unwrap();
        epoch += 1;
        claim(&origin, HEAD, "held_elsewhere", epoch);
        let args = json!({"action":action,"agent_id":HEAD});
        let (_, reply) = call(&mut module, handle, "workspace", args.clone()).await;
        assert_eq!(reply["isError"], false, "{reply}");

        epoch += 1;
        let (store, agent) = (origin.state.store.clone(), origin.agent_id.clone());
        let withdrawn = withdrawn.clone();
        *fleet.during_query.lock().unwrap() = Some(Box::new(move || {
            if loses_runner {
                store
                    .with_board_write_for_test(|conn| {
                        conn.execute(
                            "UPDATE runner_head_binding SET runner_module='broca' WHERE agent_id=?1",
                            [&agent],
                        )
                    })
                    .unwrap();
            } else {
                store.record_runner_head_plan(&withdrawn, 4).unwrap();
            }
            if comes_home {
                record_claim(&store, HEAD, "held_here", epoch);
            }
        }));
        let (_, reply) = call(&mut module, handle, "workspace", args).await;
        assert!(fleet.during_query.lock().unwrap().is_none());
        assert_eq!(reply["errorCode"], code, "{action} {comes_home}: {reply}");
        for rows in ["items", "waiting", "asks"] {
            assert!(reply["structuredContent"].get(rows).is_none(), "{reply}");
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn fleet_share_queries_require_the_paired_computer_and_prefrontal_origin() {
    use prefrontal_core::rooms::types::{BoardUpdateInput, RoomIdentity};
    use subc_protocol::scope::{
        FederatedAttributes, FederatedPeerClass, ScopeAttributes, ScopeKind, ScopeStamp,
    };

    let f = Fixture::new(&[]).await;
    seed_target(&f);
    claim(&f, HEAD, "held_here", 1);
    let item = f.state.store.board_owner_update(&RoomIdentity::new("opencode", "peer-head"), &BoardUpdateInput {
        now: Some(50), ops: vec![json!({"op":"lane","lane":{"title":"Release","status":"Working","items":[{"text":"Ship release","state":"pending"}]}})],
    }).unwrap();
    assert_eq!(item.refused_count, 0, "{item:?}");
    f.state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE board_item SET id='release-item' WHERE agent=?1 AND id=?2",
                rusqlite::params![
                    HEAD,
                    item.results[0]["result"]["items"][0]["id"]
                        .as_str()
                        .unwrap()
                ],
            )
        })
        .unwrap();
    let samples = [
        include_str!("../../../test-vectors/fleet-share-v1/fleet.board_item.json"),
        include_str!("../../../test-vectors/fleet-share-v1/fleet.waits_on.json"),
        include_str!("../../../test-vectors/fleet-share-v1/fleet.workspace_read.json"),
    ]
    .map(|sample| serde_json::from_str::<Value>(sample).unwrap());
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let reserved = |name: &str| Principal::Reserved {
        module_id: name.into(),
    };
    let peer = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    for (i, (class, spelling, origin, carrier, admitted)) in [
        (
            FederatedPeerClass::Computer,
            "computer",
            Some("prefrontal"),
            "callosum",
            true,
        ),
        (
            FederatedPeerClass::Phone,
            "phone",
            Some("prefrontal"),
            "callosum",
            false,
        ),
        (
            FederatedPeerClass::App,
            "app",
            Some("prefrontal"),
            "callosum",
            false,
        ),
        (
            FederatedPeerClass::Computer,
            "computer",
            Some("other"),
            "callosum",
            false,
        ),
        (
            FederatedPeerClass::Computer,
            "computer",
            None,
            "callosum",
            false,
        ),
        (
            FederatedPeerClass::Computer,
            "computer",
            Some("prefrontal"),
            "other",
            false,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let stamp = FederatedAttributes::new(class, peer.into(), peer.into(), "Test".into())
            .with_origin_principal(origin.map(reserved));
        let scope = ScopeStamp::new(reserved("callosum"), "fleet-test", 1, ScopeKind::Federated)
            .with_attributes(ScopeAttributes::default().with_federated(Some(stamp)));
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(980 + i as u16, 1),
                    RouteTarget::ManagementSurface {
                        module_id: "prefrontal".into(),
                    },
                    subc_protocol::BindIdentity::new(
                        format!("fed-{spelling}:{peer}"),
                        "fleet-test",
                    ),
                )
                .with_principal(reserved(carrier))
                .with_scope(scope),
            )
            .await;
        for sample in &samples {
            let method = &sample["request"]["method"];
            let corr = module
                .send_request(route, serde_json::to_vec(&sample["request"]).unwrap())
                .await;
            let reply = module.read_reply(route, corr).await;
            let value: Value = serde_json::from_slice(&reply.body).unwrap();
            if admitted {
                assert_eq!(reply.header.ty, FrameType::Response, "{method}: {value}");
                assert_eq!(value, sample["reply"], "{method}");
            } else {
                assert_eq!(reply.header.ty, FrameType::Error, "{method}: {value}");
                assert_eq!(
                    value["code"], "paired_prefrontal_required",
                    "{method}: {value}"
                );
            }
        }
        if admitted {
            let corr = module
                .send_request(
                    route,
                    serde_json::to_vec(&json!({"method":"manager.status","params":{}})).unwrap(),
                )
                .await;
            let reply = module.read_reply(route, corr).await;
            assert_eq!(reply.header.ty, FrameType::Error);
            assert_eq!(
                serde_json::from_slice::<Value>(&reply.body).unwrap()["code"],
                "operator_carrier_required"
            );
            claim(&f, HEAD, "held_elsewhere", 2);
            for sample in [&samples[0], &samples[2]] {
                let corr = module
                    .send_request(route, serde_json::to_vec(&sample["request"]).unwrap())
                    .await;
                let reply = module.read_reply(route, corr).await;
                assert_eq!(reply.header.ty, FrameType::Error);
                assert_eq!(
                    serde_json::from_slice::<Value>(&reply.body).unwrap()["code"],
                    "not_held_here"
                );
            }
        }
    }
    module.shutdown().await;
}

fn assign_workspace_head(f: &Fixture) {
    f.state.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE agent SET role='workspace_head', project_id=NULL, workspace_id=?1 WHERE agent_id=?2",
        rusqlite::params![WORKSPACE_ID, f.agent_id],
    )).unwrap();
}

fn place_project(f: &Fixture, workspace: &str) {
    f.state
        .store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: workspace.into(),
            last_success_ms: 10,
            lag_ms: 0,
            projects: vec![Placement {
                rootless: false,
                project_id: PROJECT.into(),
                workspace_id: Some(workspace.into()),
                roots: vec![f.head.route_origin_path.to_string_lossy().into_owned()],
            }],
        })
        .unwrap();
}

#[tokio::test]
async fn workspace_catalog_and_stale_call_require_workspace_head_seat() {
    // Keep the runner plan's workspace tool permission when the agent becomes a project head.
    let f = Fixture::new(&["workspace"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let handle = f.bind(&mut module, RUNNER, 960).await;
    let route = route_context(&f, handle);
    let fetch = || {
        catalog_names(
            &catalog(
                &f,
                &route,
                json!({
                    "preset":"runner_head", "params":{"omit_head_tools":[]}
                }),
            )
            .unwrap(),
        )
        .iter()
        .any(|name| name == "workspace")
    };

    assert!(!fetch(), "ordinary project head");
    assign_workspace_head(&f);
    assert!(fetch());
    let (_, reply) = call(&mut module, handle, "workspace", json!({"action":"agents"})).await;
    assert_eq!(reply["isError"], false, "{reply}");

    f.state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET role='head', project_id=?1, workspace_id=NULL WHERE agent_id=?2",
                rusqlite::params![PROJECT, f.agent_id],
            )
        })
        .unwrap();
    assert!(!fetch());
    let (_, reply) = call(&mut module, handle, "workspace", json!({"action":"agents"})).await;
    assert_eq!(reply["errorCode"], "not_workspace_head", "{reply}");
    module.shutdown().await;
}

fn seed_target(f: &Fixture) {
    let owner = prefrontal_core::rooms::types::RoomIdentity::new("opencode", "peer-head");
    f.state
        .store
        .seed_board_agent_for_tests(
            HEAD,
            &owner,
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    f.state.store.with_board_write_for_test(|conn| {
        conn.execute(
            "UPDATE agent SET project_id=?2,workspace_id=?2 WHERE agent_id=?1",
            rusqlite::params![HEAD, PROJECT],
        )?;
        conn.execute_batch(
            "INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES
                ('wi_open','task','Open item','open',1,1),
                ('wi_waiting','task','Delivered item','in_progress',1,1),
                ('wi_closed','task','Closed item','done',1,1),
                ('wi_other','task','Other agent item','open',1,1);
             INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,completed_at)
                VALUES ('bg_delivered','peer-head','peer-task','Test delivery','opencode','completed','completed',1,2,1,2);
             INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                VALUES ('x_delivered','wi_waiting','bg_delivered',1,'/fixture');
             INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
                VALUES ('bg_delivered',1,'test delivery',2,'peer-task');",
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO work_owner(kind,id,agent_id,created_at) VALUES
                ('item','wi_open',?1,1), ('item','wi_waiting',?1,1), ('item','wi_closed',?1,1),
                ('task','bg_delivered',?1,1), ('item','wi_other',?2,1)",
            rusqlite::params![HEAD, f.agent_id],
        )?;
        conn.execute(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,asker_agent_id,answered_at,answer)
                VALUES ('ask_open','user','peer-head','Ready?',8,?1,NULL,NULL),
                       ('ask_answered','user','peer-head','Answered?',9,?1,11,'private answer'),
                       ('ask_other','user','workspace-head','Other agent question',10,?2,NULL,NULL)",
            rusqlite::params![HEAD, f.agent_id],
        )?;
        Ok(())
    }).unwrap();
    f.state
        .store
        .board_owner_post(
            &owner,
            &serde_json::from_value(json!({
                "lane":"status", "kind":"status", "props":{"text":"Working", "state":"focused"},
                "blockId":"workspace-status", "sendId":"workspace-status-1"
            }))
            .unwrap(),
        )
        .unwrap();
    f.state
        .store
        .set_agent_purpose(HEAD, Some("Workspace project purpose"))
        .unwrap();
    place_project(f, WORKSPACE_ID);
}

#[tokio::test]
async fn workspace_reads_open_data_by_placement_and_never_serve_ask_answers() {
    let f = Fixture::new(&["workspace", "peer_send"]).await;
    assign_workspace_head(&f);
    seed_target(&f);
    f.state.manager.fleet_view().refresh_now().await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let handle = f.bind(&mut module, RUNNER, 961).await;

    let (_, reply) = call(&mut module, handle, "workspace", json!({"action":"agents"})).await;
    assert_eq!(reply["isError"], false, "{reply}");
    let agents = reply["structuredContent"]["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 2);
    let peer = agents.iter().find(|row| row["agent_id"] == HEAD).unwrap();
    assert_eq!(peer["project_id"], PROJECT);
    assert_eq!(peer["role"], "head");
    assert_eq!(peer["purpose"], "Workspace project purpose");
    assert_eq!(peer["health"], "Working");
    let message = "How is the project doing?";
    let (_, sent) = call(
        &mut module,
        handle,
        "peer_send",
        json!({
            "agent_id":HEAD, "send_id":"workspace-head-peer", "message":message,
        }),
    )
    .await;
    assert_eq!(sent["isError"], false, "{sent}");
    let foreign_message = f.state.store.with_board_write_for_test(|conn| conn.query_row(
        "SELECT id FROM peer_messages WHERE sender_agent_id=?1 AND recipient_agent_id=?2 AND body=?3",
        rusqlite::params![f.agent_id, HEAD, message], |row| row.get::<_, String>(0),
    )).unwrap();
    let binding = f
        .state
        .store
        .runner_head_route(&f.agent_id)
        .unwrap()
        .unwrap();
    let caller = codemode_head_runtime::runner_head_route(
        &f.state.store,
        &route_context(&f, handle),
        &binding,
        "peer_inbox",
    )
    .unwrap();
    let foreign = codemode_head_runtime::op(
        &f.state,
        &caller,
        crate::operations::Op::PeerGetInboxMessage,
        json!({"id":foreign_message}),
    )
    .await
    .unwrap();
    assert!(
        foreign.is_null(),
        "the workspace seat can't read another agent's inbox: {foreign}"
    );
    let (_, self_send) = call_keyed(
        &mut module,
        handle,
        "peer_send",
        json!({
            "agent_id":f.agent_id, "message":"Remember the workspace review."
        }),
        "workspace-head-peer-self",
    )
    .await;
    assert_eq!(self_send["isError"], false, "{self_send}");
    let own = codemode_head_runtime::op(
        &f.state,
        &caller,
        crate::operations::Op::PeerListInbox,
        json!({"toSessionID":"peer-head","state":"all"}),
    )
    .await
    .unwrap();
    let own = own.as_array().unwrap();
    assert_eq!(own.len(), 1, "{own:?}");
    assert_eq!(own[0]["body"], "Remember the workspace review.");
    assert_eq!(
        f.state
            .store
            .get_agent_row(HEAD)
            .unwrap()
            .unwrap()
            .workspace_id
            .as_deref(),
        Some(PROJECT)
    );

    let (_, reply) = call(
        &mut module,
        handle,
        "workspace",
        json!({"action":"board","agent_id":HEAD}),
    )
    .await;
    assert_eq!(
        reply["structuredContent"]["board"]["agentId"], HEAD,
        "{reply}"
    );
    assert!(reply.to_string().contains("workspace-status"), "{reply}");

    let (_, reply) = call(
        &mut module,
        handle,
        "workspace",
        json!({"action":"work","agent_id":HEAD}),
    )
    .await;
    assert_eq!(
        reply["structuredContent"]["items"],
        json!([
            {"work_id":"wi_open","title":"Open item","state":"open","campaign_id":null}
        ]),
        "{reply}"
    );
    assert_eq!(
        reply["structuredContent"]["waiting"],
        json!([
            {"work_id":"wi_waiting","title":"Delivered item","state":"delivered","campaign_id":null}
        ]),
        "{reply}"
    );

    let (_, reply) = call(
        &mut module,
        handle,
        "workspace",
        json!({"action":"asks","agent_id":HEAD}),
    )
    .await;
    assert_eq!(
        reply["structuredContent"],
        json!({"asks":[
            {"ask_id":"ask_open","question":"Ready?","state":"open","created_at":8}
        ]}),
        "{reply}"
    );
    assert!(!reply.to_string().contains("private answer"), "{reply}");

    let (_, reply) = call(
        &mut module,
        handle,
        "workspace",
        json!({"action":"answer","agent_id":HEAD}),
    )
    .await;
    assert_eq!(reply["errorCode"], "invalid_params", "{reply}");

    place_project(&f, "workspace-other");
    for action in ["board", "work", "asks"] {
        let (_, reply) = call(
            &mut module,
            handle,
            "workspace",
            json!({"action":action,"agent_id":HEAD}),
        )
        .await;
        assert_eq!(reply["errorCode"], "target_outside_workspace", "{reply}");
    }
    let (_, reply) = call(&mut module, handle, "workspace", json!({"action":"agents"})).await;
    let agents = reply["structuredContent"]["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["agent_id"], f.agent_id);
    // Peer sending is addressed directly and, unlike workspace reads, does
    // not restrict recipients to the sender's workspace.
    let (_, sent) = call_keyed(
        &mut module,
        handle,
        "peer_send",
        json!({
            "agent_id":HEAD, "message":"I saw the project moved."
        }),
        "workspace-head-peer-after-move",
    )
    .await;
    assert_eq!(sent["isError"], false, "{sent}");
    let queued = f.state.store.with_board_write_for_test(|conn| conn.query_row(
        "SELECT count(*) FROM peer_messages WHERE sender_agent_id=?1 AND recipient_agent_id=?2 AND body='I saw the project moved.'",
        rusqlite::params![f.agent_id, HEAD], |row| row.get::<_, i64>(0),
    )).unwrap();
    assert_eq!(queued, 1, "{sent}");
    module.shutdown().await;
}
