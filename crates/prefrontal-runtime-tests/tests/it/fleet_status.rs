use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::RecordAskInput;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::rooms::types::{
    BoardPostInput, BoardUpdateInput, BoardWriteLane, RoomIdentity,
};
use prefrontal_core_module::{
    agent_registry_ops,
    fleet_status::{FleetStatusError, FleetView},
    session_activity::SessionActivityTracker,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::sync::Arc;

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

// Fixture writes use a separate SQLite connection, outside the store's change
// feed. Refresh explicitly before reading, while keeping one view and cursor
// epoch for the lifetime of each fixture.
pub(super) async fn read(view: &Arc<FleetView>, params: Value) -> Result<Value, FleetStatusError> {
    view.refresh_now().await;
    view.read(params).await
}

fn avatar_read_fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/agent_avatar_read/contract_vectors.json"
    ))
    .expect("avatar read contract fixture")
}

pub(super) fn fresh_store(label: &str) -> (AlfonsoCoreStore, std::path::PathBuf) {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let path = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-fleet-{label}-{}-{serial}.sqlite",
        std::process::id()
    ));
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        &format!("fleet-{label}-{}-{serial}", std::process::id()),
        path.to_string_lossy().to_string(),
    ))
    .expect("open fleet fixture store");
    Connection::open(&path)
        .expect("open fixture connection")
        .execute(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('machine-local','local','local')",
            [],
        )
        .expect("seed machine binding");
    (store, path)
}

fn insert_agent(
    connection: &Connection,
    agent_id: &str,
    name: &str,
    tag: &str,
    role: &str,
    project_id: Option<&str>,
    session: Option<&str>,
) {
    let address = session
        .map(|session| format!(r#"{{"server":"server-1","session":"{session}","version":1}}"#));
    connection
        .execute(
            "INSERT INTO agent (
                agent_id, name, tag, role, project_id,
                residence_machine_id, residence_harness, residence_address_json,
                 residence_epoch, residence_state, created_at_ms, updated_at_ms
              ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 100, 100)",
            params![
                agent_id,
                name,
                tag,
                role,
                project_id,
                session.map(|_| "machine-local"),
                session.map(|_| "opencode"),
                address,
                session.map(|_| 0_i64),
                session.map(|_| "live"),
            ],
        )
        .expect("seed agent row");
}

fn fleet_join_fixture() -> Value {
    let mut fixture: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    // The shared legacy fixture predates campaign and unread-notice counts
    // and waiting-module freshness. These agents have no notices or Entorhinal reads.
    for row in fixture["residence"].as_array_mut().unwrap() {
        row["work"]["campaigns"] = json!(0);
        row["unreadNoticeCount"] = json!(0);
        row["waitingModulesKnown"] = json!(false);
    }
    fixture
}

fn seed_residence_vector(store: &AlfonsoCoreStore) {
    seed_residence_vector_with_ids(store, |id| id);
}

pub(super) fn seed_residence_vector_with_ids(store: &AlfonsoCoreStore, agent_id: fn(&str) -> &str) {
    store
        .with_board_write_for_test(|c| {
            for (id, project, session) in [
                ("agent-core-only", None, None),
                ("agent-dormant", None, None),
                (
                    "agent-project",
                    Some("project-team"),
                    Some("session-current"),
                ),
                ("agent-session", None, Some("session-unscoped")),
            ] {
                insert_agent(
                    c,
                    agent_id(id),
                    id,
                    "fixture",
                    if project.is_some() {
                        "head"
                    } else {
                        "assistant"
                    },
                    project,
                    session,
                );
            }
            Ok(())
        })
        .unwrap();
    let vector = fleet_join_fixture();
    store
        .replace_agent_placement(&serde_json::from_value(vector["placement"].clone()).unwrap())
        .unwrap();
    ManagerTaskStore::record_task(
        store,
        &RecordTaskInput {
            background_task_id: "task-rotated".into(),
            parent_directory: Some("/projects/team".into()),
            status_snapshot: "running".into(),
            ..RecordTaskInput::default()
        },
        5500,
    )
    .unwrap();
    for ask in vector["asks"].as_array().unwrap() {
        let request = AskStore::record(
            store,
            &serde_json::from_value::<RecordAskInput>(ask.clone()).unwrap(),
        )
        .unwrap();
        if request.task_id.as_deref() == Some("task-rotated") {
            store
                .bind_ask_head_agent(&request.request_id, agent_id("agent-project"))
                .unwrap();
        }
    }
    let owner = RoomIdentity::new("opencode", "session-current");
    store
        .board_owner_post(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: None,
                props: Some(json!({"text":"Working the fleet wire","state":"focused"})),
                text: None,
                block_id: Some("fleet-status".into()),
                send_id: "fleet-status-1".into(),
                now: Some(5000),
            },
        )
        .unwrap();
}

fn seed_fleet_summary(store: &AlfonsoCoreStore, path: &std::path::Path) -> String {
    seed_fleet_summary_with_agent(store, path, "agent-project")
}

pub(super) fn seed_fleet_summary_with_agent(
    store: &AlfonsoCoreStore,
    path: &std::path::Path,
    agent: &str,
) -> String {
    let c = Connection::open(path).unwrap();
    let ask: String = c
        .query_row(
            "SELECT request_id FROM ask_requests WHERE task_id='task-rotated'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    // Keep the lane ID in fleet-two-call-v3/core-served.json; the owner update fills its items.
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
         VALUES (?1,'ln_11111111','Ship Fleet','Working',1,0,5000,1)",
                [agent],
            )
        })
        .unwrap();
    let result = store.board_owner_update(&RoomIdentity::new("opencode", "session-current"), &BoardUpdateInput {
            ops: vec![json!({"op":"lane","lane":{"title":"Ship Fleet","status":"Working","items":[
            {"text":"Plan","state":"pending"}, {"text":"Build","state":"active"},
            {"text":"Review","state":"blocked","wait":{"ref":format!("ask:{ask}")}},
            {"text":"Approval","state":"blocked","wait":{"ref":format!("ask:{ask}")}},
                {"text":"CI","state":"blocked","wait":{"ref":"external:CI"},"eta":"1970-01-01T00:01:00Z"},
            {"text":"Design","state":"done"}
        ]}})], now: Some(8000),
    }).unwrap();
    assert_eq!(result.refused_count, 0, "{result:?}");
    let lane = result.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_owned();
    store.with_board_write_for_test(|c| {
    for (id, owner, state) in [
        ("fleet-mason", "session-current", "running"),
        ("fleet-task", "session-current", "starting"),
        ("fleet-queued", "session-current", "pending"),
        ("fleet-foreign", "session-unscoped", "running"),
    ] {
        c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,task_state,status_snapshot,time_created,time_updated)
            VALUES(?1,?2,?3,?4,'running',8000,8000)", params![id,owner,format!("child-{id}"),state]).unwrap();
    }
    c.execute(
        "INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at)
        VALUES('fleet-work','task','Build fleet','in_progress','session-current',8000,8000)",
        [],
    )
    .unwrap();
    c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
        VALUES('fleet-execution','fleet-work','fleet-mason',8000,'/projects/team')", []).unwrap();
    for (id, phase) in [
        ("fleet-consult", "classify"),
        ("fleet-consult-wait", "approval"),
    ] {
        c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
            VALUES(?1,?3,'primary','session-current','/projects/team','{}','{}',?2,0,-1,8000,8000,'/projects/team','project-team',0)", params![id,phase,if phase == "approval" { "campaign" } else { "verdict" }]).unwrap();
    }
    Ok(()) }).unwrap();
    store
        .record_agent_sidekick_request(
            "fleet-sidekick",
            agent,
            "Read fleet",
            None,
            "Read fleet",
            8000,
        )
        .unwrap();
    store
        .record_agent_sidekick_work("fleet-sidekick-done", agent, "Read done", 8000)
        .unwrap();
    store
        .finish_agent_sidekick_work("fleet-sidekick-done", "answered", 8100)
        .unwrap();
    lane
}

#[tokio::test]
async fn fleet_pending_asks_survive_head_residence_ending() {
    for cut in [false, true] {
        let (store, path) = fresh_store("asks-without-residence");
        seed_residence_vector(&store);
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,
             residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL
             WHERE agent_id='agent-session';",
            )
            .unwrap();
        if cut {
            ready_residence_cut(&store, &path);
        }
        let store = Arc::new(store);
        let view =
            FleetView::new_manual_for_test(store, Arc::new(SessionActivityTracker::default()));
        let result = read(&view, json!({})).await.unwrap();
        let head = result["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["agentId"] == "agent-session")
            .unwrap();
        assert!(head["residence"].is_null());
        assert_eq!(head["pendingAskCount"], 1);
        assert_eq!(head["latestActivityMs"], 7000);
    }
}

#[tokio::test]
async fn fleet_status_summarizes_lanes_and_shared_running_counts() {
    for cut in [false, true] {
        let (store, path) = fresh_store("summaries");
        let store = Arc::new(store);
        let tracker = Arc::new(SessionActivityTracker::default());
        let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&tracker));
        seed_residence_vector(&store);
        let lane = seed_fleet_summary(&store, &path);
        if cut {
            ready_residence_cut(&store, &path);
        }
        let full = read(&view, json!({})).await.unwrap();
        let row = &full["agents"][2];
        assert_eq!(
            row,
            &json!({
                "agentId":"agent-project",
                "project":{"id":"project-team","roots":["/projects/team"]},
                "residence":{"harness":"opencode","state":"active","session":"session-current"},
                "board":{
                    "statusText":"Working the fleet wire","statusState":"focused","updatedAtMs":5000,
                    "lanes":[{"laneId":lane,"title":"Ship Fleet","pending":1,"active":1,"blocked":3,"done":1,"onUser":2}],
                    "truncated":false
                },
                "work":{"masons":1,"sidekicks":2,"consults":1,"campaigns":0},
                "pendingAskCount":1,"latestActivityMs":6000,"activity":"unknown",
                "unreadNoticeCount":0,"waitingModulesKnown":false
            })
        );
        assert_eq!(
            row["board"]["lanes"],
            json!([{"laneId":lane,"title":"Ship Fleet","pending":1,"active":1,"blocked":3,"done":1,"onUser":2}])
        );
        assert_eq!(row["board"]["truncated"], false);
        assert_eq!(
            row["work"],
            json!({"masons":1,"sidekicks":2,"consults":1,"campaigns":0})
        );
        let details = prefrontal_core_module::agent_details::build(
            &store,
            json!({"agentId":"agent-project"}),
            9000,
            &Default::default(),
            &Default::default(),
        )
        .unwrap();
        for (wire, kind) in [
            ("masons", "mason"),
            ("sidekicks", "sidekick"),
            ("consults", "consult"),
        ] {
            assert_eq!(row["work"][wire], details["runningCounts"][kind]);
        }
        assert_eq!(
            full["agents"][0]["board"],
            json!({"lanes":[],"truncated":false})
        );
        assert_eq!(full["agents"][3]["work"]["sidekicks"], 1);
        let owner = RoomIdentity::new("opencode", "session-current");
        let result = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![
                        json!({"op":"item","lane":"Ship Fleet","item":"Build","state":"done"}),
                    ],
                    now: Some(9000),
                },
            )
            .unwrap();
        assert_eq!(result.refused_count, 0, "{result:?} (identity cut: {cut})");
        let changed = read(&view, json!({"token":full["token"]})).await.unwrap();
        assert_eq!(changed["unchanged"], false);
        assert_eq!(changed["agents"][2]["board"]["lanes"][0]["active"], 0);
        assert_eq!(changed["agents"][2]["board"]["lanes"][0]["done"], 2);
    }
}

#[tokio::test]
async fn fleet_status_caps_live_lanes_in_board_order_excluding_projections() {
    let (store, path) = fresh_store("lane-cap");
    let store = Arc::new(store);
    let tracker = Arc::new(SessionActivityTracker::default());
    let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&tracker));
    seed_residence_vector(&store);
    let first_lane = seed_fleet_summary(&store, &path);
    let owner = RoomIdentity::new("opencode", "session-current");
    // Seed an over-cap historical projection directly: today's writer caps live
    // lanes too, but the fleet read must bound any stored board independently.
    store
        .with_board_write_for_test(|c| {
            for i in 0..21 {
                c.execute(
                    "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
                VALUES('agent-project',?1,?2,'Ready',1,?3,9000,100)",
                    params![format!("ln_{:08x}", i + 100), format!("Lane {i}"), i + 1],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let full = read(&view, json!({})).await.unwrap();
    let board = &full["agents"][2]["board"];
    let lanes = board["lanes"].as_array().unwrap();
    assert_eq!(lanes.len(), 20);
    assert_eq!(board["truncated"], true);
    assert_eq!(
        lanes[0]["laneId"], first_lane,
        "user waits precede newer lanes"
    );
    let (_, state) = store
        .board_agent_state_with_change_seq("agent-project", 9000)
        .unwrap();
    let ids = serde_json::to_value(state.lane_blocks)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|lane| lane["id"].clone())
        .take(20)
        .collect::<Vec<_>>();
    assert_eq!(
        lanes
            .iter()
            .map(|lane| lane["laneId"].clone())
            .collect::<Vec<_>>(),
        ids
    );
    assert_eq!(lanes[1]["pending"], 0);
    let result = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    json!({"op":"retire_lane","title":"Lane 0"}),
                    json!({"op":"retire_lane","title":"Lane 1"}),
                ],
                now: Some(10000),
            },
        )
        .unwrap();
    assert_eq!(result.refused_count, 0);
    let full = read(&view, json!({})).await.unwrap();
    assert_eq!(
        full["agents"][2]["board"]["lanes"]
            .as_array()
            .unwrap()
            .len(),
        20
    );
    assert_eq!(full["agents"][2]["board"]["truncated"], false);
}

fn ready_residence_cut(store: &AlfonsoCoreStore, path: &std::path::Path) {
    ready_residence_cut_with_ids(store, path, |id| id);
}

pub(super) fn ready_residence_cut_with_ids(
    store: &AlfonsoCoreStore,
    path: &std::path::Path,
    agent_id: fn(&str) -> &str,
) {
    use prefrontal_core_store::agent_identity_replica::IdentitySnapshot;
    prefrontal_core_module::identity_test_support::await_first_identity_import(store);
    let c = Connection::open(path).unwrap();
    assert!(matches!(
        store.read_fleet_status(&prefrontal_core_store::FleetGroup::ALL.into(), None),
        Err(prefrontal_core_store::FleetStatusReadError::NotActivated)
    ));
    c.execute(
        "UPDATE agent_identity_cutover SET state='import_committed'",
        [],
    )
    .unwrap();
    assert!(matches!(
        store.read_fleet_status(&prefrontal_core_store::FleetGroup::ALL.into(), None),
        Err(prefrontal_core_store::FleetStatusReadError::NotActivated)
    ));
    let agents = fleet_join_fixture()["identity"].as_array().unwrap().iter().map(|row| {
        json!({"agent_id":agent_id(row["agentId"].as_str().unwrap()),"name":row["name"],"name_version":1,"name_normalization_version":1,
            "tag":"fixture","labels":[],"role":if row["agentId"]=="agent-project" { "head" } else { "assistant" },"project_id":if row["agentId"]=="agent-project" { json!("project-team") } else { Value::Null },
            "workspace_id":null,"avatar":null,"github_identity":null,"status":"live","merged_into":null,
            "supervisor_agent_id":null,"request_key":null,"created_at_ms":100,"updated_at_ms":100,
            "terminal_at_ms":null,"agent_generation":1})
    }).collect::<Vec<_>>();
    let snapshot: IdentitySnapshot = serde_json::from_value(
        json!({"incarnation":"0123456789abcdef","generation":17,"agents":agents,"claims":[]}),
    )
    .unwrap();
    let epoch = store.begin_agent_identity_sync("fixture").unwrap();
    store
        .replace_agent_identity_snapshot(&snapshot, epoch, 9000)
        .unwrap();
    c.execute(
        "DELETE FROM agent_runtime WHERE agent_id=?1",
        [agent_id("agent-missing")],
    )
    .unwrap();
    c.execute(
        "DELETE FROM agent_residence WHERE agent_id=?1",
        [agent_id("agent-missing")],
    )
    .unwrap();
}

#[tokio::test]
async fn fleet_status_shared_vector_in_both_modes_and_closed_ambient_request() {
    for cut in [false, true] {
        let (store, path) = fresh_store("residence-vector");
        let store = Arc::new(store);
        let tracker = Arc::new(SessionActivityTracker::default());
        let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&tracker));
        seed_residence_vector(&store);
        if cut {
            ready_residence_cut(&store, &path);
        }
        let full = read(
            &view,
            json!({"harness":"phone","sessionId":"ambient","session":"ignored",
            "callerDirectory":"/ignored","callerSession":"ignored","token":17}),
        )
        .await
        .unwrap();
        assert_eq!(full["unchanged"], false);
        assert_eq!(full["unreadNoticeCount"], 0);
        assert_eq!(full["agents"], fleet_join_fixture()["residence"]);
        let unchanged = read(&view, json!({"token":full["token"]})).await.unwrap();
        assert_eq!(unchanged, json!({"token":full["token"],"unchanged":true}));
        assert_eq!(
            read(&view, json!({"projectId":"unknown-key"}))
                .await
                .unwrap_err()
                .code,
            "invalid_request"
        );
        if cut {
            store.activate_agent_identity_replica(10000).unwrap();
            assert_eq!(
                read(&view, json!({"token":full["token"]})).await.unwrap()["unchanged"],
                true
            );
        }
    }
}

#[tokio::test]
async fn fleet_status_token_tracks_only_projected_changes_in_both_modes() {
    for cut in [false, true] {
        let (store, path) = fresh_store("residence-token");
        let store = Arc::new(store);
        let tracker = Arc::new(SessionActivityTracker::default());
        let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&tracker));
        seed_residence_vector(&store);
        if cut {
            ready_residence_cut(&store, &path);
        }
        let token = read(&view, json!({})).await.unwrap()["token"].clone();
        let mut placement = serde_json::from_value::<
            prefrontal_core_store::agent_identity_replica::PlacementSnapshot,
        >(fleet_join_fixture()["placement"].clone())
        .unwrap();
        placement.projects[0].workspace_id = Some("another-workspace".into());
        placement.watermark = "99".into();
        store.replace_agent_placement(&placement).unwrap();
        assert_eq!(
            read(&view, json!({"token":token})).await.unwrap()["unchanged"],
            true
        );
        let c = Connection::open(&path).unwrap();
        ManagerTaskStore::record_task(
            store.as_ref(),
            &RecordTaskInput {
                background_task_id: "task-no-ask".into(),
                parent_directory: Some("/projects/team".into()),
                status_snapshot: "running".into(),
                ..RecordTaskInput::default()
            },
            10000,
        )
        .unwrap();
        c.execute("UPDATE manager_task SET parent_directory='/unused' WHERE background_task_id='task-no-ask'", []).unwrap();
        assert_eq!(
            read(&view, json!({"token":token})).await.unwrap()["unchanged"],
            true
        );
        c.execute("UPDATE manager_task SET parent_directory='/unrelated' WHERE background_task_id='task-rotated'", []).unwrap();
        assert_eq!(
            read(&view, json!({"token":token})).await.unwrap()["unchanged"],
            true
        );
        let request_id: String = c
            .query_row(
                "SELECT request_id FROM ask_requests WHERE task_id='task-rotated'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        store.persist_answer(&request_id, "Proceed", 10001).unwrap();
        let changed = read(&view, json!({"token":token})).await.unwrap();
        assert_eq!(changed["unchanged"], false);
        assert_eq!(changed["agents"][2]["pendingAskCount"], 0);
        placement.projects[0].roots = vec!["/unrelated".into()];
        store.replace_agent_placement(&placement).unwrap();
        assert_eq!(
            read(&view, json!({"token":token})).await.unwrap()["unchanged"],
            false
        );
        let token2 = read(&view, json!({})).await.unwrap()["token"].clone();
        let residence = if cut { "agent_residence" } else { "agent" };
        c.execute(&format!("UPDATE {residence} SET residence_address_json='{{\"session\":\"rotated\"}}' WHERE agent_id='agent-project'"), []).unwrap();
        assert_eq!(
            read(&view, json!({"token":token2})).await.unwrap()["unchanged"],
            false
        );
        let token3 = read(&view, json!({})).await.unwrap()["token"].clone();
        let identity = if cut {
            "agent_identity_replica_agent"
        } else {
            "agent"
        };
        c.execute(&format!("UPDATE {identity} SET terminal_reason='deleted',terminal_at_ms=11000 WHERE agent_id='agent-project'"), []).unwrap();
        assert_eq!(
            read(&view, json!({"token":token3})).await.unwrap()["unchanged"],
            false
        );
    }
}

#[tokio::test]
async fn fleet_status_refuses_cold_placement_and_keeps_the_last_built_rows_on_storage_failure() {
    let (store, path) = fresh_store("residence-failures");
    let store = Arc::new(store);
    let tracker = Arc::new(SessionActivityTracker::default());
    let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&tracker));
    seed_residence_vector(&store);
    let c = Connection::open(&path).unwrap();
    c.execute("DELETE FROM agent_placement_state", []).unwrap();
    assert_eq!(
        read(&view, json!({})).await.unwrap_err().code,
        "workspace_membership_unavailable"
    );
    store
        .replace_agent_placement(
            &serde_json::from_value(fleet_join_fixture()["placement"].clone()).unwrap(),
        )
        .unwrap();
    ready_residence_cut(&store, &path);
    store.activate_agent_identity_replica(10000).unwrap();
    let built = read(&view, json!({})).await.unwrap();
    c.execute("DROP TABLE ask_requests", []).unwrap();
    // Requests do not read SQLite. A failed writer pass retains the last good
    // view rather than replacing it with an empty successful fleet.
    view.refresh_now().await;
    assert_eq!(
        view.read(json!({"token": built["token"]})).await.unwrap(),
        json!({"token": built["token"], "unchanged": true})
    );
    // Without any successful build, a storage failure cannot serve empty rows.
    let unbuilt = FleetView::new_manual_for_test(store, tracker);
    unbuilt.refresh_now().await;
    assert_eq!(
        unbuilt
            .ready(std::time::Duration::ZERO)
            .await
            .unwrap_err()
            .code,
        "fleet_status_warming"
    );
}

#[tokio::test]
async fn fleet_status_reopen_and_backup_restore_invalidate_unchanged_tokens() {
    let (store, path) = fresh_store("residence-reopen");
    let store = Arc::new(store);
    let tracker = Arc::new(SessionActivityTracker::default());
    let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&tracker));
    seed_residence_vector(&store);
    let first = read(&view, json!({})).await.unwrap();
    drop(view);
    drop(store);
    let backup = path.with_extension("backup.sqlite");
    std::fs::copy(&path, &backup).unwrap();
    let module_id = path
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("prefrontal-")
        .unwrap();
    let descriptor = dev_descriptor(module_id, path.to_string_lossy().to_string());
    let reopened = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let reopened = Arc::new(reopened);
    let view = FleetView::new_manual_for_test(
        Arc::clone(&reopened),
        Arc::new(SessionActivityTracker::default()),
    );
    let second = read(&view, json!({"token":first["token"]})).await.unwrap();
    assert_eq!(second["unchanged"], false);
    assert_eq!(second["agents"], first["agents"]);
    drop(view);
    drop(reopened);
    std::fs::copy(&backup, &path).unwrap();
    let restored = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let restored = Arc::new(restored);
    let view =
        FleetView::new_manual_for_test(restored, Arc::new(SessionActivityTracker::default()));
    let after_restore = read(&view, json!({"token":second["token"]})).await.unwrap();
    assert_eq!(after_restore["unchanged"], false);
    assert_eq!(after_restore["agents"], first["agents"]);
}

/// The reply rows without the session-activity fields, to compare everything
/// else byte for byte.
fn without_activity(rows: &Value) -> Vec<u8> {
    let mut rows = rows.clone();
    for row in rows.as_array_mut().unwrap() {
        let row = row.as_object_mut().unwrap();
        row.remove("activity");
        row.remove("activityAtMs");
    }
    serde_json::to_vec(&rows).unwrap()
}

/// `(activity, activityAtMs)` of every row, in reply order.
fn activities(reply: &Value) -> Vec<(String, Value)> {
    reply["agents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["activity"].as_str().unwrap().to_owned(),
                row.get("activityAtMs").cloned().unwrap_or(Value::Null),
            )
        })
        .collect()
}

#[tokio::test]
async fn fleet_status_activity_follows_turn_events_and_reads_unknown_after_restart() {
    use prefrontal_core::manager::canonical::CanonicalEvent;
    use prefrontal_core_module::session_activity::SessionActivityTracker;
    let event = |value: Value| serde_json::from_value::<CanonicalEvent>(value).unwrap();
    let unknown = || ("unknown".to_owned(), Value::Null);
    let (store, path) = fresh_store("residence-activity");
    let store = Arc::new(store);
    let tracker = Arc::new(SessionActivityTracker::default());
    let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&tracker));
    seed_residence_vector(&store);
    let pinned = without_activity(&fleet_join_fixture()["residence"]);
    let cold = read(&view, json!({})).await.unwrap();
    assert_eq!(activities(&cold), vec![unknown(); 4]);

    // OpenCode reports a working turn as an active status; Pi reports its
    // turn start as session activity, followed by tool calls.
    tracker.observe(
        &event(json!({"type":"session_status","sessionID":"session-current","status":{"state":"active"}})),
        20_000,
    );
    tracker.observe(
        &event(json!({"type":"session_activity","sessionID":"session-unscoped"})),
        21_000,
    );
    tracker.observe(
        &event(json!({"type":"tool_call","sessionID":"session-unscoped","name":"read","input":{}})),
        21_500,
    );
    // A session no agent resides in never reaches a row.
    tracker.observe(
        &event(json!({"type":"session_activity","sessionID":"session-elsewhere"})),
        21_700,
    );
    let busy = read(&view, json!({"token":cold["token"]})).await.unwrap();
    assert_eq!(busy["unchanged"], false);
    assert_eq!(
        activities(&busy),
        vec![
            unknown(),
            unknown(),
            ("busy".into(), json!(20_000)),
            ("busy".into(), json!(21_000)),
        ]
    );
    assert_eq!(without_activity(&busy["agents"]), pinned);

    // OpenCode ends a stopped turn with MessageAbortedError; Pi sends its own
    // turn end, and the idle status after it keeps the transition time.
    tracker.observe(
        &event(json!({"type":"session_error","sessionID":"session-current","name":"MessageAbortedError","message":"aborted"})),
        22_000,
    );
    tracker.observe(
        &event(json!({"type":"turn_ended","sessionID":"session-unscoped","stop_reason":"stop"})),
        23_000,
    );
    tracker.observe(
        &event(json!({"type":"session_status","sessionID":"session-unscoped","status":{"state":"idle"}})),
        23_100,
    );
    let idle = read(&view, json!({"token":busy["token"]})).await.unwrap();
    assert_eq!(idle["unchanged"], false);
    assert_eq!(
        activities(&idle),
        vec![
            unknown(),
            unknown(),
            ("idle".into(), json!(22_000)),
            ("idle".into(), json!(23_000)),
        ]
    );
    assert_eq!(without_activity(&idle["agents"]), pinned);

    // A restarted core reopens the same database with no events seen yet.
    drop(view);
    drop(store);
    let module_id = path
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("prefrontal-")
        .unwrap()
        .to_owned();
    let reopened = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        &module_id,
        path.to_string_lossy().to_string(),
    ))
    .unwrap();
    let view = FleetView::new_manual_for_test(
        Arc::new(reopened),
        Arc::new(SessionActivityTracker::default()),
    );
    let after_restart = read(&view, json!({})).await.unwrap();
    assert_eq!(activities(&after_restart), vec![unknown(); 4]);
    assert_eq!(after_restart["agents"], fleet_join_fixture()["residence"]);
}

fn seed_avatar_read_boundaries(store: &AlfonsoCoreStore, path: &std::path::Path) {
    let connection = Connection::open(path).expect("open avatar read seed connection");
    for index in 0..30 {
        let agent_id = format!("agent-avatar-{index:02}");
        let session = format!("avatar-session-{index:02}");
        insert_agent(
            &connection,
            &agent_id,
            &format!("Avatar Agent {index:02}"),
            "Avatar batch fixture",
            "assistant",
            None,
            Some(&session),
        );
    }
    insert_agent(
        &connection,
        "agent-avatar-absent",
        "Avatar Absent",
        "No stored avatar fixture",
        "assistant",
        None,
        Some("avatar-session-absent"),
    );
    drop(connection);

    for index in 0..30 {
        let agent_id = format!("agent-avatar-{index:02}");
        let session = format!("avatar-session-{index:02}");
        agent_registry_ops::dispatch(
            agent_registry_ops::OP_SET_AVATAR,
            json!({
                "agentId": agent_id,
                "genome": format!("{index:02x}").repeat(1024),
                "type": "creature.classic",
                "version": 2,
                "callerHarness": "opencode",
                "callerSession": session,
            }),
            store,
        )
        .expect("seed avatar read row through the real setter op");
    }
}

#[test]
fn avatar_read_vectors_are_producer_real_from_a_seeded_store() {
    let contract = avatar_read_fixture();
    assert_eq!(contract["version"], "avatar-read-vectors-v1.0");
    for field in [
        "agentIds",
        "avatars",
        "avatars[].agentId",
        "avatars[].genome",
        "avatars[].type",
        "avatars[].version",
    ] {
        assert!(
            contract["deliveryNotes"]["consumerFields"]
                .as_array()
                .expect("consumer field list")
                .iter()
                .any(|candidate| candidate == field),
            "delivery notes must name consumer field {field}"
        );
    }

    let (store, path) = fresh_store("avatar-read-vectors");
    seed_avatar_read_boundaries(&store, &path);
    for vector in contract["vectors"].as_array().expect("avatar vectors") {
        let actual = agent_registry_ops::dispatch(
            agent_registry_ops::OP_AVATAR_READ,
            vector["request"].clone(),
            &store,
        )
        .expect("avatar read vector request");
        assert_eq!(
            serde_json::to_vec(&actual).expect("serialize producer reply"),
            serde_json::to_vec(&vector["reply"]).expect("serialize committed reply"),
            "producer-real reply bytes for {}",
            vector["name"]
        );
        match vector["name"].as_str().expect("vector name") {
            "cold_batch_of_30_returns_30_stored_triples" => {
                assert_eq!(actual["avatars"].as_array().expect("avatars").len(), 30);
            }
            "requested_rows_without_a_stored_genome_are_absent" => {
                assert_eq!(actual["avatars"].as_array().expect("avatars").len(), 1);
            }
            other => panic!("unasserted avatar vector {other}"),
        }
    }
    drop(store);
    std::fs::remove_file(path).expect("remove fixture database");
}

#[test]
fn avatar_read_empty_and_over_cap_lists_refuse_with_the_named_bound() {
    let (store, path) = fresh_store("avatar-read-bounds");
    for agent_ids in [Vec::new(), vec!["agent-id"; 65]] {
        let refused = agent_registry_ops::dispatch(
            agent_registry_ops::OP_AVATAR_READ,
            json!({ "agentIds": agent_ids }),
            &store,
        )
        .expect_err("agentIds outside the batch bound must refuse");
        assert_eq!(refused.code, "invalid_request");
        assert!(refused.message.contains("1..=64"));
    }
    drop(store);
    std::fs::remove_file(path).expect("remove fixture database");
}

#[test]
fn set_avatar_genome_without_type_and_wrong_length_refuse_mutation_proof() {
    let (store, path) = fresh_store("avatar-shape");
    let connection = Connection::open(&path).expect("open avatar seed connection");
    insert_agent(
        &connection,
        "agent-avatar-target",
        "Avatar Target",
        "Avatar target fixture",
        "assistant",
        None,
        Some("avatar-session"),
    );
    drop(connection);

    let missing_type = agent_registry_ops::dispatch(
        agent_registry_ops::OP_SET_AVATAR,
        json!({
            "agentId": "agent-avatar-target",
            "genome": "a".repeat(2048),
            "callerHarness": "opencode",
            "callerSession": "avatar-session"
        }),
        &store,
    )
    .expect_err("genome without type must refuse");
    assert_eq!(missing_type.code, "invalid_request");
    assert!(missing_type.message.contains("requires type with genome"));

    let wrong_length = agent_registry_ops::dispatch(
        agent_registry_ops::OP_SET_AVATAR,
        json!({
            "agentId": "agent-avatar-target",
            "genome": "aaa",
            "type": "creature.classic",
            "callerHarness": "opencode",
            "callerSession": "avatar-session"
        }),
        &store,
    )
    .expect_err("a genome that isn't whole hex bytes must refuse");
    assert_eq!(wrong_length.code, "invalid_request");
    assert!(wrong_length.message.contains("an even number of them"));

    // Prefrontal checks only the genome's shape; Entorhinal checks the exact length
    // for each avatar type, so a classic-length genome under the wild type passes here.
    agent_registry_ops::dispatch(
        agent_registry_ops::OP_SET_AVATAR,
        json!({
            "agentId": "agent-avatar-target",
            "genome": "a".repeat(2048),
            "type": "creature.wild",
            "callerHarness": "opencode",
            "callerSession": "avatar-session"
        }),
        &store,
    )
    .expect("prefrontal leaves the per-type length to Entorhinal");
    agent_registry_ops::dispatch(
        agent_registry_ops::OP_SET_AVATAR,
        json!({
            "agentId": "agent-avatar-target",
            "genome": "c".repeat(32_768),
            "type": "creature.wild",
            "version": 1,
            "callerHarness": "opencode",
            "callerSession": "avatar-session"
        }),
        &store,
    )
    .expect("a wild-length genome is accepted");
    drop(store);
    std::fs::remove_file(path).expect("remove fixture database");
}

#[test]
fn set_avatar_seed_only_skip_cannot_overwrite_operator_choice_mutation_proof() {
    let (store, path) = fresh_store("avatar-seed-only");
    let connection = Connection::open(&path).expect("open avatar seed-only connection");
    insert_agent(
        &connection,
        "agent-avatar-target",
        "Avatar Target",
        "Avatar target fixture",
        "assistant",
        None,
        Some("avatar-session"),
    );
    drop(connection);
    let caller = json!({
        "callerHarness": "opencode",
        "callerSession": "avatar-session"
    });
    let first = agent_registry_ops::dispatch(
        agent_registry_ops::OP_SET_AVATAR,
        json!({
            "agentId": "agent-avatar-target",
            "genome": "a".repeat(2048),
            "type": "creature.classic",
            "version": 2,
            "callerHarness": caller["callerHarness"],
            "callerSession": caller["callerSession"]
        }),
        &store,
    )
    .expect("explicit avatar set");
    assert_eq!(first["applied"], true);

    let skipped = agent_registry_ops::dispatch(
        agent_registry_ops::OP_SET_AVATAR,
        json!({
            "agentId": "agent-avatar-target",
            "genome": "b".repeat(2048),
            "type": "creature.classic",
            "version": 2,
            "seedOnly": true,
            "callerHarness": caller["callerHarness"],
            "callerSession": caller["callerSession"]
        }),
        &store,
    )
    .expect("idempotent seed-only replay");
    assert_eq!(skipped["applied"], false);
    assert_eq!(skipped["avatar"]["genome"], "a".repeat(2048));
    assert_eq!(
        store
            .get_agent_avatar("agent-avatar-target")
            .expect("read avatar")
            .expect("stored avatar")
            .genome,
        "a".repeat(2048)
    );
    drop(store);
    std::fs::remove_file(path).expect("remove fixture database");
}

#[test]
fn set_avatar_unauthorized_caller_refuses_with_identity_vocabulary_mutation_proof() {
    let (store, path) = fresh_store("avatar-authority");
    let connection = Connection::open(&path).expect("open avatar authority connection");
    insert_agent(
        &connection,
        "agent-avatar-target",
        "Avatar Target",
        "Avatar target fixture",
        "assistant",
        None,
        Some("target-session"),
    );
    insert_agent(
        &connection,
        "agent-avatar-caller",
        "Avatar Caller",
        "Avatar caller fixture",
        "assistant",
        None,
        Some("caller-session"),
    );
    drop(connection);

    let refused = agent_registry_ops::dispatch(
        agent_registry_ops::OP_SET_AVATAR,
        json!({
            "agentId": "agent-avatar-target",
            "genome": "a".repeat(2048),
            "type": "creature.classic",
            "version": 2,
            "callerHarness": "opencode",
            "callerSession": "caller-session"
        }),
        &store,
    )
    .expect_err("another agent cannot re-roll the target avatar");
    assert_eq!(refused.code, "identity_conflict");
    assert_eq!(
        refused.message,
        "only the operator or agent agent-avatar-target's own session can change its identity (labels, tag, avatar or GitHub identity); this caller is neither"
    );
    drop(store);
    std::fs::remove_file(path).expect("remove fixture database");
}
