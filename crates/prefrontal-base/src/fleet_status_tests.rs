use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::rooms::types::{BoardPostInput, BoardWriteLane, RoomIdentity};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

use super::*;

struct Fixture {
    _dir: ScratchDir,
    path: PathBuf,
    store: Arc<AlfonsoCoreStore>,
    activity: Arc<SessionActivityTracker>,
    view: Arc<FleetView>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = ScratchDir::new(name);
        let path = dir.join("store.sqlite");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(name, path.to_string_lossy())).unwrap(),
        );
        let activity = Arc::new(SessionActivityTracker::default());
        let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&activity));
        let fixture = Self {
            _dir: dir,
            path,
            store,
            activity,
            view,
        };
        fixture.sql(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
             VALUES ('machine-local','local','local')",
        );
        fixture
    }

    /// Write on a separate connection: the change feed does not see it.
    fn sql(&self, sql: &str) {
        let conn = Connection::open(&self.path).unwrap();
        conn.busy_timeout(Duration::from_secs(5)).unwrap();
        conn.execute_batch(sql).unwrap();
    }

    fn agent(&self, agent_id: &str, session: Option<&str>, project: Option<&str>) {
        let conn = Connection::open(&self.path).unwrap();
        let address =
            session.map(|s| format!(r#"{{"server":"server-1","session":"{s}","version":1}}"#));
        conn.execute(
            "INSERT INTO agent (agent_id, name, tag, role, project_id,
                 residence_machine_id, residence_harness, residence_address_json,
                 residence_epoch, residence_state, created_at_ms, updated_at_ms)
             VALUES (?1, ?1, 'tag', CASE WHEN ?2 IS NULL THEN 'assistant' ELSE 'head' END,
                      ?2, ?3, ?4, ?5, ?6, ?7, 100, 100)",
            params![
                agent_id,
                project,
                session.map(|_| "machine-local"),
                session.map(|_| "opencode"),
                address,
                session.map(|_| 0_i64),
                session.map(|_| "live"),
            ],
        )
        .unwrap();
    }

    fn row(&self, agent_id: &str) -> Value {
        self.view
            .snapshot()
            .full_rows()
            .into_iter()
            .find(|row| row["agentId"] == agent_id)
            .unwrap_or_else(|| panic!("no row for {agent_id}"))
    }

    fn board(&self, agent: &str, session: &str) {
        self.store
            .seed_board_boot_agent_for_tests(agent, session, AgentRole::Head)
            .unwrap();
        self.store
            .board_owner_post(
                &RoomIdentity::new("opencode", session),
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some("status".into()),
                    rev: None,
                    props: Some(json!({"text": session})),
                    text: None,
                    block_id: Some("status.main".into()),
                    send_id: format!("status-{session}"),
                    now: Some(100),
                },
            )
            .unwrap();
    }

    fn set_status_props(&self, agent: &str, props: &str) {
        self.store
            .with_board_write_for_test(|conn| {
                assert_eq!(
                    conn.execute(
                        "UPDATE board_block SET props=?2 WHERE agent=?1 AND block_id='status.main'",
                        params![agent, props],
                    )?,
                    1
                );
                Ok(())
            })
            .unwrap();
    }
}

#[tokio::test]
async fn retained_fleet_matches_a_fresh_pass_after_random_commits() {
    let f = Fixture::new("fleet-retained-random");
    f.store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0, "projects":[]
            }))
            .unwrap(),
        )
        .unwrap();
    f.board("agent-a", "ses-a");
    f.agent("agent-b", Some("ses-b"), None);
    f.sql("INSERT INTO manager_task(background_task_id,parent_session_id,task_state,status_snapshot,
                   time_created,time_updated,session_id,substrate)
           VALUES('bg_fleet','ses-a','running','running',1,1,'ses-worker','broca');
           INSERT OR IGNORE INTO work_owner(kind,id,agent_id,created_at)
           VALUES('task','bg_fleet','agent-a',1);
           INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,head_agent_id,question,asked_at)
           VALUES('ask-fleet','user','ses-a','agent-a','Continue?',1);");
    let input_tables: Vec<_> = fleet_status_input_tables().into_iter().collect();
    let changes = f.store.change_feed().subscribe(Some(&input_tables));
    let fresh = FleetView::new_manual_for_test(Arc::clone(&f.store), Arc::clone(&f.activity));
    assert!(f.view.pass_after(&BTreeSet::new(), true, false).await);
    let residence_reads = || {
        f.store
            .store_timing_call_count_for_test("read_fleet_status:residence")
    };
    let before = residence_reads();
    f.set_status_props("agent-a", r#"{"text":"Only the board changed"}"#);
    assert!(
        f.view
            .pass_after(&changes.take().unwrap().tables, false, false)
            .await
    );
    assert_eq!(
        residence_reads(),
        before,
        "a board-only commit must not reread residence"
    );
    assert_eq!(
        f.row("agent-a")["board"]["statusText"],
        "Only the board changed"
    );

    let mut random = 0xfd42_5a80_u32;
    for step in 1..=300 {
        random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let change = (random >> 16) % 6;
        let before = residence_reads();
        if change == 0 {
            f.set_status_props(
                "agent-a",
                &json!({"text":format!("Status {step}")}).to_string(),
            );
        } else {
            f.store.with_board_write_for_test(|c| {
                let sql = match change {
                    1 => "UPDATE manager_task SET time_updated=?1,progress_json=json_object('tick',?1) WHERE background_task_id='bg_fleet'",
                    2 => "UPDATE manager_task SET task_state=CASE WHEN ?1 % 2=0 THEN 'running' ELSE 'completed' END WHERE background_task_id='bg_fleet'",
                    3 => "UPDATE agent SET residence_address_json=json_object('session','ses-b-'||?1,'server','server','version',1) WHERE agent_id='agent-b'",
                    4 => "UPDATE ask_requests SET answered_at=CASE WHEN ?1 % 2=0 THEN 500 ELSE NULL END WHERE request_id='ask-fleet'",
                    _ => "INSERT INTO module_config(key,value_json,updated_at) VALUES('not-a-fleet-setting',json(?1),?1) ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at",
                };
                c.execute(sql, [step])?;
                Ok(())
            }).unwrap();
        }
        if change == 5 {
            assert!(
                changes.take().is_none(),
                "an ordinary setting cannot wake fleet"
            );
        } else if let Some(wake) = changes.take() {
            assert!(f.view.pass_after(&wake.tables, false, false).await);
        }
        if change <= 2 || change == 5 {
            assert_eq!(residence_reads(), before, "commit {step}, action {change}");
        }
        fresh.refresh_now().await;
        let kept = f.view.snapshot();
        let direct = fresh.snapshot();
        assert_eq!(
            kept.status(),
            direct.status(),
            "commit {step}, action {change}"
        );
        assert_eq!(kept.unread_notice_count(), direct.unread_notice_count());
        assert_eq!(
            serde_json::to_vec(&kept.full_rows()).unwrap(),
            serde_json::to_vec(&direct.full_rows()).unwrap(),
            "commit {step}, action {change}"
        );
    }
}

#[tokio::test]
async fn an_unreadable_board_does_not_hide_any_fleet_row() {
    let f = Fixture::new("fleet-view-bad-board");
    f.store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0, "projects":[]
            }))
            .unwrap(),
        )
        .unwrap();
    f.board("agent-a", "ses-a");
    f.board("agent-b", "ses-b");
    f.set_status_props("agent-a", "not-json");

    assert!(
        f.view
            .pass(BTreeSet::from(FleetGroup::ALL), true, false)
            .await
    );
    let reply = f.view.read(json!({})).await.unwrap();
    assert_eq!(reply["agents"].as_array().unwrap().len(), 2);
    assert!(f.row("agent-a").get("board").is_none());
    assert_eq!(f.row("agent-a")["unavailableGroups"], json!(["board"]));
    assert!(f.row("agent-a").get("latestActivityMs").is_none());
    assert_eq!(f.row("agent-b")["board"]["statusText"], "ses-b");
    assert!(f.row("agent-b").get("unavailableGroups").is_none());
    assert_eq!(f.row("agent-a")["work"]["masons"], 0);
    let before = f.view.snapshot().version();
    assert!(
        f.view
            .pass(BTreeSet::from(FleetGroup::ALL), true, false)
            .await
    );
    assert_eq!(f.view.snapshot().version(), before);
    assert_eq!(f.view.logged_failures.lock().unwrap().len(), 1);

    // Refreshing a healthy group must not erase another group's failure.
    assert!(
        f.view
            .pass(BTreeSet::from([FleetGroup::Work]), false, false)
            .await
    );
    assert_eq!(f.row("agent-a")["unavailableGroups"], json!(["board"]));
    f.set_status_props("agent-a", r#"{"text":"ses-a"}"#);
    assert!(
        f.view
            .pass(BTreeSet::from([FleetGroup::Board]), false, false)
            .await
    );
    assert_eq!(f.row("agent-a")["board"]["statusText"], "ses-a");
    assert!(f.row("agent-a").get("unavailableGroups").is_none());
    assert_eq!(
        f.view.snapshot().changes_since(before).unwrap(),
        vec![json!({
            "agentId": "agent-a", "board": {"statusText":"ses-a", "updatedAtMs":100, "lanes":[], "truncated":false},
            "latestActivityMs":100, "unavailableGroups":null
        })]
    );

    let recovered = f.view.snapshot().version();
    f.set_status_props("agent-a", "not-json");
    assert!(
        f.view
            .pass(BTreeSet::from([FleetGroup::Board]), false, false)
            .await
    );
    assert!(f.row("agent-a").get("board").is_none());
    assert_eq!(
        f.view.snapshot().changes_since(recovered).unwrap(),
        vec![json!({
            "agentId":"agent-a", "board":null, "latestActivityMs":null, "unavailableGroups":["board"]
        })]
    );
    assert_eq!(f.view.logged_failures.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn unreadable_asks_leave_other_groups_and_heads_available() {
    let f = Fixture::new("fleet-view-bad-asks");
    f.agent("agent-a", Some("ses-a"), Some("project-1"));
    f.agent("agent-b", Some("ses-b"), None);
    f.store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[{"project_id":"project-1", "workspace_id":null, "roots":["/p1"]}]
            }))
            .unwrap(),
        )
        .unwrap();
    f.sql("UPDATE agent_placement SET roots_json='[1]' WHERE project_id='project-1'");
    assert!(
        f.view
            .pass(BTreeSet::from(FleetGroup::ALL), true, false)
            .await
    );
    assert_eq!(f.row("agent-a")["unavailableGroups"], json!(["asks"]));
    assert_eq!(f.row("agent-a")["project"], json!({"id":"project-1"}));
    assert!(f.row("agent-a").get("pendingAskCount").is_none());
    assert!(f.row("agent-a").get("board").is_some());
    assert_eq!(f.row("agent-b")["pendingAskCount"], 0);
}

#[test]
fn head_failure_logs_are_deduplicated_by_agent_group_and_code() {
    let f = Fixture::new("fleet-view-failure-logs");
    let mut failure = FleetGroupFailure {
        agent_id: "a".into(),
        group: FleetGroup::Board,
        code: "already_exists".into(),
        error: "first error".into(),
    };
    f.view.log_failures(&[failure.clone()]);
    failure.error = "different message, same code".into();
    f.view.log_failures(&[failure.clone()]);
    assert_eq!(f.view.logged_failures.lock().unwrap().len(), 1);
    failure.agent_id = "b".into();
    f.view.log_failures(&[failure.clone()]);
    failure.group = FleetGroup::Work;
    f.view.log_failures(&[failure.clone()]);
    failure.code = "invalid_data".into();
    f.view.log_failures(&[failure]);
    assert_eq!(f.view.logged_failures.lock().unwrap().len(), 4);
}

#[test]
fn unavailable_work_is_omitted_instead_of_reported_as_zero() {
    let mut inputs = Inputs::new(FleetAgent {
        computer: None,
        waiting_modules: Vec::new(),
        waiting_modules_known: false,
        reports_to: None,
        agent_id: "agent-a".into(),
        supervisor_agent_id: None,
        seat: None,
        workspace: None,
        project_id: None,
        project_name: None,
        project_roots: Vec::new(),
        working_root: None,
        harness: None,
        session: None,
        released_here: None,
        probe: false,
        start_status: None,
    });
    inputs.unavailable.insert(FleetGroup::Work);
    let values = inputs.values(None);
    assert!(values[FIELDS.iter().position(|field| *field == "work").unwrap()].is_null());
    assert_eq!(
        values[FIELDS
            .iter()
            .position(|field| *field == "unavailableGroups")
            .unwrap()],
        json!(["work"])
    );
    assert_eq!(
        values[FIELDS
            .iter()
            .position(|field| *field == "activity")
            .unwrap()],
        "unknown"
    );
}

#[tokio::test]
async fn a_fleet_schema_failure_still_fails_the_rebuild() {
    let f = Fixture::new("fleet-view-schema-failure");
    f.agent("agent-a", Some("ses-a"), None);
    f.sql("ALTER TABLE board_block RENAME COLUMN props TO missing_props");
    assert!(
        !f.view
            .pass(BTreeSet::from(FleetGroup::ALL), true, false)
            .await
    );
    assert_eq!(f.view.snapshot().status(), &Readiness::Building);
    assert!(f.view.snapshot().full_rows().is_empty());
}

#[tokio::test]
async fn a_full_read_serves_every_row_and_a_current_token_is_unchanged() {
    let f = Fixture::new("fleet-view-read");
    f.agent("agent-a", Some("ses-a"), None);
    f.agent("agent-b", None, None);
    f.view.refresh_now().await;
    let reply = f.view.read(json!({})).await.unwrap();
    assert_eq!(reply["unchanged"], false);
    let rows = reply["agents"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let a = &rows[0];
    assert_eq!(a["agentId"], "agent-a");
    assert_eq!(
        a["residence"],
        json!({"harness": "opencode", "state": "active", "session": "ses-a"})
    );
    assert_eq!(
        a["work"],
        json!({"masons": 0, "sidekicks": 0, "consults": 0, "campaigns": 0})
    );
    assert_eq!(a["activity"], "unknown");
    assert_eq!(a["board"], json!({"lanes": [], "truncated": false}));
    assert!(a.get("activityAtMs").is_none());
    // A dormant agent keeps a null residence rather than omitting it.
    assert_eq!(rows[1]["residence"], Value::Null);

    let token = reply["token"].as_str().unwrap().to_owned();
    let again = f.view.read(json!({"token": token})).await.unwrap();
    assert_eq!(again, json!({"token": token, "unchanged": true}));
    // A token from another core process, or malformed, gets the full rows.
    let other = f
        .view
        .read(json!({"token": "0123456789abcdef:1"}))
        .await
        .unwrap();
    assert_eq!(other["unchanged"], false);
    assert!(f.view.read(json!({"unexpected": 1})).await.is_err());
}

#[tokio::test]
async fn fleet_status_read_only_store_without_waiting_modules_column_omits_the_field() {
    let f = Fixture::new("fleet-read-only-pre-waiting-modules");
    f.agent("agent-a", Some("ses-a"), None);
    f.sql("ALTER TABLE entorhinal_residence DROP COLUMN waiting_modules_json");
    let read_only = AlfonsoCoreStore::open_read_only(&dev_descriptor(
        "fleet-read-only-pre-waiting-modules",
        f.path.to_string_lossy(),
    ))
    .unwrap();
    let view = FleetView::new_manual_for_test(Arc::new(read_only), f.activity.clone());
    view.refresh_now().await;
    let reply = view.read(json!({})).await.unwrap();
    assert_eq!(reply["agents"][0]["agentId"], "agent-a");
    assert!(reply["agents"][0].get("waitingModules").is_none());
    assert_eq!(reply["agents"][0]["waitingModulesKnown"], false);
}

#[tokio::test]
async fn fleet_workspace_head_seat_and_name_change_in_watch_patches() {
    let f = Fixture::new("fleet-workspace-head-seat");
    f.agent("agent-a", None, None);
    f.view.refresh_now().await;
    assert!(f.row("agent-a").get("seat").is_none());
    let before = f.view.snapshot().version();
    f.sql("UPDATE agent SET role='workspace_head', workspace_id='workspace-a' WHERE agent_id='agent-a';
           INSERT INTO agent_placement_workspace(workspace_id,name) VALUES('workspace-a','Ocean')");
    assert!(FleetGroup::touched_by(["agent_placement_workspace"]).contains(&FleetGroup::Residence));
    f.view.refresh_now().await;
    let added = f.view.snapshot();
    assert_eq!(f.row("agent-a")["seat"], "workspace_head");
    assert_eq!(
        added.changes_since(before).unwrap(),
        vec![
            json!({"agentId":"agent-a","seat":"workspace_head","workspace":{"id":"workspace-a","name":"Ocean"}})
        ]
    );

    f.sql("UPDATE agent_placement_workspace SET name='Ocean Lab' WHERE workspace_id='workspace-a'");
    f.view.refresh_now().await;
    let renamed = f.view.snapshot();
    assert_eq!(
        renamed.changes_since(added.version()).unwrap(),
        vec![json!({"agentId":"agent-a","workspace":{"id":"workspace-a","name":"Ocean Lab"}})]
    );
    f.sql("UPDATE agent SET role='assistant', workspace_id=NULL WHERE agent_id='agent-a'");
    f.view.refresh_now().await;
    assert!(f.row("agent-a").get("seat").is_none());
    assert_eq!(
        f.view.snapshot().changes_since(renamed.version()).unwrap(),
        vec![json!({"agentId":"agent-a","seat":null,"workspace":null})]
    );
}

#[tokio::test]
async fn changes_since_a_cursor_carry_only_the_fields_that_changed() {
    let f = Fixture::new("fleet-view-patch");
    f.agent("agent-a", Some("ses-a"), None);
    f.agent("agent-b", Some("ses-b"), None);
    f.view.refresh_now().await;
    let before = f.view.snapshot().version();
    f.sql("UPDATE agent SET residence_address_json=json_set(residence_address_json,'$.session','ses-new') WHERE agent_id='agent-a'");
    f.view.refresh_now().await;
    let snapshot = f.view.snapshot();
    assert!(snapshot.version() > before);
    assert_eq!(
        snapshot.changes_since(before).unwrap(),
        vec![json!({
            "agentId": "agent-a",
            "residence": {"harness": "opencode", "state": "active", "session": "ses-new"}
        })]
    );
    // Nothing changed since the current version.
    assert_eq!(snapshot.changes_since(snapshot.version()), Some(Vec::new()));
    // A refresh that finds nothing new publishes nothing.
    f.view.refresh_now().await;
    assert_eq!(f.view.snapshot().version(), snapshot.version());
}

#[tokio::test]
async fn dnd_layers_change_the_view_token_and_cover_hirees() {
    use prefrontal_core_store::inbox::DndLayerKey;
    let f = Fixture::new("fleet-view-dnd");
    f.agent("head", Some("ses-head"), None);
    f.agent("hiree", Some("ses-hiree"), None);
    f.sql("UPDATE agent SET role='hiree',project_id='hiree-project' WHERE agent_id='hiree'");
    f.store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[{"project_id":"hiree-project", "workspace_id":null, "roots":["/hiree"]}]
            }))
            .unwrap(),
        )
        .unwrap();
    f.view.refresh_now().await;
    let before = f.view.snapshot();
    f.store
        .inbox_dnd_set(&DndLayerKey::UserFleet, 200, 100)
        .unwrap()
        .unwrap();
    f.store
        .inbox_dnd_set(&DndLayerKey::UserAgent("head".into()), 300, 100)
        .unwrap()
        .unwrap();
    f.store
        .inbox_dnd_set(&DndLayerKey::AgentSelf("head".into()), 400, 100)
        .unwrap()
        .unwrap();
    f.view.refresh_now().await;
    let active = f.view.snapshot();
    assert_ne!(active.token(), before.token());
    assert_eq!(f.row("head")["dnd_until_ms"], 400);
    assert_eq!(
        f.row("head")["dnd_layers"],
        json!([
            {"layer":"user_fleet","until_ms":200},
            {"layer":"user_agent","until_ms":300},
            {"layer":"agent_self","until_ms":400}
        ])
    );
    assert_eq!(
        f.row("hiree")["dnd_layers"],
        json!([{"layer":"user_fleet","until_ms":200}])
    );
    assert_eq!(f.row("hiree")["dnd_until_ms"], 200);
    f.store.inbox_dnd_commit_expiries(200).unwrap();
    f.view.refresh_now().await;
    let partial = f.view.snapshot();
    assert_ne!(partial.token(), active.token());
    assert_eq!(
        partial.changes_since(active.version()).unwrap(),
        vec![
            json!({
                "agentId":"head", "dnd_layers":[
                    {"layer":"user_agent","until_ms":300},
                    {"layer":"agent_self","until_ms":400}
                ]
            }),
            json!({"agentId":"hiree", "dnd_layers":null, "dnd_until_ms":null}),
        ]
    );
    f.store.inbox_dnd_commit_expiries(400).unwrap();
    f.view.refresh_now().await;
    assert_eq!(
        f.view.snapshot().changes_since(partial.version()).unwrap(),
        vec![json!({
            "agentId":"head", "dnd_layers":null, "dnd_until_ms":null
        })]
    );
    assert!(f.row("head").get("dnd_layers").is_none());
}

#[tokio::test]
async fn an_agent_that_enters_is_a_full_row_and_one_that_leaves_is_removed() {
    let f = Fixture::new("fleet-view-membership");
    f.agent("agent-a", Some("ses-a"), None);
    f.agent("agent-b", Some("ses-b"), None);
    f.view.refresh_now().await;
    let before = f.view.snapshot().version();
    f.agent("agent-c", None, None);
    f.sql("UPDATE agent SET terminal_reason = 'deleted', terminal_at_ms = 200 WHERE agent_id = 'agent-b'");
    f.view.refresh_now().await;
    let changes = f.view.snapshot().changes_since(before).unwrap();
    assert_eq!(changes.len(), 2, "{changes:?}");
    assert_eq!(changes[0], json!({"agentId": "agent-b", "removed": true}));
    assert_eq!(changes[1]["agentId"], "agent-c");
    for field in ["residence", "board", "work", "activity"] {
        assert!(changes[1].get(field).is_some(), "full row lacks {field}");
    }
    // The agent coming back is a full row again and no longer removed.
    let gone = f.view.snapshot().version();
    f.sql(
        "UPDATE agent SET terminal_reason = NULL, terminal_at_ms = NULL WHERE agent_id = 'agent-b'",
    );
    f.view.refresh_now().await;
    let back = f.view.snapshot().changes_since(gone).unwrap();
    assert_eq!(back.len(), 1);
    assert_eq!(back[0]["residence"]["session"], "ses-b");
    assert!(back[0].get("removed").is_none());
}

#[tokio::test]
async fn a_cursor_ahead_of_the_view_or_from_another_process_cannot_be_answered() {
    let f = Fixture::new("fleet-view-cursor");
    f.agent("agent-a", None, None);
    f.view.refresh_now().await;
    let snapshot = f.view.snapshot();
    let version = snapshot.version();
    assert_eq!(snapshot.version_of(&snapshot.token()), Some(version));
    assert_eq!(snapshot.version_of("0123456789abcdef:1"), None);
    assert_eq!(snapshot.version_of("garbage"), None);
    assert_eq!(snapshot.changes_since(version + 1), None);
}

#[tokio::test(start_paused = true)]
async fn forgetting_an_old_removal_makes_older_cursors_resync() {
    let f = Fixture::new("fleet-view-floor");
    f.agent("agent-a", None, None);
    f.agent("agent-b", None, None);
    f.view.refresh_now().await;
    let before = f.view.snapshot().version();
    f.sql("UPDATE agent SET terminal_reason = 'deleted', terminal_at_ms = 200 WHERE agent_id = 'agent-b'");
    f.view.refresh_now().await;
    let after = f.view.snapshot().version();
    assert!(f.view.snapshot().changes_since(before).is_some());
    tokio::time::advance(REMOVAL_MEMORY + Duration::from_secs(1)).await;
    assert!(f.view.pass_after(&BTreeSet::new(), false, false).await);
    let snapshot = f.view.snapshot();
    assert_eq!(
        snapshot.version(),
        after,
        "forgetting publishes no new version"
    );
    assert_eq!(
        snapshot.changes_since(before),
        None,
        "may have missed the removal"
    );
    assert_eq!(snapshot.changes_since(after), Some(Vec::new()));
}

#[tokio::test]
async fn an_activity_change_updates_only_the_activity_fields_without_a_store_read() {
    let f = Fixture::new("fleet-view-activity");
    f.agent("agent-a", Some("ses-a"), None);
    f.view.refresh_now().await;
    let before = f.view.snapshot().version();
    let event: CanonicalEvent = serde_json::from_value(
        json!({"type": "session_status", "sessionID": "ses-a", "status": {"state": "active"}}),
    )
    .unwrap();
    f.activity.observe(&event, 1_234);
    f.view.apply(None, false);
    let changes = f.view.snapshot().changes_since(before).unwrap();
    assert_eq!(
        changes,
        vec![json!({"agentId": "agent-a", "activity": "busy", "activityAtMs": 1_234})]
    );
}

#[tokio::test]
async fn the_drift_check_reports_a_change_that_never_reached_the_view() {
    let f = Fixture::new("fleet-view-drift");
    f.agent("agent-a", Some("ses-a"), None);
    f.view.refresh_now().await;
    assert_eq!(f.view.drift().0, 0);
    // A write on another connection is invisible to the change feed, exactly
    // like a write to a table no group declares.
    f.sql("UPDATE agent SET residence_address_json=json_set(residence_address_json,'$.session','ses-new') WHERE agent_id='agent-a'");
    f.view
        .pass(BTreeSet::from(FleetGroup::ALL), true, true)
        .await;
    let (total, events) = f.view.drift();
    assert_eq!(total, 1);
    assert_eq!(events[0].agent_id, "agent-a");
    assert_eq!(events[0].field, "residence");
    // The fresh value replaced the stale one.
    assert_eq!(f.row("agent-a")["residence"]["session"], "ses-new");
}

#[tokio::test]
async fn missing_placement_refuses_reads_until_one_is_committed() {
    let f = Fixture::new("fleet-view-placement");
    f.agent("agent-a", Some("ses-a"), Some("project-1"));
    f.view.refresh_now().await;
    let refused = f.view.read(json!({})).await.unwrap_err();
    assert_eq!(refused.code, "workspace_membership_unavailable");
    f.store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark": "1", "last_success_ms": 1, "lag_ms": 0,
                "projects": [{"project_id": "project-1", "workspace_id": null, "roots": ["/p1"]}]
            }))
            .unwrap(),
        )
        .unwrap();
    f.view.refresh_now().await;
    let reply = f.view.read(json!({})).await.unwrap();
    assert_eq!(reply["agents"][0]["pendingAskCount"], 0);
}

#[tokio::test]
async fn admission_status_reaches_live_fleet_and_agent_details() {
    use prefrontal_core_store::{
        entorhinal_residence::EntorhinalResidence,
        replaced_computer::{Replacement, ReplacementState},
    };

    let mut f = Fixture::new("fleet-admission-wait");
    f.view = FleetView::new(Arc::clone(&f.store), Arc::clone(&f.activity));
    f.agent("fern", Some("ses-fern"), Some("project-1"));
    f.agent("ash", Some("ses-ash"), Some("project-2"));
    f.store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark": "1", "last_success_ms": 1, "lag_ms": 0,
                "projects": [
                    {"project_id": "project-1", "workspace_id": null, "roots": ["/p1"]},
                    {"project_id": "project-2", "workspace_id": null, "roots": ["/p2"]}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
    let residence = |agent: &str, status: &str, at| EntorhinalResidence {
        agent_id: agent.into(),
        status: status.into(),
        epoch: 1,
        observed_at_ms: at,
        holder: None,
        holder_name: None,
        holder_box: None,
    };
    f.store
        .record_entorhinal_residence(&residence("ash", "held_elsewhere", 20))
        .unwrap();
    let details = |agent| {
        crate::agent_details::build(
            &f.store,
            json!({"agentId":agent}),
            100,
            &Default::default(),
            &Default::default(),
        )
        .unwrap()
    };
    let mut published = f.view.subscribe();
    f.view.ready(Duration::from_secs(10)).await.unwrap();
    let untouched_details = serde_json::to_vec(&details("ash")).unwrap();
    let untouched_row = serde_json::to_vec(&f.row("ash")).unwrap();
    assert!(details("fern").get("status").is_none());
    assert!(f.row("fern").get("status").is_none());

    f.store
        .observe_computer_replacement(
            Replacement {
                id: "10".repeat(16),
                by: Some("Studio".into()),
                at_ms: 5,
                state: ReplacementState::Kept,
            },
            10,
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.row("fern")["status"].is_null() {
            published.changed().await.unwrap();
        }
    })
    .await
    .expect("fleet publishes the admission wait");

    let status = &f.row("fern")["status"];
    assert_eq!(details("fern")["status"], *status);
    assert_eq!(status["state"], "waiting");
    assert_eq!(status["code"], "residence_pending");
    assert!(status["text"].as_str().is_some_and(|text| !text.is_empty()));
    assert_eq!(status["causes"].as_array().unwrap().len(), 1);
    assert_eq!(status["causes"][0]["code"], "fonso_admission_wait");
    assert_eq!(
        serde_json::to_vec(&details("ash")).unwrap(),
        untouched_details
    );
    assert_eq!(serde_json::to_vec(&f.row("ash")).unwrap(), untouched_row);

    let before = f.view.snapshot().version();
    f.store
        .record_entorhinal_residence(&residence("fern", "held_here", 21))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.row("fern").get("status").is_some() {
            published.changed().await.unwrap();
        }
    })
    .await
    .expect("fleet publishes that the wait ended");
    assert_eq!(
        f.view.snapshot().changes_since(before).unwrap(),
        [json!({"agentId":"fern","status":null})]
    );
    assert!(details("fern").get("status").is_none());
}

#[tokio::test]
async fn the_writer_follows_commits_through_the_change_feed() {
    let mut f = Fixture::new("fleet-view-writer");
    f.view = FleetView::new(Arc::clone(&f.store), Arc::clone(&f.activity));
    f.agent("agent-a", Some("ses-a"), None);
    let mut published = f.view.subscribe();
    let first = f.view.ready(Duration::from_secs(10)).await.unwrap();
    assert_eq!(first.full_rows()[0]["residence"]["state"], "active");
    published.borrow_and_update();
    f.store.with_board_write_for_test(|c| {
        c.execute("UPDATE agent SET residence_address_json=json_set(residence_address_json,'$.session','ses-new') WHERE agent_id='agent-a'", [])
    }).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            published.changed().await.unwrap();
            if f.row("agent-a")["residence"]["session"] == "ses-new" {
                break;
            }
        }
    })
    .await
    .expect("the writer applied the commit");
}

#[tokio::test]
async fn fleet_watch_patches_waiting_counts_when_only_launch_progress_changes() {
    let mut f = Fixture::new("fleet-view-routing-wait");
    f.view = FleetView::new(Arc::clone(&f.store), Arc::clone(&f.activity));
    f.agent("agent-a", Some("ses-a"), None);
    f.sql(
        "INSERT INTO manager_task (background_task_id,parent_session_id,task_state,status_snapshot,time_created,time_updated)
         VALUES ('bg_held','ses-a','pending','pending',1,1);
         INSERT OR REPLACE INTO work_owner(kind,id,agent_id,created_at)
         VALUES ('task','bg_held','agent-a',1);",
    );
    let mut published = f.view.subscribe();
    let initial = f.view.ready(Duration::from_secs(10)).await.unwrap();
    assert!(f.row("agent-a").get("waitingCounts").is_none());
    let mut previous = initial.version();
    for (progress, waiting) in [
        (
            Some(r#"{"masonAccountLaunchWait":{"since":1,"wait":{"reason":"paid_choice"}}}"#),
            json!({"sidekick":1}),
        ),
        (None, Value::Null),
    ] {
        published.borrow_and_update();
        f.store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE manager_task SET progress_json=?1 WHERE background_task_id='bg_held'",
                    [progress],
                )
            })
            .unwrap();
        let current = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                published.changed().await.unwrap();
                if f.row("agent-a")["waitingCounts"] == waiting {
                    break f.view.snapshot();
                }
            }
        })
        .await
        .expect("the fleet writer should observe a progress-only change to the launch hold");
        assert_eq!(
            current.changes_since(previous).unwrap(),
            vec![json!({"agentId":"agent-a","waitingCounts":waiting})]
        );
        previous = current.version();
    }
}

/// The writer sends a failed start, each deferred attempt and the start that
/// succeeded when they are committed, without the five-minute check.
#[tokio::test]
async fn the_writer_follows_a_hired_agents_start_until_it_succeeds() {
    use prefrontal_core_store::hire_request::{HireLaunch, HirePlacement, HireReply, HireStep};

    let mut f = Fixture::new("fleet-view-start-status");
    f.view = FleetView::new(Arc::clone(&f.store), Arc::clone(&f.activity));
    f.agent("agent-a", None, None);
    f.agent("agent-b", None, None);
    let (key, package) = ("hire-a", Some("@example/persona"));
    let mut published = f.view.subscribe();
    let first = f.view.ready(Duration::from_secs(10)).await.unwrap();
    assert!(f.row("agent-a").get("status").is_none());

    let launch = HireLaunch {
        runner_module: "broca".into(),
        harness: "broca".into(),
        model: json!({"provider":"example","model":"example"}),
        bound_folder: "/work".into(),
    };
    f.store
        .register_hire_request(
            key,
            &json!({"name":"A","persona":{"package":package}}),
            &HirePlacement::WorkspaceHead("workspace-a".into()),
            Ok(&launch),
            1,
        )
        .unwrap();
    for step in [HireStep::B, HireStep::C] {
        f.store
            .checkpoint_hire_step(key, step, "agent-a", 1)
            .unwrap();
    }
    let mut version = first.version();
    let mut next = async |write: &dyn Fn(&AlfonsoCoreStore), expected: Value| {
        published.borrow_and_update();
        write(&f.store);
        tokio::time::timeout(Duration::from_secs(10), published.changed())
            .await
            .expect("the writer applied the commit")
            .unwrap();
        let snapshot = f.view.snapshot();
        assert_eq!(
            snapshot.changes_since(version).unwrap(),
            [json!({"agentId":"agent-a","status":expected})]
        );
        version = snapshot.version();
        // The agent's page says the same.
        let details = crate::agent_details::build(
            &f.store,
            json!({"agentId":"agent-a"}),
            1,
            &Default::default(),
            &Default::default(),
        )
        .unwrap();
        assert_eq!(details["status"], expected);
        assert_eq!(details.get("status").is_none(), expected.is_null());
        assert_eq!(
            f.row("agent-a").get("status").is_none(),
            expected.is_null(),
            "a full row omits an absent status"
        );
    };
    next(
        &|store| {
            let reply = HireReply::failed(HireStep::D, "start_failed", Some("agent-a".into()));
            store.record_hire_reply(key, &reply, 2).unwrap();
        },
        json!({"state":"failed","code":"start_failed","retrying":true,
            "text":"Couldn't start its chat. CortexKit tries again by itself.",
            "causes":[{"code":"hire_chat_not_started","group":"other","values":{"again":"by_itself"}}]}),
    )
    .await;
    next(
        &|store| {
            assert!(store
                .prepare_deferred_catalog_hire_start(key, "agent-a", package, None)
                .unwrap());
            store.defer_catalog_hire_start(key, "agent-a", 3).unwrap();
        },
        json!({"state":"waiting","text":"Waiting for its persona to arrive from the catalog"}),
    )
    .await;
    next(
        &|store| {
            let failure = "runner_busy".into();
            store
                .record_deferred_catalog_hire_failure(
                    key,
                    "agent-a",
                    HireStep::D,
                    &failure,
                    false,
                    None,
                    4,
                )
                .unwrap();
        },
        json!({"state":"failed","code":"runner_busy","retrying":true,
            "text":"Couldn't start its chat: the program that runs it is busy. CortexKit tries again by itself.",
            "causes":[{"code":"hire_program_busy","group":"wait","values":{"again":"by_itself"}}]}),
    )
    .await;
    next(
        &|store| store.finish_deferred_catalog_hire(key, false).unwrap(),
        Value::Null,
    )
    .await;
}

#[tokio::test]
async fn fleet_board_writer_keeps_held_summaries_and_drift_still_rebuilds() {
    let mut f = Fixture::new("fleet-view-board-reuse");
    f.store
        .replace_agent_placement(
            &serde_json::from_value(
                json!({"watermark":"1","last_success_ms":1,"lag_ms":0,"projects":[]}),
            )
            .unwrap(),
        )
        .unwrap();
    f.board("agent-a", "ses-a");
    f.board("agent-b", "ses-b");
    f.view = FleetView::new(Arc::clone(&f.store), Arc::clone(&f.activity));
    let mut published = f.view.subscribe();
    let first = f.view.ready(Duration::from_secs(10)).await.unwrap();
    published.borrow_and_update();

    // Simulate an out-of-band edit that neither wakes the writer nor advances
    // the board generation, so only the full drift rebuild should find it.
    f.sql(
        r#"BEGIN IMMEDIATE;
        UPDATE board_block SET props='{"text":"Missed"}' WHERE agent='agent-b';
        DELETE FROM board_generation_dirty_owner WHERE agent='agent-b';
        COMMIT;"#,
    );
    f.set_status_props("agent-a", r#"{"text":"Changed"}"#);
    tokio::time::timeout(Duration::from_secs(10), published.changed())
        .await
        .unwrap()
        .unwrap();
    let changes = f.view.snapshot().changes_since(first.version()).unwrap();
    assert_eq!(changes.len(), 1, "{changes:?}");
    assert_eq!(changes[0]["agentId"], "agent-a");
    assert_eq!(changes[0]["board"]["statusText"], "Changed");
    assert_eq!(f.row("agent-b")["board"]["statusText"], "ses-b");

    // A task starts in the same moment as the next board edit. No board reads
    // the tasks, so the other boards keep their summaries.
    let write_board_and = |text: &str, other: &str| {
        f.store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE board_block SET props=json_object('text',?1) WHERE agent='agent-a'",
                    [text],
                )?;
                assert_eq!(conn.execute(other, [])?, 1);
                Ok(())
            })
            .unwrap();
    };
    write_board_and(
        "Beside a task",
        "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,task_state,
            status_snapshot,time_created,time_updated,session_id,substrate)
         VALUES ('bg_beside','ses-elsewhere','/w','running','running',1,1,'ses-worker','broca')",
    );
    tokio::time::timeout(Duration::from_secs(10), published.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.row("agent-a")["board"]["statusText"], "Beside a task");
    assert_eq!(f.row("agent-b")["board"]["statusText"], "ses-b");

    f.view.check_drift_now_for_test().await;
    assert_eq!(f.row("agent-b")["board"]["statusText"], "Missed");
    assert_eq!(f.view.drift().0, 1);

    // The computer binding decides which boards can be read here, so a write to
    // it beside a board edit reads every board again.
    f.sql(
        r#"BEGIN IMMEDIATE;
        UPDATE board_block SET props='{"text":"Missed again"}' WHERE agent='agent-b';
        DELETE FROM board_generation_dirty_owner WHERE agent='agent-b';
        COMMIT;"#,
    );
    published.borrow_and_update();
    write_board_and(
        "Beside a binding",
        "UPDATE machine_binding SET pairing_state=pairing_state WHERE binding_kind='local'",
    );
    tokio::time::timeout(Duration::from_secs(10), published.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.row("agent-a")["board"]["statusText"], "Beside a binding");
    assert_eq!(f.row("agent-b")["board"]["statusText"], "Missed again");
}

/// A commit that only moves a task's progress clock changes nothing the fleet
/// shows: running counts read task state, pause, ownership and finalization,
/// not progress. Such commits come several times a second while workers run,
/// so the writer must not recount every agent's work for them; a state change
/// still does.
#[tokio::test]
async fn progress_only_task_commits_do_not_recount_every_agents_work() {
    let mut f = Fixture::new("fleet-view-progress-commits");
    f.view = FleetView::new(Arc::clone(&f.store), Arc::clone(&f.activity));
    f.agent("agent-a", Some("ses-a"), None);
    f.agent("agent-b", Some("ses-b"), None);
    f.sql(
        "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,task_state,
            status_snapshot,time_created,time_updated,session_id,substrate)
         VALUES ('bg_progress','ses-a','/w','running','running',1,1,'ses-worker','broca');
         INSERT OR REPLACE INTO work_owner(kind,id,agent_id,created_at) VALUES ('task','bg_progress','agent-a',1);",
    );
    f.view.ready(Duration::from_secs(10)).await.unwrap();
    let work = f.row("agent-a")["work"].clone();
    assert_eq!(work["sidekicks"], 1, "{work}");
    // Let the first build's pacing window close before counting.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let before = f
        .store
        .store_timing_call_count_for_test("read_fleet_status:work");
    for tick in 0..20 {
        f.store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE manager_task SET progress_json=json_object('stallCheckAt',?1),time_updated=?1
                     WHERE background_task_id='bg_progress'",
                    [tick],
                )
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(700)).await;
    let recounts = f
        .store
        .store_timing_call_count_for_test("read_fleet_status:work")
        - before;
    assert_eq!(f.row("agent-a")["work"], work, "nothing visible changed");
    assert_eq!(
        recounts, 0,
        "20 progress-only commits over 2 s recounted every agent's work {recounts} times"
    );
    f.store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE manager_task SET task_state='completed',status_snapshot='completed'
                 WHERE background_task_id='bg_progress'",
                [],
            )
        })
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while f.row("agent-a")["work"]["sidekicks"] != 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "a finished task must still leave the count"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The writer must not outlive its view. A writer that held the view kept the
/// store open after its runtime dropped it, so reopening the same store in the
/// same process failed as a live second writer.
#[tokio::test]
async fn the_writer_ends_and_releases_the_store_when_its_view_drops() {
    let mut f = Fixture::new("fleet-view-writer-drop");
    f.view = FleetView::new(Arc::clone(&f.store), Arc::clone(&f.activity));
    f.agent("agent-a", Some("ses-a"), None);
    f.view.ready(Duration::from_secs(10)).await.unwrap();
    let store = Arc::downgrade(&f.store);
    let Fixture {
        store: held, view, ..
    } = f;
    drop(view);
    drop(held);
    tokio::time::timeout(Duration::from_secs(10), async {
        while store.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the writer released the store after its view dropped");
}
