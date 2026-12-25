#[path = "../support/mason_material.rs"]
mod mason_material;
use mason_material::assert_mason_material;

use prefrontal_core::{campaign::CampaignStore, rooms::types::RoomIdentity};
use prefrontal_core_module::persona::{
    self,
    ops::dispatch_with_project,
    role,
    role::embedded_base::TestRoleRevisions,
    wire::{AuthenticatedActor, OP_MATERIAL},
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc};

struct Env {
    _lock: std::sync::MutexGuard<'static, ()>,
    root: PathBuf,
    project: PathBuf,
    old_home: Option<std::ffi::OsString>,
    store: Arc<AlfonsoCoreStore>,
}
impl Env {
    fn new(name: &str) -> Self {
        let lock = super::TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        role::clear_served_dispatch_cache();
        role::pin::clear_in_memory_pins();
        role::good::clear_good_history_memory();
        let root = prefrontal_test_support::scratch_root()
            .join("persona-pin-review")
            .join(name);
        let project = root.join("project");
        let home = root.join("home");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        let old_home = std::env::var_os("HOME");
        std::env::set_var("HOME", &home);
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                &format!("plane-two-{name}"),
                root.join("store.db").to_string_lossy().to_string(),
            ))
            .unwrap(),
        );
        store
            .seed_board_agent_for_tests(
                "test-operator",
                &RoomIdentity::new("opencode", "operator"),
                prefrontal_core_store::agent_registry::AgentRole::Head,
            )
            .unwrap();
        super::seed_pin_campaign(&root.join("store.db"), "ct_direct", "operator");
        Self {
            _lock: lock,
            root,
            project,
            old_home,
            store,
        }
    }
    fn sql(&self, sql: &str) {
        rusqlite::Connection::open(self.root.join("store.db"))
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }
    fn agent(&self, id: &str, role: &str, workspace: Option<&str>) {
        self.sql(&format!("INSERT INTO agent(agent_id,name,tag,role,project_id,workspace_id,created_at_ms,updated_at_ms) VALUES ('{id}','{id}','{id}','{role}','project-one',{},1,1)", workspace.map(|w|format!("'{w}'")).unwrap_or("NULL".into())));
        self.sql(&format!("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('test-machine','remote','never_paired'); UPDATE agent SET residence_machine_id='test-machine',residence_harness='opencode',residence_epoch=1,residence_state='live',residence_address_json='{{\"server\":\"localhost\",\"session\":\"{id}-session\",\"version\":1}}' WHERE agent_id='{id}';"));
    }
    fn dispatch_as(&self, op: &str, params: Value, actor: &str) -> Value {
        dispatch_with_project(
            op,
            params,
            Some(AuthenticatedActor {
                session_id: actor.into(),
                person: actor == "operator",
            }),
            &self.store,
            Some(&self.project),
            Some(&persona::ToolCatalog::default()),
        )
    }
    fn dispatch(&self, op: &str, params: Value) -> Value {
        self.dispatch_as(op, params, "operator")
    }
    fn serve(&self, role: &str, unit: &str) -> Value {
        self.dispatch(OP_MATERIAL, request(role, unit))
    }
}
impl Drop for Env {
    fn drop(&mut self) {
        if let Some(h) = &self.old_home {
            std::env::set_var("HOME", h)
        } else {
            std::env::remove_var("HOME")
        };
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn source(body: &str, family: &str) -> String {
    super::standard_role_persona_md("mason", body)
        .replace("model_family: any", &format!("model_family: {family}"))
}

fn context(role: &str) -> Value {
    json!({"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":role},"model":{"provider":"openai","id":"gpt-5","family":"gpt-5","variant":"default"},"harness":{"id":"opencode","capabilities":{"steer_native":false,"enqueue_native":false}},"tools":{},"mcp":{},"demand":{"iq":100,"eq":90},"config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":true},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"UTC","locale":"en-US"}})
}
fn request(role: &str, unit: &str) -> Value {
    json!({"context_version":"persona-context/v2","kind":"role","target":role,"context":context(role),"correlation":{"invocation_id":unit}})
}

#[test]
fn review_last_good_rechecks_allowlist() {
    use persona::context::{ContextTargetKind, PersonaContext, PERSONA_CONTEXT_V1};
    use persona::role::good::history::{walk_good_history_and_render_admitted, HistoryWalkError};
    use prefrontal_core::store::role_good_revision::RoleGoodRevisionStore;

    let e = Env::new("last-good-allowlist");
    let revisions = TestRoleRevisions::default();
    revisions.set("mason", &source("GPT_ONLY", "gpt-5"));
    assert_mason_material(&e.serve("mason", "call:good"), "GPT_ONLY");
    revisions.set("mason", &source("CURRENT_GPT_ONLY", "gpt-5"));
    let mut other_family = context("mason");
    other_family["model"]["family"] = json!("claude");
    let other_family = PersonaContext::parse(&other_family, ContextTargetKind::Role).unwrap();
    let inputs = role::RoleRootInputs::from_environment(Some(&e.project));
    let scope = role::derive_resolution_scope(&inputs);
    assert_eq!(
        e.store
            .list_role_good_revisions("mason", &scope)
            .unwrap()
            .len(),
        1
    );
    let result = walk_good_history_and_render_admitted(
        Some(&e.store),
        &inputs,
        "mason",
        &scope,
        &other_family,
        PERSONA_CONTEXT_V1,
        None,
    );
    assert!(
        matches!(result, Err(HistoryWalkError::Resolution(None))),
        "a disallowed family must not receive retained bytes: {result:?}"
    );
}

#[test]
fn review_campaign_material_retains_rebinding_inputs() {
    let e = Env::new("campaign-inputs");
    let r = e.serve("athena.panel_member", "campaign:ct_direct");
    assert!(r.get("error").is_none(), "{r}");
    let pin = e
        .store
        .get_campaign_role_pin("ct_direct", "athena.panel_member")
        .unwrap()
        .unwrap();
    println!(
        "campaign retained inputs context={:?} capture={:?}",
        pin.context_json, pin.source_capture_json
    );
    e.sql("UPDATE campaign_role_pin SET contract_hash='previous-decoder' WHERE campaign_id='ct_direct'");
    role::clear_served_dispatch_cache();
    let r = e.serve("athena.panel_member", "campaign:ct_direct");
    println!("new campaign after decoder change={r}");
    assert!(
        r.get("bytes_utf8").is_some(),
        "new consult campaign pins must re-render under a decoder change"
    );
}

#[test]
fn campaign_resume_bypasses_disk_capture_and_serves_current_role() {
    let e = Env::new("disk-pin-upgrade");
    let role_id = "athena.panel_member";
    let current = e.serve(role_id, "campaign:ct_direct");
    let record = e
        .store
        .get_campaign_role_pin("ct_direct", role_id)
        .unwrap()
        .unwrap();
    assert_eq!(current["bytes_utf8"], record.bytes_utf8);
    assert_eq!(
        e.serve(role_id, "campaign:ct_direct")["bytes_utf8"],
        current["bytes_utf8"]
    );

    let campaign_id = "ct_disk";
    super::seed_pin_campaign(&e.root.join("store.db"), campaign_id, "operator");
    let mut retired = record;
    retired.campaign_id = campaign_id.into();
    retired.source_revision_hash = "retired-disk-revision".into();
    retired.top_tier = "global".into();
    let mut capture: Value =
        serde_json::from_str(retired.source_capture_json.as_deref().unwrap()).unwrap();
    let mut disk = capture["layers"][0].clone();
    disk["tier"] = json!("global");
    disk["origin"] = json!("global");
    disk["root_type"] = json!("filesystem");
    disk["root_path"] = json!("/legacy/roles/athena.panel_member");
    capture["layers"].as_array_mut().unwrap().push(disk);
    retired.source_capture_json = Some(capture.to_string());
    retired.bytes_utf8 = "RETIRED DISK PROMPT".into();
    retired.rendered_digest = persona::revision::sha256_hex_bytes(retired.bytes_utf8.as_bytes());
    e.store.persist_campaign_role_pin(&retired).unwrap();

    assert!(
        super::resume_campaign_pin(&*e.store, campaign_id, role_id, &super::tool_catalog())
            .unwrap()
            .is_none()
    );
    let current_after_upgrade = e.serve(role_id, "campaign:ct_disk");
    assert_eq!(
        current_after_upgrade["bytes_utf8"], current["bytes_utf8"],
        "{current_after_upgrade}"
    );
    assert_eq!(
        current_after_upgrade["source_revision_hash"],
        current["source_revision_hash"]
    );
    assert_eq!(
        e.store
            .get_campaign_role_pin(campaign_id, role_id)
            .unwrap()
            .unwrap(),
        retired
    );
}

#[test]
fn review_concurrent_first_spawn_has_one_winning_material() {
    let e = Env::new("concurrent-spawn");
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let responses = std::thread::scope(|scope| {
        let jobs = (0..8)
            .map(|n| {
                let b = barrier.clone();
                let e = &e;
                scope.spawn(move || {
                    let revisions = TestRoleRevisions::default();
                    revisions.set(
                        "mason",
                        &source(
                            "{{ model.id }}{% for i in range(2000) %}X{% endfor %}",
                            "gpt-5",
                        ),
                    );
                    let mut q = request("mason", "unused");
                    q["context"]["model"]["id"] = json!(format!("model-{n}"));
                    q["correlation"] =
                        json!({"session_id":"concurrent-session","turn_id":format!("turn-{n}")});
                    b.wait();
                    e.dispatch(OP_MATERIAL, q)
                })
            })
            .collect::<Vec<_>>();
        jobs.into_iter()
            .map(|j| j.join().unwrap())
            .collect::<Vec<_>>()
    });
    for r in &responses {
        assert!(r.get("bytes_utf8").is_some(), "{r}");
    }
    let hashes = responses
        .iter()
        .map(|r| r["material_hash"].as_str().unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    println!("first-spawn distinct material hashes={}", hashes.len());
    assert_eq!(
        hashes.len(),
        1,
        "concurrent first calls must converge on the same dispatch-unit winner"
    );
    let captured = role::pin::get_spawn_context("concurrent-session").unwrap();
    let winner = role::pin::get_spawn_pin("concurrent-session", "mason").unwrap();
    assert_eq!(captured.context_hash(), winner.context_hash);
    assert!(winner.bytes_utf8.starts_with(&captured.model.id));
    for response in &responses {
        assert_eq!(response["context_hash"], winner.context_hash);
        assert_eq!(response["bytes_utf8"], winner.bytes_utf8);
    }
}

#[tokio::test]
async fn review_follow_up_same_session_keeps_material_after_terminal_cleanup() {
    use prefrontal_core::manager::{
        store::{ManagerTaskStore, TaskCasOutcome},
        task_record::{FinalizationIntentSpec, RecordTaskInput},
    };
    let e = Env::new("follow-up");
    let revisions = TestRoleRevisions::default();
    revisions.set("mason", &source("ORIGINAL", "gpt-5"));
    let mut q = request("mason", "unused");
    q["correlation"] = json!({"session_id":"follow-session","turn_id":"one"});
    let first = e.dispatch(OP_MATERIAL, q.clone());
    assert_mason_material(&first, "ORIGINAL");
    let row = e
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_follow_review".into(),
                agent: Some("mason".into()),
                status_snapshot: "completed".into(),
                task_state: Some("completed".into()),
                owner_provider_id: Some("owner".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    e.store
        .set_task_session("bg_follow_review", "follow-session", row.row_version, 2)
        .unwrap();
    e.sql("UPDATE manager_task SET task_state='completing', status_snapshot='running', completed_at=NULL WHERE background_task_id='bg_follow_review'");
    e.store
        .snapshot_result(
            &prefrontal_core::manager::task_record::SnapshotTaskResultInput {
                background_task_id: "bg_follow_review".into(),
                result_text: Some("completed result".into()),
                snapshotted_at: 10,
                source_session_id: "follow-session".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let runtime = Arc::new(
        prefrontal_core_module::manager_runtime::ManagerRuntime::new_for_tests(
            Arc::clone(&e.store),
            e.root.join("connection.json"),
            e.root.join("store.db"),
            e.project.clone(),
        ),
    );
    assert_eq!(runtime.run_completing_recovery_on_boot().await, 1);
    assert_eq!(
        e.store
            .get_task("bg_follow_review")
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("completed")
    );
    let row = e.store.get_task("bg_follow_review").unwrap().unwrap();
    let intent = FinalizationIntentSpec {
        effect_id: "follow-up-review".into(),
        effect_type: "prompt_session".into(),
        target_session: Some("follow-session".into()),
        owner_provider: "owner".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        next_reconcile_at: 3,
        reconcile_deadline: None,
    };
    let outcome = e
        .store
        .claim_follow_up("bg_follow_review", row.row_version, &intent, 3)
        .unwrap();
    assert!(matches!(outcome, TaskCasOutcome::Applied { .. }));
    assert_eq!(
        e.store
            .get_task("bg_follow_review")
            .unwrap()
            .unwrap()
            .session_id
            .as_deref(),
        Some("follow-session")
    );
    revisions.set("mason", &source("EDITED", "gpt-5"));
    q["correlation"]["turn_id"] = json!("two");
    let second = e.dispatch(OP_MATERIAL, q);
    println!(
        "same-session after terminal cleanup and real follow-up CAS: {} -> {}",
        first["bytes_utf8"], second["bytes_utf8"]
    );
    assert_eq!(
        second["bytes_utf8"], first["bytes_utf8"],
        "task completion is not the end of a resumable session's material lifetime"
    );
}

#[test]
fn campaign_resume_accepts_caller_and_dispatch_descendants_but_not_foreign_routes() {
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    let e = Env::new("campaign-owner-controls");
    let first = e.serve("athena.panel_member", "campaign:ct_direct");
    assert!(first.get("bytes_utf8").is_some(), "{first}");
    assert_eq!(
        e.serve("athena.panel_member", "campaign:ct_direct")["material_hash"],
        first["material_hash"]
    );
    for (task, session, parent) in [
        ("dispatch-task", "dispatch-session", "operator"),
        ("child-task", "child-session", "dispatch-session"),
        ("unrelated-task", "unrelated-session", "operator"),
    ] {
        let row = e
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task.into(),
                    parent_session_id: Some(parent.into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        e.store
            .set_task_session(task, session, row.row_version, 2)
            .unwrap();
    }
    e.sql("INSERT INTO work_dispatch_intent(intent_id,item_id,campaign_id,bg_task_id,launch_payload_json,launch_payload_hash,state,created_at) VALUES ('pin-dispatch','pin-item','ct_direct','dispatch-task','{}','hash','launched',1)");
    for session in ["dispatch-session", "child-session"] {
        role::clear_served_dispatch_cache();
        let replay = e.dispatch_as(
            OP_MATERIAL,
            request("athena.panel_member", "campaign:ct_direct"),
            session,
        );
        assert_eq!(replay["material_hash"], first["material_hash"], "{replay}");
    }
    e.agent("foreign", "head", None);
    for session in ["foreign-session", "unrelated-session"] {
        let refusal = e.dispatch_as(
            OP_MATERIAL,
            request("athena.panel_member", "campaign:ct_direct"),
            session,
        );
        assert!(refusal.get("bytes_utf8").is_none());
        assert_eq!(
            refusal["error"]["code"],
            persona::wire::codes::PERSONA_ROLE_PIN_FORBIDDEN
        );
    }
}

#[test]
fn last_good_skips_disallowed_newer_revision_and_uses_admissible_older_capture() {
    let e = Env::new("last-good-skip");
    let revisions = TestRoleRevisions::default();
    revisions.set("mason", &source("CLAUDE_ONLY", "claude"));
    let mut allowed = request("mason", "call:older-claude");
    allowed["context"]["model"]["family"] = json!("claude");
    assert_mason_material(&e.dispatch(OP_MATERIAL, allowed), "CLAUDE_ONLY");
    std::thread::sleep(std::time::Duration::from_millis(2));
    revisions.set("mason", &source("GPT_ONLY", "gpt-5"));
    assert_mason_material(&e.serve("mason", "call:newer-gpt"), "GPT_ONLY");
    revisions.set("mason", "---\ninvalid_key: true\n---\nBAD");
    let mut fresh = request("mason", "call:skip-to-older");
    fresh["context"]["model"]["family"] = json!("claude");
    assert_mason_material(&e.dispatch(OP_MATERIAL, fresh), "CLAUDE_ONLY");
}

#[tokio::test]
async fn discarded_session_releases_material_and_captured_context() {
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    let e = Env::new("finalized-pin");
    let revisions = TestRoleRevisions::default();
    revisions.set("mason", &source("ORIGINAL", "gpt-5"));
    let mut q = request("mason", "unused");
    q["correlation"] = json!({"session_id":"retired-session","turn_id":"one"});
    assert_mason_material(&e.dispatch(OP_MATERIAL, q), "ORIGINAL");
    let row = e
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "retired-task".into(),
                status_snapshot: "completed".into(),
                task_state: Some("completed".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    e.store
        .set_task_session("retired-task", "retired-session", row.row_version, 2)
        .unwrap();
    let runtime = Arc::new(
        prefrontal_core_module::manager_runtime::ManagerRuntime::new_for_tests(
            Arc::clone(&e.store),
            e.root.join("connection.json"),
            e.root.join("store.db"),
            e.project.clone(),
        ),
    );
    assert_eq!(
        runtime
            .dispatch(
                "manager.discard",
                json!({"backgroundTaskId":"retired-task"})
            )
            .await
            .unwrap()["ok"],
        true
    );
    assert!(role::pin::get_spawn_pin("retired-session", "mason").is_none());
    assert!(role::pin::get_spawn_context("retired-session").is_none());
    assert!(role::get_served_dispatch_material("session:retired-session", "mason").is_none());
}
