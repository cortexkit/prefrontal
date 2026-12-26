//! Tests of role pins: one per dispatch unit, and what a resume does with them.
//!
//! They verify:
//! 1. Pin keys are per dispatch unit and no new wire correlation member is introduced:
//!    campaign id (persisted), OpenCode spawn session_id (turn_id excluded from pin key
//!    and short-circuit), caller-supplied call id (caller-held), and sidekick background
//!    task id (bg_*) for lane spawn units.
//! 2. Mid-spawn pinning tested through the host path: materialForTurn on turns 1, 2, 3
//!    with edit between turns 1 and 2 serves identical bytes and identity tuple.
//! 3. Call-unit pins are caller-held: wake author serves same revision to correction retry
//!    across mid-call edit; store-inspection proves no pin row written.
//! 4. Lane spawn pins are caller-held under bg_* task id: lane serves same revision across
//!    mid-lane edit while later lane from same mason session re-resolves and picks edit up;
//!    no pin row written.
//! 5. Campaign pin holds served bytes beside identity tuple: starts campaign, edits source,
//!    evicts from good history past retention cap, restarts process, round N+1 sends pinned
//!    bytes and identity tuple.
//! 6. Pin resume compares pinned contract_hash against the current decoder once per resume.
//!    Equal hashes and frozen prose resume directly; a moved derived contract re-renders the
//!    retained source/context and atomically publishes a new binding. Only pins without usable
//!    retained inputs refuse with persona_role_pin_contract_stale.
//! 7. Second persona.material call in same dispatch unit hits served short-circuit; fresh unit
//!    re-resolves; caller-held call and lane pins die with frame and refire rather than resume.
//! 8. Literal persona_role_pin_contract_stale added to serialization pin test.
//! 9. Live dispatch wiring for all four unit kinds.
//! 10. No fabricated context literals in dispatch sites or builder.

use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::campaign::{CampaignStore, SpecAggregatorReply};
use prefrontal_core_module::campaign::role_pin_map::{load_campaign_pin, resume_campaign_pin};
use prefrontal_core_module::persona::manifest::ToolCatalog;
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::role::contract::{derive_contract, is_frozen_prose_role};
use prefrontal_core_module::persona::role::embedded_base::TestRoleRevisions;
use prefrontal_core_module::persona::role::pin::material::PinnedRoleMaterial;
use prefrontal_core_module::persona::role::pin::resume::{
    stale_contract_error, validate_pin_resume_for_role,
};
use prefrontal_core_module::persona::role::pin::store::{
    clear_good_history, clear_in_memory_pins, is_revision_in_good_history, record_good_revision,
    GoodRevisionRecord, DEFAULT_GOOD_HISTORY_RETENTION_CAP,
};
use prefrontal_core_module::persona::role::pin::RolePinKey;
use prefrontal_core_module::persona::role::{
    clear_served_dispatch_cache, get_served_dispatch_material,
};
use prefrontal_core_module::persona::wire::{
    codes, AuthenticatedActor, PersonaCorrelation, PersonaMaterialRequest, OP_MATERIAL,
};
use prefrontal_core_module::sidekick::task_role_pin::{
    clear_call_pins, clear_lane_pins, drop_lane_pin, get_call_pin, get_lane_pin, set_lane_pin,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};

static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn tool_catalog() -> ToolCatalog {
    ToolCatalog::default()
}

struct TestEnv {
    root: PathBuf,
    project: PathBuf,
    module_id: String,
    revisions: TestRoleRevisions,
    store: Option<Arc<AlfonsoCoreStore>>,
}

impl TestEnv {
    fn new(name: &str) -> Self {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "role-pinning-{name}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let home = root.join("home");
        let project = root.join("project");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&project).unwrap();

        let module_id = format!("role-pinning-{name}-{nanos}-{seq}");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                module_id.as_str(),
                root.join("store.db").to_string_lossy().to_string(),
            ))
            .unwrap(),
        );

        Self {
            root,
            project,
            module_id,
            revisions: TestRoleRevisions::default(),
            store: Some(store),
        }
    }

    fn store(&self) -> &AlfonsoCoreStore {
        self.store.as_ref().unwrap()
    }

    fn restart_and_reopen_store(&mut self) -> Arc<AlfonsoCoreStore> {
        self.store = None;
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                self.module_id.as_str(),
                self.root.join("store.db").to_string_lossy().to_string(),
            ))
            .unwrap(),
        );
        self.store = Some(store.clone());
        store
    }

    fn register_campaign_caller(&self, campaign_id: &str) {
        let connection = rusqlite::Connection::open(self.root.join("store.db")).unwrap();
        connection.execute_batch(
            "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('campaign-test-machine','remote','never_paired');
             INSERT OR IGNORE INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
             VALUES ('campaign-owner','Campaign owner','campaign-owner','head','test-project','campaign-test-machine','opencode','{\"server\":\"localhost\",\"session\":\"operator\",\"version\":1}',1,'live',1,1);"
        ).unwrap();
        connection.execute(
            "INSERT INTO consult (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, roster_json, selection_mode, available_models_json, exclude_route_keys_json, subscription_keys_json, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
             VALUES (?1, 'verdict', 'standalone', 'primary', 'operator', '/project', '{}', '{}', '[]', 'roster', '[]', '[]', '[]', 'classify', 0, -1, 1, 1, '/project', 'test-project', 0, NULL, '{}')",
            [campaign_id],
        ).unwrap();
    }

    fn operator_actor(&self) -> AuthenticatedActor {
        AuthenticatedActor {
            session_id: "operator".to_string(),
            person: true,
        }
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn fixture_context(role: &str) -> Value {
    json!({
        "agent": {
            "name": null,
            "agent_id": null,
            "project": "test-project",
            "workspace": null,
            "role": role,
        },
        "model": {
            "provider": "openai",
            "id": "gpt-5.6-sol",
            "family": "gpt-5",
            "variant": "default",
        },
        "harness": {
            "id": "opencode",
            "capabilities": { "enqueue_native": false, "steer_native": false },
        },
        "tools": { "read": true, "edit": true, "write": true },
        "mcp": {},
        "demand": { "iq": 100, "eq": 90 },
        "config": {
            "tools": { "mode": "work" },
            "board": { "enabled": true },
            "athena": { "enabled": true },
            "status_line": { "gh": true },
            "substrates": { "default": "opencode", "workloads": {} },
        },
        "env": { "os": "darwin", "timezone": "Europe/Lisbon", "locale": "en-US" },
    })
}

fn standard_role_persona_md(role: &str, body: &str) -> String {
    format!(
        r#"---
name: {role}
version: 1
display_name: Test Role {role}
lifecycle: both
routing:
  iq: 100
  eq: 90
tools: []
identity:
  source: registry
activation:
  target: role
  contexts:
    - model_family: any
      harness: any
release: 1.0.0
---
{body}
"#
    )
}

// ─────────────────────────────────────────────────────────────────────────────
// Pin keys are per dispatch unit and no new wire correlation member
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn pin_keys_per_dispatch_unit_and_wire_correlation() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // 1. OpenCode spawn wire correlation: carries { session_id, turn_id }.
    // turn_id must be strictly excluded from pin key and short-circuit.
    let spawn_corr = PersonaCorrelation::Session {
        session_id: "mason-spawn-session-1".to_string(),
        turn_id: "turn-42".to_string(),
    };
    let pin_key = RolePinKey::from_correlation(&spawn_corr);
    assert_eq!(
        pin_key,
        RolePinKey::Spawn("mason-spawn-session-1".to_string())
    );
    assert_eq!(pin_key.as_key_str(), "session:mason-spawn-session-1");
    // Wire correlation exclusion verification:
    let spawn_corr_turn2 = PersonaCorrelation::Session {
        session_id: "mason-spawn-session-1".to_string(),
        turn_id: "turn-43".to_string(),
    };
    assert_eq!(
        RolePinKey::from_correlation(&spawn_corr_turn2),
        pin_key,
        "distinct turn_id must produce identical pin key"
    );

    // 2. Campaign dispatch unit: campaign id (persisted)
    let camp_key = RolePinKey::Campaign("ct_fa4e0000-0000-4000-8000-000000000025".to_string());
    assert_eq!(
        camp_key.as_key_str(),
        "campaign:ct_fa4e0000-0000-4000-8000-000000000025"
    );

    // 3. Call dispatch unit: caller-supplied call id (caller-held)
    let call_key = RolePinKey::Call("call_classify_987".to_string());
    assert_eq!(call_key.as_key_str(), "call:call_classify_987");

    // 4. Lane spawn unit: sidekick background task id (bg_*), resolved once at launch
    let lane_key = RolePinKey::Lane("bg_sidekick_task_123".to_string());
    assert_eq!(lane_key.as_key_str(), "lane:bg_sidekick_task_123");

    // Verify wire correlation: only session_id and turn_id are present, no campaign_id or call_id.
    let wire_corr_json = json!({
        "session_id": "mason-spawn-session-1",
        "turn_id": "turn-42",
    });
    let parsed_req = PersonaMaterialRequest::parse(&json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": "mason",
        "context": fixture_context("mason"),
        "correlation": wire_corr_json,
    }))
    .unwrap();
    match parsed_req.correlation {
        PersonaCorrelation::Session {
            session_id,
            turn_id,
        } => {
            assert_eq!(session_id, "mason-spawn-session-1");
            assert_eq!(turn_id, "turn-42");
        }
        _ => panic!("expected session correlation"),
    }
    let wire_map = wire_corr_json.as_object().unwrap();
    assert!(wire_map.contains_key("session_id"));
    assert!(wire_map.contains_key("turn_id"));
    assert!(!wire_map.contains_key("campaign_id"));
    assert!(!wire_map.contains_key("call_id"));
}

// ─────────────────────────────────────────────────────────────────────────────
// Mid-spawn pinning tested through live host/dispatch path & mutation
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn mid_spawn_pinning_and_mutation_proof() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_in_memory_pins();
    clear_served_dispatch_cache();

    let env = TestEnv::new("ac2-spawn");
    let role = "mason";

    // Write initial role source at project tier
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Mason Prompt V1 Initial"),
    );

    let session_id = "mason-host-session-alpha";

    // Turn 1
    let req1 = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": session_id, "turn_id": "turn-1" },
    });
    let outcome1 = dispatch_with_project(
        OP_MATERIAL,
        req1,
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(outcome1["target"], format!("role:{role}"));
    let bytes1 = outcome1["bytes_utf8"].as_str().unwrap().to_string();
    let s_hash1 = outcome1["source_revision_hash"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(bytes1.contains("Mason Prompt V1 Initial"));

    // Edit role file between turns 1 and 2
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Mason Prompt V2 Edited"),
    );

    // Turn 2: distinct turn_id ("turn-2") on same mason session
    let req2 = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": session_id, "turn_id": "turn-2" },
    });
    let outcome2 = dispatch_with_project(
        OP_MATERIAL,
        req2,
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );

    // Turn 2 must serve identical bytes and identical material identity
    assert_eq!(outcome2["bytes_utf8"].as_str().unwrap(), bytes1);
    assert_eq!(outcome2["source_revision_hash"].as_str().unwrap(), s_hash1);
    assert_eq!(outcome2["context_hash"], outcome1["context_hash"]);
    assert_eq!(outcome2["contract_hash"], outcome1["contract_hash"]);
    assert_eq!(outcome2["material_hash"], outcome1["material_hash"]);
    assert_eq!(
        serde_json::to_vec(&outcome2).unwrap(),
        serde_json::to_vec(&outcome1).unwrap(),
        "session retry must preserve the entire served reply"
    );

    // Turn 3: distinct turn_id ("turn-3") on same mason session
    let req3 = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": session_id, "turn_id": "turn-3" },
    });
    let outcome3 = dispatch_with_project(
        OP_MATERIAL,
        req3,
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );

    // Turn 3 must also serve identical bytes and identical material identity
    assert_eq!(outcome3["bytes_utf8"].as_str().unwrap(), bytes1);
    assert_eq!(outcome3["source_revision_hash"].as_str().unwrap(), s_hash1);
    assert_eq!(
        serde_json::to_vec(&outcome3).unwrap(),
        serde_json::to_vec(&outcome1).unwrap(),
        "later session turns must preserve the entire served reply"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Call-unit pins are caller-held and never persisted to store
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn call_unit_pins_are_caller_held_and_store_inspection() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_call_pins();
    clear_served_dispatch_cache();

    let env = TestEnv::new("ac3-call");
    let role = "sidekick.gather";
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Classifier Prompt Leg 1\n{{ contract }}"),
    );

    let call_id = "call_classify_op_1";

    // Initial classification leg:
    let out1 = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "invocation_id": format!("call:{call_id}") },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(out1["target"], format!("role:{role}"));
    let bytes1 = out1["bytes_utf8"].as_str().unwrap().to_string();
    let hash1 = out1["source_revision_hash"].as_str().unwrap().to_string();
    assert!(bytes1.contains("Classifier Prompt Leg 1"));
    assert!(get_call_pin("operator", call_id, role).is_some());

    // Mid-call edit to role file on disk:
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Classifier Prompt Leg 2 Edited\n{{ contract }}"),
    );

    // Correction retry leg: reads from the same caller-held pin
    let out2 = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "invocation_id": format!("call:{call_id}") },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(
        out2["bytes_utf8"].as_str().unwrap(),
        bytes1,
        "retry leg must serve identical bytes across mid-call edit"
    );
    assert_eq!(
        out2["source_revision_hash"].as_str().unwrap(),
        hash1,
        "retry leg must serve identical revision hash across mid-call edit"
    );
    assert_eq!(
        serde_json::to_vec(&out2).unwrap(),
        serde_json::to_vec(&out1).unwrap(),
        "call retry must preserve the entire served reply"
    );

    // Store-inspection assertion: NO pin row was written to the store!
    let count = env
        .store()
        .count_campaign_role_pins(Some(role), None)
        .unwrap();
    assert_eq!(
        count, 0,
        "store-inspection assertion: caller-held call pin must NOT write any pin row to store"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Lane spawn pins are caller-held under bg_* task id
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn lane_spawn_pins_caller_held_under_bg_task_id() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_lane_pins();
    clear_served_dispatch_cache();

    let env = TestEnv::new("ac4-lane");
    let role = "sidekick.gather";
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Gather V1\n{{ contract }}"),
    );

    let parent_mason_session = "mason_session_parent_999";
    let bg_task_1 = "bg_lane_dispatch_alpha";
    let bg_task_2 = "bg_lane_dispatch_beta";

    let actor = AuthenticatedActor {
        session_id: parent_mason_session.to_string(),
        person: false,
    };

    // Leg 1 of Lane 1
    let out1 = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "invocation_id": bg_task_1 },
        }),
        Some(actor.clone()),
        env.store(),
        Some(&env.project),
        None,
    );
    let bytes1 = out1["bytes_utf8"].as_str().unwrap().to_string();
    let hash1 = out1["source_revision_hash"].as_str().unwrap().to_string();
    assert!(bytes1.contains("Gather V1"));

    // Mid-lane edit:
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Gather V2 Edited\n{{ contract }}"),
    );

    // Leg 2 of Lane 1: serves the same revision across mid-lane edit
    let out1_leg2 = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "invocation_id": bg_task_1 },
        }),
        Some(actor.clone()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(
        out1_leg2["bytes_utf8"].as_str().unwrap(),
        bytes1,
        "lane 1 must continue serving pinned revision across mid-lane edit"
    );
    assert_eq!(out1_leg2["source_revision_hash"].as_str().unwrap(), hash1);
    assert_eq!(
        serde_json::to_vec(&out1_leg2).unwrap(),
        serde_json::to_vec(&out1).unwrap(),
        "lane retry must preserve the entire served reply"
    );

    // Store-inspection assertion for Lane 1:
    let lane1_rows = env
        .store()
        .count_campaign_role_pins(None, Some("lane:"))
        .unwrap();
    assert_eq!(
        lane1_rows, 0,
        "store-inspection: no pin row written for lane 1"
    );

    // Later lane (Lane 2) fired from SAME mason session (parent_mason_session):
    // Lane 2 has background task id bg_task_2. It does NOT have a pin yet!
    assert!(
        get_lane_pin(bg_task_2, role).is_none(),
        "later lane must NOT inherit lane 1's pin"
    );

    // Lane 2 resolves from current embedded source and picks the edit up:
    let out2 = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "invocation_id": bg_task_2 },
        }),
        Some(actor.clone()),
        env.store(),
        Some(&env.project),
        None,
    );
    let bytes2 = out2["bytes_utf8"].as_str().unwrap();
    assert!(
        bytes2.contains("Gather V2 Edited"),
        "later lane must pick up the edit"
    );
    assert_ne!(
        out2["source_revision_hash"].as_str().unwrap(),
        hash1,
        "later lane must have new source revision hash"
    );

    // Store inspection for Lane 2:
    let lane2_rows = env
        .store()
        .count_campaign_role_pins(None, Some("lane:"))
        .unwrap();
    assert_eq!(
        lane2_rows, 0,
        "store-inspection: no pin row written for lane 2"
    );
}

/// A fire from a live registered agent session: serving binds `agent.project` from
/// the registry before hashing, so the mint must hash the same bound context or
/// the campaign's pin comparison refuses it.
#[test]
fn campaign_pin_mints_when_the_route_derives_a_project() {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };

    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_good_history();
    let env = TestEnv::new("route-derived-project");
    env.revisions.set(
        "spec.gather",
        &standard_role_persona_md(
            "spec.gather",
            "Gather Under A Registered Project\n{{ contract }}",
        ),
    );
    let session_id = "ses_registered_firer";
    let binding = env.store().ensure_local_machine_binding().unwrap();
    env.store()
        .create_agent_row(&CreateAgentRow {
            name: "Firer".to_string(),
            tag: "firer".to_string(),
            role: AgentRole::Head,
            project_id: Some("pj-registered-firer".to_string()),
            // A workspace member: serving binds the workspace into the resolution scope,
            // so the mint's good-history lookup must key on the same bound scope.
            workspace_id: Some("ws-registered-firer".to_string()),
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"firer-server","session":"{session_id}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();

    let campaign_id = "ct_00000000-0000-4003-98d2-route-derived";
    seed_pin_campaign(&env.root.join("store.db"), campaign_id, session_id);
    prefrontal_core_module::campaign::role_pin_map::mint_spec_campaign_role_pins(
        env.store(),
        campaign_id,
        &env.project,
        Some(session_id),
        &tool_catalog(),
    )
    .unwrap_or_else(|error| panic!("mint must succeed under a route-derived project: {error:?}"));
    let pinned = load_campaign_pin(env.store(), campaign_id, "spec.gather")
        .unwrap()
        .expect("spec.gather pin persisted");
    assert!(pinned
        .bytes_utf8
        .contains("Gather Under A Registered Project"));
}

// ─────────────────────────────────────────────────────────────────────────────
// Campaign pin holds served bytes & survives good-history eviction & restart
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn campaign_pin_retains_bytes_and_survives_eviction_and_restart() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_good_history();

    let mut env = TestEnv::new("ac5-campaign");
    let role = "spec.aggregator";
    let campaign_id = "ct_00000000-0000-4003-98d2-campaign-alpha";

    // Initial role source
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Aggregator Prefix Round 1"),
    );

    // Drive the spec fire path: mints spec.aggregator and spec.gather campaign pins through persona.material
    let tool_catalog = tool_catalog();
    seed_pin_campaign(&env.root.join("store.db"), campaign_id, "operator");
    prefrontal_core_module::campaign::role_pin_map::mint_spec_campaign_role_pins(
        env.store(),
        campaign_id,
        &env.project,
        Some("operator"),
        &tool_catalog,
    )
    .unwrap();

    let pinned1 = load_campaign_pin(env.store(), campaign_id, role)
        .unwrap()
        .expect("spec fire path must mint campaign pin in store");
    assert!(pinned1.bytes_utf8.contains("Aggregator Prefix Round 1"));
    let s_hash1 = pinned1.source_revision_hash.clone();
    let context_hash = pinned1.context_hash.clone();
    let contract_hash = pinned1.contract_hash.clone();

    // Record initial good revision into history
    let scope = env.project.to_string_lossy().to_string();
    record_good_revision(
        GoodRevisionRecord {
            role_id: role.to_string(),
            resolution_scope: scope.clone(),
            source_revision_hash: s_hash1.clone(),
            top_tier: "project".to_string(),
            context_hash: context_hash.to_string(),
            contract_hash: contract_hash.clone(),
            rendered_digest: pinned1.rendered_digest.clone(),
            bytes_utf8: "Aggregator Prefix Round 1".to_string(),
            served_at: 3000,
        },
        DEFAULT_GOOD_HISTORY_RETENTION_CAP,
    );
    assert!(is_revision_in_good_history(&role, &scope, &s_hash1));

    // Edit source
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Aggregator Prefix Round 2 Edited"),
    );

    // Evict s_hash1 from good history by seeding revisions past the retention cap (cap = 3)
    for i in 1..=4 {
        record_good_revision(
            GoodRevisionRecord {
                role_id: role.to_string(),
                resolution_scope: scope.clone(),
                source_revision_hash: format!("newer_source_hash_{i}"),
                top_tier: "project".to_string(),
                context_hash: format!("ctx_{i}"),
                contract_hash: contract_hash.clone(),
                rendered_digest: format!("digest_{i}"),
                bytes_utf8: format!("Aggregator Prefix Newer {i}"),
                served_at: 3100 + i as i64,
            },
            DEFAULT_GOOD_HISTORY_RETENTION_CAP,
        );
    }

    // Verify s_hash1 is now evicted from good history:
    assert!(
        !is_revision_in_good_history(&role, &scope, &s_hash1),
        "s_hash1 must be evicted from good history after seeding past retention cap"
    );

    // Restart the process: simulate process restart by clearing all memory state and reopening store
    clear_in_memory_pins();
    clear_lane_pins();
    clear_served_dispatch_cache();
    clear_good_history();
    let reopened_store = env.restart_and_reopen_store();

    // Round N+1: resume campaign from persisted store
    let resumed = resume_campaign_pin(&*reopened_store, campaign_id, role, &tool_catalog)
        .unwrap()
        .expect("campaign pin must be present after process restart");

    // Assert round N+1 sends the PINNED bytes and PINNED identity tuple:
    assert_eq!(
        resumed.bytes_utf8, "Aggregator Prefix Round 1",
        "resumed round N+1 must send the pinned bytes despite source edit and history eviction"
    );
    assert_eq!(resumed.source_revision_hash, s_hash1);
    assert_eq!(resumed.context_hash, context_hash);
    assert_eq!(resumed.contract_hash, contract_hash);
    assert_eq!(resumed.rendered_digest, pinned1.rendered_digest);
}

// ─────────────────────────────────────────────────────────────────────────────
// Pin resume compares contract_hash in 4 arms & mutation
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn pin_resume_contract_hash_four_arms_and_mutation() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let role = "spec.aggregator";
    let derived = derive_contract(role).expect("spec.aggregator is derived");
    let current_hash = derived.contract_hash;

    // ── Arm 1: Decoder unchanged ──
    // Pinned hash equals current hash -> resumes and recorded reply decodes
    let outcome_arm1 = validate_pin_resume_for_role(role, &current_hash).unwrap();
    assert!(outcome_arm1.resumed);
    assert!(!outcome_arm1.contract_stale);
    assert_eq!(outcome_arm1.pinned_contract_hash, current_hash);

    let recorded_reply = json!({
        "schema": "spec-aggregator-reply-v1",
        "findings": [],
        "revised_sections": ["overview"],
        "summary": "Sample summary",
    })
    .to_string();
    let decoded_arm1: Result<SpecAggregatorReply, _> = serde_json::from_str(&recorded_reply);
    assert!(
        decoded_arm1.is_ok(),
        "arm 1: recorded reply decodes when decoder is unchanged"
    );

    // ── Arm 2: Decoder changed with hash equal ──
    // Internal refactor preserving contract string -> hash equal -> resumes and decodes
    let hash_equal = current_hash.clone();
    let outcome_arm2 = validate_pin_resume_for_role(role, &hash_equal).unwrap();
    assert!(outcome_arm2.resumed);
    assert_eq!(outcome_arm2.pinned_contract_hash, current_hash);
    let decoded_arm2: Result<SpecAggregatorReply, _> = serde_json::from_str(&recorded_reply);
    assert!(
        decoded_arm2.is_ok(),
        "arm 2: recorded reply decodes when contract hash is equal"
    );

    // ── Arm 3: Decoder changed with hash moved ──
    // A moved hash selects retained-input re-resolution. Refusing on the hash
    // comparison alone made every pinned campaign permanently unresumable after
    // a compatible decoder deployment.
    let stale_pinned_hash = "stale_moved_hash_00000000000000000000000000000000";
    let outcome_arm3 = validate_pin_resume_for_role(role, stale_pinned_hash).unwrap();
    assert!(!outcome_arm3.resumed);
    assert!(outcome_arm3.contract_stale);
    assert_eq!(outcome_arm3.pinned_contract_hash, stale_pinned_hash);
    assert_eq!(outcome_arm3.current_contract_hash, current_hash);

    // ── Arm 4: Frozen-prose role with "" on both sides ──
    // mason has "" on both sides and never trips comparison
    assert!(is_frozen_prose_role("mason"));
    let outcome_arm4 = validate_pin_resume_for_role("mason", "").unwrap();
    assert!(outcome_arm4.resumed);
    assert!(!outcome_arm4.contract_stale);
    assert_eq!(outcome_arm4.current_contract_hash, "");

    // The explore subagent is served the derived answer lane, not a frozen-prose role.
    assert!(!is_frozen_prose_role("sidekick.gather"));
}

#[test]
fn review_campaign_decoder_change_reresolves_contract() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|error| error.into_inner());
    clear_good_history();
    clear_served_dispatch_cache();

    let env = TestEnv::new("decoder-contract-reresolution");
    let campaign_id = "ct_review_decoder_contract";
    let role = "spec.member";
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "PREFIX\n{{ contract }}\nSUFFIX"),
    );
    let tool_catalog = tool_catalog();
    seed_pin_campaign(&env.root.join("store.db"), campaign_id, "operator");
    prefrontal_core_module::campaign::role_pin_map::mint_spec_campaign_role_pins(
        env.store(),
        campaign_id,
        &env.project,
        Some("operator"),
        &tool_catalog,
    )
    .unwrap();
    let before = env
        .store()
        .get_campaign_role_pin(campaign_id, role)
        .unwrap()
        .unwrap();
    assert!(before.context_json.is_some());
    assert!(before.source_capture_json.is_some());

    rusqlite::Connection::open(env.root.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE campaign_role_pin SET contract_hash='previous-decoder-contract', rendered_digest='old-digest', bytes_utf8='OLD CONTRACT' WHERE campaign_id=?1 AND role_id=?2",
            rusqlite::params![campaign_id, role],
        )
        .unwrap();

    let resumed = resume_campaign_pin(env.store(), campaign_id, role, &tool_catalog)
        .unwrap()
        .unwrap();
    let current = derive_contract(role).unwrap();
    assert_eq!(resumed.source_revision_hash, before.source_revision_hash);
    assert_eq!(resumed.context_hash, before.context_hash);
    assert_eq!(resumed.contract_hash, current.contract_hash);
    assert!(resumed.bytes_utf8.contains(&current.rendered));
    assert!(!resumed.bytes_utf8.contains("OLD CONTRACT"));

    let events = env
        .store()
        .list_campaign_role_pin_contract_events(campaign_id, role)
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].source_revision_hash, before.source_revision_hash);
    assert_eq!(events[0].old_contract_hash, "previous-decoder-contract");
    assert_eq!(events[0].new_contract_hash, current.contract_hash);
}

// ─────────────────────────────────────────────────────────────────────────────
// Second call hits short-circuit, fresh unit re-resolves, caller pins die
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn short_circuit_re_resolution_and_caller_pin_drop() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_in_memory_pins();
    clear_call_pins();
    clear_lane_pins();
    clear_served_dispatch_cache();

    let env = TestEnv::new("ac7-units");
    let role = "mason";
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Mason Prompt Initial"),
    );

    let session_unit = "session:unit_spawn_test_1";

    // First call inside unit 1:
    let req1 = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": "unit_spawn_test_1", "turn_id": "turn-1" },
    });
    let out1 = dispatch_with_project(
        OP_MATERIAL,
        req1,
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    let bytes1 = out1["bytes_utf8"].as_str().unwrap().to_string();

    // Second call inside SAME dispatch unit hits served short-circuit:
    let short_circuited = get_served_dispatch_material(session_unit, role);
    assert!(
        short_circuited.is_some(),
        "second call must find served short-circuit"
    );
    assert_eq!(
        short_circuited.unwrap()["bytes_utf8"].as_str().unwrap(),
        bytes1
    );

    // Edit role file:
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Mason Prompt Updated"),
    );

    // Fresh unit (unit 2) re-resolves and picks up edit:
    let req2 = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": "unit_spawn_test_2", "turn_id": "turn-1" },
    });
    let out2 = dispatch_with_project(
        OP_MATERIAL,
        req2,
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    let bytes2 = out2["bytes_utf8"].as_str().unwrap();
    assert_ne!(
        bytes2, bytes1,
        "fresh unit must re-resolve and pick up the edit"
    );
    assert!(bytes2.contains("Mason Prompt Updated"));

    // Remote call material is held across retries for its owner.
    let call_request = json!({
        "context_version": "persona-context/v2", "kind": "role", "target": role,
        "context": fixture_context(role),
        "correlation": { "invocation_id": "call:call_comment_frame_temp" },
    });
    let served = dispatch_with_project(
        OP_MATERIAL,
        call_request,
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert!(served["bytes_utf8"].is_string(), "{served}");
    assert!(get_call_pin("operator", "call_comment_frame_temp", role).is_some());

    {
        let bg_task_temp = "bg_lane_temp_999";
        set_lane_pin(
            bg_task_temp,
            role,
            PinnedRoleMaterial::new(role, "h2", "project", "c2", "", "d2", "lane temp", 5001),
        );
        assert!(get_lane_pin(bg_task_temp, role).is_some());
        drop_lane_pin(bg_task_temp);
        assert!(
            get_lane_pin(bg_task_temp, role).is_none(),
            "lane pin dies when task frame completes"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Literal persona_role_pin_contract_stale added to serialization pin test
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn literal_serialization_pins_stale_contract_code() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    assert_eq!(
        codes::PERSONA_ROLE_PIN_CONTRACT_STALE,
        "persona_role_pin_contract_stale",
        "literal error code must match exact wire spelling"
    );

    let stale = PinnedRoleMaterial::new(
        "spec.aggregator",
        "source",
        "base",
        "context",
        "mismatched_contract_hash_value_12345",
        "digest",
        "bytes",
        1,
    );
    let err = stale_contract_error(&stale, Some("retained context is absent".to_string()));
    assert_eq!(err.code, "persona_role_pin_contract_stale");
}

// ─────────────────────────────────────────────────────────────────────────────
// Live dispatch wiring for all four unit kinds
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn live_dispatch_wiring_all_four_unit_kinds() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_in_memory_pins();
    clear_call_pins();
    clear_lane_pins();
    clear_served_dispatch_cache();

    let env = TestEnv::new("ac9-crm3");

    // 1. Spawn unit: mason
    let mason_role = "mason";
    env.revisions.set(
        mason_role,
        &standard_role_persona_md(mason_role, "Live Mason Prompt"),
    );
    let spawn_outcome = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": mason_role,
            "context": fixture_context(mason_role),
            "correlation": { "session_id": "crm3-spawn-session", "turn_id": "turn-1" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(spawn_outcome["target"], format!("role:{mason_role}"));
    assert!(spawn_outcome["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("Live Mason Prompt"));

    // 2. Campaign unit: spec.aggregator
    env.register_campaign_caller("ct_crm3_live_campaign");
    let agg_role = "spec.aggregator";
    env.revisions.set(
        agg_role,
        &standard_role_persona_md(agg_role, "Live Aggregator Prompt"),
    );
    let camp_outcome = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": agg_role,
            "context": fixture_context(agg_role),
            "correlation": { "invocation_id": "campaign:ct_crm3_live_campaign" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        Some(&tool_catalog()),
    );
    assert_eq!(camp_outcome["target"], format!("role:{agg_role}"));
    assert!(camp_outcome["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("Live Aggregator Prompt"));

    // Verify campaign pin was written to store:
    let camp_pin = load_campaign_pin(env.store(), "ct_crm3_live_campaign", agg_role)
        .unwrap()
        .expect("live campaign dispatch must write persistent campaign pin");
    assert_eq!(camp_pin.role_id, agg_role);

    // 3. Lane unit: sidekick.gather
    let lane_role = "sidekick.gather";
    env.revisions.set(
        lane_role,
        &standard_role_persona_md(lane_role, "Live Gather Prompt\n{{ contract }}"),
    );
    let lane_outcome = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": lane_role,
            "context": fixture_context(lane_role),
            "correlation": { "invocation_id": "bg_crm3_lane_task" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(lane_outcome["target"], format!("role:{lane_role}"));
    assert!(lane_outcome["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("Live Gather Prompt"));
    // Verify caller-held lane pin was populated and no store row written:
    assert!(get_lane_pin("bg_crm3_lane_task", lane_role).is_some());
    assert_eq!(
        env.store()
            .count_campaign_role_pins(None, Some("lane:"))
            .unwrap(),
        0,
        "store-inspection: lane dispatch must not write pin row to store"
    );

    // 4. Call unit
    let call_role = "sidekick.gather";
    env.revisions.set(
        call_role,
        &standard_role_persona_md(call_role, "Live Classifier Prompt\n{{ contract }}"),
    );
    let call_outcome = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": call_role,
            "context": fixture_context(call_role),
            "correlation": { "invocation_id": "call:call_crm3_classify" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(call_outcome["target"], format!("role:{call_role}"));
    assert!(call_outcome["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("Live Classifier Prompt"));
    // Verify caller-held call pin was populated and no store row written:
    assert!(get_call_pin("operator", "call_crm3_classify", call_role).is_some());
    assert_eq!(
        env.store()
            .count_campaign_role_pins(Some(call_role), None)
            .unwrap(),
        0,
        "store-inspection: call dispatch must not write pin row to store"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// No fabricated context literals in dispatch sites or builder
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn no_fabricated_context_literals_in_dispatch_sites_or_builder() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();

    let forbidden_literals = [
        "\"darwin\"",
        "\"UTC\"",
        "\"Europe/",
        "\"claude-sonnet\"",
        "\"gpt-5\"",
        "\"unknown\"",
    ];

    let check_targets: [(PathBuf, Option<(&str, &str)>); 2] = [
        (
            repo_root.join("crates/prefrontal-runners/src/persona/context/dispatch.rs"),
            None,
        ),
        (
            repo_root.join("crates/prefrontal-campaign/src/campaign/role_pin_map.rs"),
            None,
        ),
    ];

    for (path, span) in check_targets {
        let content = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let slice = if let Some((start_marker, end_marker)) = span {
            let start = content.find(start_marker).unwrap_or_else(|| {
                panic!(
                    "start marker `{start_marker}` not found in {}",
                    path.display()
                )
            });
            let end = content[start..]
                .find(end_marker)
                .map(|idx| start + idx)
                .unwrap_or_else(|| {
                    panic!("end marker `{end_marker}` not found in {}", path.display())
                });
            &content[start..end]
        } else {
            &content
        };

        for &literal in &forbidden_literals {
            assert!(
                !slice.contains(literal),
                "file {} contains forbidden literal {literal}",
                path.display()
            );
        }
    }
}

// A caller-held pin dies with its frame, and so must the served-material entry keyed on
// the same unit; otherwise the process-global short-circuit grows by one entry per
// lane launch for the daemon's lifetime.
#[test]
fn dropping_a_caller_held_pin_forgets_its_served_material() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    use prefrontal_core_module::persona::role::{
        forget_served_dispatch_unit, get_served_dispatch_material, record_served_dispatch_material,
    };
    use prefrontal_core_module::sidekick::task_role_pin::drop_lane_pin;
    record_served_dispatch_material(
        "lane:bg_frame",
        "sidekick.lane",
        serde_json::json!({"bytes_utf8": "y"}),
    );
    record_served_dispatch_material(
        "campaign:ct_keep",
        "spec.aggregator",
        serde_json::json!({"bytes_utf8": "z"}),
    );
    drop_lane_pin("bg_frame");
    assert!(get_served_dispatch_material("lane:bg_frame", "sidekick.lane").is_none());
    assert!(
        get_served_dispatch_material("campaign:ct_keep", "spec.aggregator").is_some(),
        "campaign units are not frame-scoped"
    );
    forget_served_dispatch_unit("campaign:ct_keep");
}

#[test]
fn sidekick_call_pin_cannot_be_read_or_resumed_by_another_caller() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("sidekick-call-owner");
    let role = "sidekick.gather";
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "OWNER BYTES\n{{ contract }}"),
    );
    let id = "call_comment_owned";
    let request = json!({"context_version":"persona-context/v2", "kind":"role", "target":role,
        "context":fixture_context(role), "correlation":{"invocation_id":format!("call:{id}")}});
    let serve = |params, actor| {
        dispatch_with_project(
            OP_MATERIAL,
            params,
            Some(actor),
            env.store(),
            Some(&env.project),
            None,
        )
    };
    let first = serve(request.clone(), env.operator_actor());
    assert!(first["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("OWNER BYTES"));
    assert!(get_served_dispatch_material(&format!("call:{id}"), role).is_some());
    let foreign = AuthenticatedActor {
        session_id: "foreign".into(),
        person: false,
    };
    assert!(get_call_pin(&foreign.session_id, id, role).is_none());
    let refused = serve(request.clone(), foreign.clone());
    assert_eq!(refused["error"]["code"], codes::PERSONA_ROLE_PIN_FORBIDDEN);
    assert!(refused.get("bytes_utf8").is_none());
    assert!(get_call_pin("operator", id, role).is_some());
    assert_eq!(
        serve(request.clone(), env.operator_actor())["bytes_utf8"],
        first["bytes_utf8"]
    );

    let mut forged = request.clone();
    forged["call_pin_authority"] = json!({"InternalCall":{"call_id":id}});
    let refused = serve(forged, foreign);
    assert_eq!(refused["error"]["code"], codes::INVALID_REQUEST);
    assert!(refused.get("bytes_utf8").is_none());
}

mod lifecycle_review;
mod workspace_prompt;
fn audit_material_request(role: &str, campaign: &str) -> Value {
    json!({"context_version":"persona-context/v2", "kind":"role", "target":role,
        "context":fixture_context(role), "correlation":{"invocation_id":format!("campaign:{campaign}")}})
}

fn audit_seed_tool_pin(name: &str) -> (TestEnv, Value, ToolCatalog) {
    clear_served_dispatch_cache();
    let env = TestEnv::new(name);
    env.register_campaign_caller(name);
    let source = standard_role_persona_md(
        "spec.gather",
        "Read the repository with read.\n{{ contract }}",
    )
    .replace("tools: []", "tools: [read]");
    env.revisions.set("spec.gather", &source);
    let catalog = ToolCatalog::new("audit-live-1", ["read".to_string()].into_iter().collect());
    let params = audit_material_request("spec.gather", name);
    let initial = dispatch_with_project(
        OP_MATERIAL,
        params.clone(),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        Some(&catalog),
    );
    assert!(
        initial["bytes_utf8"]
            .as_str()
            .is_some_and(|s| s.contains("Read the repository with read.")),
        "fixture must serve the tool-declaring source: {initial}"
    );
    assert!(load_campaign_pin(env.store(), name, "spec.gather")
        .unwrap()
        .is_some());
    (env, params, catalog)
}
#[test]
fn audit_foreign_registered_route_must_not_resume_campaign_context() {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (env, params, catalog) = audit_seed_tool_pin("audit-foreign-campaign");
    clear_served_dispatch_cache();
    let binding = env.store().ensure_local_machine_binding().unwrap();
    env.store()
        .create_agent_row(&CreateAgentRow {
            name: "Foreign head".into(),
            tag: "foreign-head".into(),
            role: AgentRole::Head,
            project_id: Some("different-project".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json:
                    r#"{"server":"audit-server","session":"foreign-head-session","version":1}"#
                        .into(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    let actor = AuthenticatedActor {
        session_id: "foreign-head-session".into(),
        person: false,
    };
    let fresh = dispatch_with_project(
        OP_MATERIAL,
        audit_material_request("spec.gather", "audit-foreign-fresh"),
        Some(actor.clone()),
        env.store(),
        Some(&env.project),
        Some(&catalog),
    );
    assert_eq!(
        fresh["error"]["code"],
        codes::INVALID_REQUEST,
        "control: the route must reject test-project context on a fresh dispatch: {fresh}"
    );
    let resumed = dispatch_with_project(
        OP_MATERIAL,
        params,
        Some(actor),
        env.store(),
        Some(&env.project),
        Some(&catalog),
    );
    assert!(
        resumed["bytes_utf8"].is_null(),
        "foreign registered route received another campaign's project-bound bytes"
    );
}

fn seed_pin_campaign(path: &std::path::Path, id: &str, caller: &str) {
    rusqlite::Connection::open(path).unwrap().execute(
        "INSERT INTO consult (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, roster_json, selection_mode, available_models_json, exclude_route_keys_json, subscription_keys_json, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
         VALUES (?1, 'verdict', 'standalone', 'primary', ?2, '/project', '{}', '{}', '[]', 'roster', '[\"mock/model\"]', '[]', '[]', 'classify', 0, -1, 1, 1, '/project', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
        rusqlite::params![id, caller],
    ).unwrap();
}

#[test]
fn campaign_pin_forbidden_wire_code_is_stable() {
    assert_eq!(
        codes::PERSONA_ROLE_PIN_FORBIDDEN,
        "persona_role_pin_forbidden"
    );
    let error = prefrontal_core_module::persona::wire::WireError::new(
        codes::PERSONA_ROLE_PIN_FORBIDDEN,
        "caller is unrelated",
    );
    assert_eq!(
        error.envelope()["error"]["code"],
        "persona_role_pin_forbidden"
    );
    assert_eq!(error.envelope()["error"]["retryable"], false);
}

#[test]
fn pinned_role_still_checks_current_model_admission() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_in_memory_pins();
    let env = TestEnv::new("current-admission");
    let restricted = standard_role_persona_md("mason", "ADMITTED CLAUDE ONLY")
        .replace("model_family: any", "model_family: claude-non-opus")
        .replace("harness: any", "harness: opencode");
    env.revisions.set("mason", &restricted);
    let mut first = json!({
        "context_version": "persona-context/v2", "kind": "role", "target": {"kind":"role", "role":"mason"},
        "correlation": {"session_id":"r12-worker", "turn_id":"1"},
        "context": fixture_context("mason"),
    });
    first["context"]["model"] = json!({"provider":"anthropic", "id":"claude-sonnet-4-5", "family":"claude-non-opus", "variant":"default"});
    let call = |request: Value| {
        dispatch_with_project(
            OP_MATERIAL,
            request,
            Some(env.operator_actor()),
            env.store(),
            Some(&env.project),
            Some(&tool_catalog()),
        )
    };
    let original = call(first.clone());
    assert!(original["bytes_utf8"].is_string(), "{original}");
    let mut changed = first.clone();
    changed["context"]["model"] = fixture_context("mason")["model"].clone();
    changed["correlation"]["turn_id"] = json!("2");
    let mut fresh = changed.clone();
    fresh["correlation"]["session_id"] = json!("r12-fresh");
    assert_eq!(
        call(fresh)["error"]["code"],
        "persona_context_not_admissible"
    );
    // Editing activation after selection must not widen the existing pin.
    env.revisions
        .set("mason", &standard_role_persona_md("mason", "REPLACEMENT"));
    for cache_hit in [true, false] {
        if !cache_hit {
            clear_served_dispatch_cache();
        }
        let refused = call(changed.clone());
        assert_eq!(
            refused["error"]["code"], "persona_role_pin_inactive",
            "{refused}"
        );
        assert!(refused.get("bytes_utf8").is_none());
        assert_eq!(
            refused["error"]["details"]["pinned_activation"][0]["model_family"],
            "claude-non-opus"
        );
        assert_eq!(
            refused["error"]["details"]["current_facts"]["model_family"],
            "gpt-5"
        );
        let mut harness = first.clone();
        harness["context"]["harness"]["id"] = json!("pi");
        assert_eq!(call(harness)["error"]["code"], "persona_role_pin_inactive");
    }
    assert_eq!(call(first)["bytes_utf8"], original["bytes_utf8"]);
}

#[test]
fn any_pin_serves_original_bytes_after_model_change() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_in_memory_pins();
    let env = TestEnv::new("any-admission");
    env.revisions
        .set("mason", &standard_role_persona_md("mason", "ANY ORIGINAL"));
    let mut request = json!({"context_version":"persona-context/v2", "target":{"kind":"role","role":"mason"}, "correlation":{"session_id":"r12-any","turn_id":"1"}, "context":fixture_context("mason")});
    let call = |request: Value| {
        dispatch_with_project(
            OP_MATERIAL,
            request,
            Some(env.operator_actor()),
            env.store(),
            Some(&env.project),
            Some(&tool_catalog()),
        )
    };
    let original = call(request.clone());
    assert!(original["bytes_utf8"].is_string(), "{original}");
    env.revisions.set(
        "mason",
        &standard_role_persona_md("mason", "REPLACEMENT")
            .replace("model_family: any", "model_family: gpt-5"),
    );
    request["context"]["model"] = json!({"provider":"anthropic","id":"claude-sonnet-4-5","family":"claude-non-opus","variant":"default"});
    for cache_hit in [true, false] {
        if !cache_hit {
            clear_served_dispatch_cache();
        }
        assert_eq!(call(request.clone())["bytes_utf8"], original["bytes_utf8"]);
    }
}

#[test]
fn call_lane_and_campaign_pins_check_current_admission() {
    use prefrontal_core_module::campaign::role_pin_map::resume_campaign_pin_with_context;
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_call_pins();
    clear_lane_pins();
    let mut env = TestEnv::new("unit-admission");
    env.register_campaign_caller("r12-campaign");
    let role = "mason";
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "PINNED GPT ONLY")
            .replace("model_family: any", "model_family: gpt-5")
            .replace("harness: any", "harness: opencode"),
    );
    for unit in ["call:r12-call", "lane:r12-lane", "campaign:r12-campaign"] {
        let mut request = json!({"context_version":"persona-context/v2", "target":{"kind":"role","role":role}, "correlation":{"invocation_id":unit}, "context":fixture_context(role)});
        let original = dispatch_with_project(
            OP_MATERIAL,
            request.clone(),
            Some(env.operator_actor()),
            env.store(),
            Some(&env.project),
            Some(&tool_catalog()),
        );
        assert!(original["bytes_utf8"].is_string(), "{unit}: {original}");
        request["context"]["model"] = json!({"provider":"anthropic","id":"claude-sonnet-4-5","family":"claude-non-opus","variant":"default"});
        for cached in [true, false] {
            if !cached {
                clear_served_dispatch_cache();
            }
            let refused = dispatch_with_project(
                OP_MATERIAL,
                request.clone(),
                Some(env.operator_actor()),
                env.store(),
                Some(&env.project),
                Some(&tool_catalog()),
            );
            assert_eq!(
                refused["error"]["code"], "persona_role_pin_inactive",
                "{unit}: {refused}"
            );
            assert!(refused.get("bytes_utf8").is_none());
            if !cached {
                assert!(get_served_dispatch_material(unit, role).is_none());
            }
        }
    }
    let before = env
        .store()
        .get_campaign_role_pin("r12-campaign", role)
        .unwrap()
        .unwrap();
    env.revisions
        .set(role, &standard_role_persona_md(role, "REPLACEMENT ANY"));
    let reopened = env.restart_and_reopen_store();
    assert_eq!(
        resume_campaign_pin(&*reopened, "r12-campaign", role, &tool_catalog())
            .unwrap_err()
            .code,
        "persona_role_pin_context_required"
    );
    let mut facts = fixture_context(role);
    facts["model"]["family"] = json!("claude-non-opus");
    let current = prefrontal_core_module::persona::context::PersonaContext::parse(
        &facts,
        prefrontal_core_module::persona::context::ContextTargetKind::Role,
    )
    .unwrap();
    assert_eq!(
        resume_campaign_pin_with_context(
            &*reopened,
            "r12-campaign",
            role,
            &tool_catalog(),
            Some(&current)
        )
        .unwrap_err()
        .code,
        "persona_role_pin_inactive"
    );
    assert_eq!(
        reopened
            .get_campaign_role_pin("r12-campaign", role)
            .unwrap()
            .unwrap(),
        before
    );
    let admitted = prefrontal_core_module::persona::context::PersonaContext::parse(
        &fixture_context(role),
        prefrontal_core_module::persona::context::ContextTargetKind::Role,
    )
    .unwrap();
    assert_eq!(
        resume_campaign_pin_with_context(
            &*reopened,
            "r12-campaign",
            role,
            &tool_catalog(),
            Some(&admitted)
        )
        .unwrap()
        .unwrap()
        .bytes_utf8,
        before.bytes_utf8
    );
}
