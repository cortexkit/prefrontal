use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::campaign::CampaignStore;
use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::persona::context::{dispatch_context, DispatchContextInputs};
use prefrontal_core_module::persona::manifest::ToolCatalog;
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::wire::{AuthenticatedActor, OP_MATERIAL};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde_json::{json, Value};

struct TestEnv {
    root: PathBuf,
    project: PathBuf,
    store: Arc<AlfonsoCoreStore>,
}

impl TestEnv {
    fn new(name: &str) -> Self {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root = prefrontal_test_support::scratch_root().join(format!(
            "campaign-export-persona-{name}-{}-{seq}",
            std::process::id()
        ));
        let project = root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                format!("campaign-export-persona-{name}-{seq}").as_str(),
                root.join("store.db").to_string_lossy().to_string(),
            ))
            .unwrap(),
        );
        store
            .seed_board_agent_for_tests(
                "project",
                &RoomIdentity::new("opencode", "operator"),
                prefrontal_core_store::agent_registry::AgentRole::Head,
            )
            .unwrap();
        Self {
            root,
            project,
            store,
        }
    }

    fn actor(&self) -> AuthenticatedActor {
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

fn context(role: &str, tools: &[&str]) -> Value {
    dispatch_context(DispatchContextInputs {
        role,
        workload: "athena",
        provider: Some("openai"),
        model_id: Some("gpt-5"),
        variant: None,
        // This fixture dispatches under persona-context/v1, whose model.family is a
        // required leaf; production module dispatches use v2 where it stays optional.
        model_family: Some("gpt-5"),
        tools,
        mcp: &[],
        project_id: Some("project"),
        workspace_id: None,
        iq: 100,
        eq: 90,
        harness_override: None,
        substrate_project_id: None,
    })
}

fn campaign_leg(env: &TestEnv, campaign_id: &str, role: &str, tools: &[&str]) -> Value {
    dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": context(role, tools),
            "correlation": { "invocation_id": format!("campaign:{campaign_id}") },
        }),
        Some(env.actor()),
        &env.store,
        Some(&env.project),
        // Campaign pin resume checks the pinned role against the live host catalog;
        // the real callers always carry one, so this producer fixture does too.
        Some(&ToolCatalog::default()),
    )
}

fn spawn_leg(env: &TestEnv, session_id: &str, role: &str) -> Value {
    dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": role,
            "context": context(role, &[]),
            "correlation": { "session_id": session_id, "turn_id": "turn-1" },
        }),
        Some(env.actor()),
        &env.store,
        Some(&env.project),
        None,
    )
}

#[test]
fn real_campaign_dispatch_persists_one_stable_identity_per_role() {
    let env = TestEnv::new("campaign-pins");
    let campaign_id = "ct_export_persona";
    // A campaign-correlated dispatch belongs to the durable campaign caller.
    rusqlite::Connection::open(env.root.join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO consult (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, roster_json, selection_mode, available_models_json, exclude_route_keys_json, subscription_keys_json, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
             VALUES (?1, 'verdict', 'standalone', 'primary', 'operator', '/project', '{}', '{}', '[]', 'roster', '[]', '[]', '[]', 'classify', 0, -1, 1, 1, '/project', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
            [campaign_id],
        )
        .unwrap();
    let roles = [
        (
            "spec.gather",
            &[
                "read",
                "glob",
                "grep",
                "search",
                "outline",
                "zoom",
                "callgraph",
            ][..],
        ),
        ("spec.member", &[][..]),
        ("spec.aggregator", &["emit_section"][..]),
    ];

    for (role, tools) in roles {
        let first = campaign_leg(&env, campaign_id, role, tools);
        let later_round = campaign_leg(&env, campaign_id, role, tools);
        assert!(first.get("error").is_none(), "{role}: {first:?}");
        assert_eq!(
            first["source_revision_hash"],
            later_round["source_revision_hash"]
        );
        assert_eq!(first["context_hash"], later_round["context_hash"]);
        assert_eq!(first["contract_hash"], later_round["contract_hash"]);
        assert_eq!(first["material_hash"], later_round["material_hash"]);
    }

    let pins = env.store.list_campaign_role_pins(campaign_id).unwrap();
    assert_eq!(pins.len(), 3);
    let member = pins
        .iter()
        .find(|pin| pin.role_id == "spec.member")
        .unwrap();
    let aggregator = pins
        .iter()
        .find(|pin| pin.role_id == "spec.aggregator")
        .unwrap();
    assert_ne!(member.source_revision_hash, aggregator.source_revision_hash);
    assert_ne!(member.rendered_digest, aggregator.rendered_digest);
    assert!(pins.iter().all(|pin| pin.persona_kind == "role"));
    assert!(pins.iter().all(|pin| pin.top_tier == "base"));
}

#[test]
fn a_fresh_mason_spawn_after_an_edit_reports_the_new_source_hash() {
    let env = TestEnv::new("mason-edit");
    let before = spawn_leg(&env, "spawn-before", "mason");
    assert!(before.get("error").is_none(), "{before:?}");

    let revisions =
        prefrontal_core_module::persona::role::embedded_base::TestRoleRevisions::default();
    let source = prefrontal_core_module::persona::role::embedded_base::find("mason").unwrap();
    revisions.set(
        "mason",
        &source.replacen("You are Mason", "You are Edited Mason", 1),
    );
    let after = spawn_leg(&env, "spawn-after", "mason");
    assert!(after.get("error").is_none(), "{after:?}");
    assert_ne!(
        before["source_revision_hash"],
        after["source_revision_hash"]
    );
}

#[test]
fn hyphenated_legacy_seat_is_not_a_wire_role_id() {
    let env = TestEnv::new("legacy-seat-wire");
    let refused = campaign_leg(&env, "ct_legacy", "spec-aggregator", &[]);
    assert_eq!(refused["error"]["code"], "invalid_request", "{refused:?}");
    assert_eq!(
        refused["error"]["message"],
        "target.role must be a valid role identifier"
    );
    assert_ne!(refused["target"], "role:spec.aggregator");
}
