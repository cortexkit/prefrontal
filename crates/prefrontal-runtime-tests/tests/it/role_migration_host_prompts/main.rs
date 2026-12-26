use std::path::PathBuf;

use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::finalization_contract::{check_mason_contract, latest_mason_result};
use prefrontal_core_module::persona::context::PERSONA_CONTEXT_V1;
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::role::check::check_role;
use prefrontal_core_module::persona::role::contract::{contract_hash, is_frozen_prose_role};
use prefrontal_core_module::persona::role::embedded_base::{find, with_test_embedded_role};
use prefrontal_core_module::persona::role::inventory::{self, ContractKind};
use prefrontal_core_module::persona::role::roots::{RoleRootInputs, REJECTED_CHARACTER};
use prefrontal_core_module::persona::role::waiver::{
    find_contract_frozen_waiver, find_tool_literal_waiver,
};
use prefrontal_core_module::persona::role::{load_role, prepare_role_revision};
use prefrontal_core_module::persona::template::codes as template_codes;
use prefrontal_core_module::persona::wire::{AuthenticatedActor, OP_MATERIAL};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use serde_json::{json, Value};

mod capture_resume;

// The recorded render of the embedded mason base (`record_prefix_fixtures` writes
// it); the const-era builder this test once compared against is deleted.
const MASON_RECORDED_PREFIX: &[u8] = include_bytes!("../../../../prefrontal-core-module/tests/it/role_migration_host_prompts/fixtures/mason.prefix.txt");

fn role_inputs(project_root: Option<PathBuf>) -> RoleRootInputs {
    RoleRootInputs {
        home: PathBuf::from("/role-migration-home-does-not-exist"),
        project_root,
        project_id: None,
        workspace_id: None,
    }
}

fn authored_role(role: &str, body: &str) -> String {
    format!(
        "---\nname: {role}\nversion: 1\ndisplay_name: Authored {role}\nlifecycle: both\nrouting:\n  iq: 0\n  eq: 0\ntools: []\nidentity:\n  source: registry\nactivation:\n  target: role\n  contexts:\n    - model_family: gpt-5\n      harness: opencode\nrelease: 1.0.0\n---\n{body}"
    )
}

fn fixture_context(role: &str) -> Value {
    json!({
        "agent": {"name": null, "agent_id": null, "project": null, "workspace": null, "role": role},
        "model": {"provider": "openai", "id": "gpt-5.6-sol", "family": "gpt-5", "variant": "default"},
        "harness": {"id": "broca", "capabilities": {"steer_native": false, "enqueue_native": false}},
        "tools": {"ask": true, "knowhow": true, "sidekick": true},
        "mcp": {},
        "demand": {"iq": 0, "eq": 0},
        "config": {
            "tools": {"mode": "work"},
            "board": {"enabled": false},
            "athena": {"enabled": false},
            "status_line": {"gh": true},
            "substrates": {"default": "opencode", "workloads": {}}
        },
        "env": {"os": "darwin", "timezone": "Europe/Lisbon", "locale": "en-US"}
    })
}

fn served_prefix(role: &str) -> String {
    let inputs = role_inputs(None);
    let mut loaded = load_role(&inputs, role, None)
        .expect("embedded role must load")
        .expect("embedded role must exist");
    loaded.templates.set_target(
        role,
        prefrontal_core_module::persona::wire::PersonaKind::Role,
        PERSONA_CONTEXT_V1,
    );
    loaded
        .templates
        .validate()
        .expect("role template must validate");
    let context = prefrontal_core_module::persona::context::PersonaContext::parse(
        &fixture_context(role),
        prefrontal_core_module::persona::context::ContextTargetKind::Role,
    )
    .unwrap();
    prepare_role_revision(&inputs, &loaded).expect("role revision must prepare");
    loaded
        .render_material(
            &prefrontal_core_module::persona::context::v2::inject_contract(&context, None),
        )
        .expect("role prefix must render")
}

#[test]
fn embedded_host_roles_match_const_era_prefixes_through_the_dispatch_loader() {
    // The dispatch loader must serve exactly the recorded render: an edit to the
    // embedded base without a re-record is caught here, and a loader that drifts
    // from the inventory render is caught the same way.
    assert_eq!(served_prefix("mason").as_bytes(), MASON_RECORDED_PREFIX);
    assert!(!served_prefix("mason").contains(REJECTED_CHARACTER));
}

#[test]
fn mason_parent_hold_requires_an_open_ask_instead_of_idle_or_blocked_delivery() {
    let served = served_prefix("mason");
    for instruction in [
        "An open ask is the one sanctioned way to wait for your parent: completion nudges leave you alone while it is open, and you must not declare while it is open.",
        "file a follow-up ask so you are waiting on an open ask again",
        "don't commit or declare to satisfy a nudge while the hold stands",
        "the ask stays open: don't ask again, don't declare, and end your turn",
        "So ask whenever something slows you down that you can't clear yourself within a few minutes",
    ] {
        assert!(served.contains(instruction), "missing waiting guidance: {instruction}");
    }
}

#[test]
fn broca_mason_sidekick_instructions_explain_the_handle_and_later_steer() {
    let served = served_prefix("mason");
    assert!(served.contains("Calls return a `requestId` handle at once"));
    assert!(served.contains("the answer or failure arrives as a message naming that handle"));
    assert!(served.contains(
        "It arrives in your session by itself: never ask your parent for it, and never file an ask \
         just to wait for it. If you have nothing else to do, end your turn: your task is neither \
         completed nor nudged while your sidekick call is pending."
    ),
        "the prompt must say a worker waiting on its research is neither completed nor nudged");
    assert!(!served.contains("Calls block and return the answer inline by default"));
    assert!(!served.contains("background: true"));
}

#[test]
fn live_persona_material_serves_frozen_prose_with_non_null_empty_contract_hash() {
    let root = prefrontal_test_support::scratch_root()
        .join(format!("role-migration-live-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let store = open_migrated_for_tests(&dev_descriptor(
        "role-migration-live",
        root.join("store.db").to_string_lossy().to_string(),
    ))
    .unwrap();
    let identity = RoomIdentity::new("opencode", "operator");
    store
        .seed_board_agent_for_tests(
            "test-operator",
            &identity,
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let actor = AuthenticatedActor {
        session_id: "operator".to_string(),
        person: true,
    };

    for role in ["mason"] {
        let response = dispatch_with_project(
            OP_MATERIAL,
            json!({
                "context_version": PERSONA_CONTEXT_V1,
                "kind": "role",
                "target": role,
                "context": fixture_context(role),
                "correlation": {"session_id": format!("{role}-spawn"), "turn_id": "turn-1"}
            }),
            Some(actor.clone()),
            &store,
            None,
            None,
        );
        assert_eq!(response["bytes_utf8"], served_prefix(role));
        assert_eq!(response["contract_hash"], "");
        assert!(response.get("contract_hash").is_some_and(Value::is_string));
    }
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

/// The OpenCode host expresses a role as an object target carrying its own `kind`
/// and sends no top-level `kind`. That shape must reach the role loader: keying the
/// role path on the top-level flag alone sent every worker turn down the agent path,
/// which answered `persona_no_active_revision` and failed the turn.
#[test]
fn host_object_target_without_top_level_kind_reaches_the_role_loader() {
    let root = prefrontal_test_support::scratch_root()
        .join(format!("role-host-shape-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let store = open_migrated_for_tests(&dev_descriptor(
        "role-host-shape",
        root.join("store.db").to_string_lossy().to_string(),
    ))
    .unwrap();
    let identity = RoomIdentity::new("opencode", "operator");
    store
        .seed_board_agent_for_tests(
            "test-operator",
            &identity,
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let actor = AuthenticatedActor {
        session_id: "operator".to_string(),
        person: true,
    };
    let response = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "target": { "kind": "role", "role": "mason" },
            "context": fixture_context("mason"),
            "correlation": {"session_id": "mason-host-shape", "turn_id": "turn-1"}
        }),
        Some(actor),
        &store,
        None,
        None,
    );
    assert!(
        response.get("error").is_none(),
        "host-shaped role request must be served: {response}"
    );
    assert_eq!(response["bytes_utf8"], served_prefix("mason"));
    assert_eq!(response["target"], "role:mason");
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn rejected_character_rule_applies_to_embedded_base() {
    let mutated = find("mason")
        .expect("mason base")
        .replacen("You are Mason", "You are Mason—", 1);
    let mutated: &'static str = Box::leak(mutated.into_boxed_str());
    let base_error = with_test_embedded_role("mason", mutated, || {
        load_role(&role_inputs(None), "mason", None).unwrap_err()
    });
    assert_eq!(base_error.code, template_codes::TEXT_FORBIDDEN_CHAR);
}

#[test]
fn frozen_prose_inventory_contracts_and_mason_waiver_are_pinned() {
    let mason = inventory::find("mason").expect("mason inventory row");
    assert_eq!(mason.contract, ContractKind::FrozenProse);
    assert!(is_frozen_prose_role("mason"));
    assert!(!is_frozen_prose_role("sidekick.gather"));
    assert_eq!(contract_hash("mason"), "");
    assert!(find_contract_frozen_waiver("mason").is_none());
    let mason_check = check_role(&role_inputs(None), "mason", None);
    assert!(
        mason_check.is_ok(),
        "mason base check failed: {mason_check:?}"
    );

    let waiver = find_tool_literal_waiver("mason").expect("mason tool waiver");
    assert_eq!(
        waiver.allowed_tools,
        &["ask", "notify", "knowhow", "sidekick", "work"]
    );
}

#[test]
fn frozen_prose_mason_rejects_bare_contract_reference() {
    let source = Box::leak(authored_role("mason", "{{ contract }}").into_boxed_str());
    let failure = with_test_embedded_role("mason", source, || {
        check_role(&role_inputs(None), "mason", None).unwrap_err()
    });
    assert!(failure.message.contains("contract"));
}

fn replay_mason_result(role_bytes: &str, reply: &str) -> Result<(), String> {
    for required in [
        "- status: ",
        "- changed_files: ",
        "- commit_sha: ",
        "- verified: ",
        "- confidence: ",
        "- least_confident: ",
        "- notes: ",
    ] {
        if !role_bytes.contains(required) {
            return Err(format!(
                "served mason instructions lost required field `{required}`"
            ));
        }
    }

    let message = CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".to_string(),
        parts: vec![CanonicalPart::Text {
            text: reply.to_string(),
        }],
        created_at: 1,
        completed_at: None,
        seq: None,
        is_compaction: false,
        error: None,
    };
    let parsed = latest_mason_result(&[message]).ok_or("manager parser rejected result")?;
    check_mason_contract(Some(&parsed), None, || unreachable!())
        .map_err(|failure| format!("manager validator rejected result: {failure:?}"))?;
    Ok(())
}

#[test]
fn recorded_mason_envelope_replays_through_the_manager_validator() {
    let served = served_prefix("mason");
    let reply = r#"<alfonso_background_result>
{"status":"completed","changed_files":[],"commit_sha":"","verified":["fixture - passed"],"notes":[],"confidence":null,"least_confident":[]}
</alfonso_background_result>"#;
    replay_mason_result(&served, reply).expect("recorded reply must remain accepted");

    let mutated = served.replacen("- verified: ", "", 1);
    assert!(replay_mason_result(&mutated, reply).is_err());
}
