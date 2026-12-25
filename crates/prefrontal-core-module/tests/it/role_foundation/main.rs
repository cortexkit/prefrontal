//! Tests of the `role` kind on persona.material, persona.check and persona.flush.
//!
//! They verify:
//! 1. Wire field `kind` (`agent` | `role`) on persona.material, persona.check, and persona.flush;
//!    targeted request omitting kind takes agent path; mutation defaulting missing field to role fails.
//! 2. Built-in role roots ignore retired disk overrides; an unknown role returns its typed refusal.
//! 3. Role id validation enforces character set `[a-z0-9._]` before any path join; rejected id
//!    never reaches filesystem; legacy hyphenated `spec-aggregator` is rejected.
//! 4. A captured role revision retains the source used for both rendering and hashing.
//! 5. Role path of persona.material resolves at call time, never returns PERSONA_NO_ACTIVE_REVISION,
//!    applies dispatch-unit-keyed served-material short-circuit; persona.flush on role id returns
//!    typed persona_role_dispatch_resolved.
//! 6. Op called without session identity answers `unauthenticated` on material, check, and flush;
//!    persona_unauthorized is reserved for present identity lacking authority.
//! 7. Built-in prompts still reject the em dash (U+2014).
//! 8. Ledger plumbing: llm_attempt, manager_task, and sidekick decision ledger carry persona_kind,
//!    role_id, and 5 identity fields non-null with contract_hash = "" when absent; attempted_resolution
//!    row shape lands with exactly 9 field names and 3 failure_stage values (source_render absent).
//! 9. Literal serialization test pins codes, persisted field names, request kind values, and two
//!    disjoint top_tier sets; role with only embedded base serializes "base".
//! 10. Live dispatch wiring for persona.material, persona.check, and persona.flush.

use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::persona::ledger::{
    AttemptedResolution, FailureStage, LegIdentity, AGENT_TOP_TIERS,
    ATTEMPTED_RESOLUTION_FIELD_NAMES, PERSISTED_LEG_FIELD_NAMES, ROLE_TOP_TIERS,
};
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::revision::{
    sha256_hex_bytes, LayerFileDigest, LayerSourcePayload, PERSONA_LAYER_SOURCE_V1,
};
use prefrontal_core_module::persona::role::embedded_base::{
    self, with_test_embedded_role, TestRoleRevisions,
};
use prefrontal_core_module::persona::role::{
    capture_role_sources, is_valid_role_id, load_role, prepare_role_revision, resolve_role_layers,
    RoleResolutionError, RoleRootInputs, RoleTier, REJECTED_CHARACTER,
};
use prefrontal_core_module::persona::wire::{
    codes, AuthenticatedActor, CatalogSelector, FlushRequest, PersonaCheckRequest, PersonaKind,
    PersonaMaterialRequest, PersonaTarget, OP_CHECK, OP_FLUSH, OP_MATERIAL,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde_json::{json, Value};

struct TestEnv {
    root: PathBuf,
    home: PathBuf,
    project: PathBuf,
    store: Arc<AlfonsoCoreStore>,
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
            "role-foundation-{name}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let home = root.join("home");
        let project = root.join("project");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&project).unwrap();

        let module_id = format!("role-foundation-{name}-{nanos}-{seq}");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                module_id.as_str(),
                root.join("store.db").to_string_lossy().to_string(),
            ))
            .unwrap(),
        );

        let owner = RoomIdentity::new("opencode", "operator");
        store
            .seed_board_agent_for_tests(
                "test-operator",
                &owner,
                prefrontal_core_store::agent_registry::AgentRole::Head,
            )
            .expect("mark primary board");

        Self {
            root,
            home,
            project,
            store,
        }
    }

    fn role_inputs(&self, workspace_id: Option<&str>) -> RoleRootInputs {
        RoleRootInputs {
            home: self.home.clone(),
            project_root: Some(self.project.clone()),
            project_id: None,
            workspace_id: workspace_id.map(str::to_string),
        }
    }

    fn write_global_role(&self, role: &str, persona_md: &str) -> PathBuf {
        let dir = self.home.join(".config/cortexkit/roles").join(role);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("PERSONA.md");
        std::fs::write(&path, persona_md).unwrap();
        path
    }

    fn write_workspace_role(&self, workspace_id: &str, role: &str, persona_md: &str) -> PathBuf {
        let dir = self
            .home
            .join(".config/cortexkit/workspaces")
            .join(workspace_id)
            .join("roles")
            .join(role);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("PERSONA.md");
        std::fs::write(&path, persona_md).unwrap();
        path
    }

    fn write_project_role(&self, role: &str, persona_md: &str) -> PathBuf {
        let dir = self.project.join(".cortexkit/roles").join(role);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("PERSONA.md");
        std::fs::write(&path, persona_md).unwrap();
        path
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
            "project": null,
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
        "tools": { "read": true },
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
    - model_family: gpt-5
      harness: opencode
release: 1.0.0
---
{body}
"#
    )
}

// ─────────────────────────────────────────────────────────────────────────────
// Wire field `kind` on material, check, flush; omitted kind takes agent path
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn wire_field_kind_parsing_and_defaults() {
    let valid_role_mat = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": "spec.aggregator",
        "context": fixture_context("spec.aggregator"),
        "correlation": { "invocation_id": "inv-1" },
    });
    let parsed = PersonaMaterialRequest::parse(&valid_role_mat).unwrap();
    assert_eq!(parsed.kind, Some(PersonaKind::Role));
    assert_eq!(
        parsed.target,
        PersonaTarget::Role {
            role: "spec.aggregator".into()
        }
    );

    let valid_agent_mat = json!({
        "context_version": "persona-context/v1",
        "kind": "agent",
        "target": { "kind": "agent", "role": "alfonso", "agent_id": "agent-1" },
        "context": {
            "agent": { "name": "ALF", "agent_id": "agent-1", "project": "p", "workspace": null, "role": "alfonso" },
            "model": { "provider": "openai", "id": "gpt", "family": "gpt-5", "variant": "def" },
            "harness": { "id": "opencode", "capabilities": { "steer_native": false, "enqueue_native": false } },
            "tools": {},
            "mcp": {},
            "demand": { "iq": 50, "eq": 50 },
            "config": { "tools": { "mode": "work" }, "board": { "enabled": true }, "athena": { "enabled": true }, "status_line": { "gh": true }, "substrates": { "default": "opencode", "workloads": {} } },
            "env": { "os": "darwin", "timezone": "UTC", "locale": "en" }
        },
        "correlation": { "invocation_id": "inv-2" },
    });
    let parsed_agent = PersonaMaterialRequest::parse(&valid_agent_mat).unwrap();
    assert_eq!(parsed_agent.kind, Some(PersonaKind::Agent));

    let unregistered_agent_mat = json!({
        "context_version": "persona-context/v1",
        "kind": "agent",
        "target": { "kind": "agent", "role": "swe-head" },
        "context": {
            "agent": { "name": null, "agent_id": null, "project": "p", "workspace": null, "role": "swe-head" },
            "model": { "provider": "openai", "id": "gpt", "family": "gpt-5", "variant": "def" },
            "harness": { "id": "opencode", "capabilities": { "steer_native": false, "enqueue_native": false } },
            "tools": {},
            "mcp": {},
            "demand": { "iq": 50, "eq": 50 },
            "config": { "tools": { "mode": "work" }, "board": { "enabled": true }, "athena": { "enabled": true }, "status_line": { "gh": true }, "substrates": { "default": "opencode", "workloads": {} } },
            "env": { "os": "darwin", "timezone": "UTC", "locale": "en" }
        },
        "correlation": { "invocation_id": "inv-unregistered" },
    });
    let parsed_unregistered = PersonaMaterialRequest::parse(&unregistered_agent_mat).unwrap();
    assert_eq!(
        parsed_unregistered.target,
        PersonaTarget::UnregisteredAgent {
            role: "swe-head".into()
        }
    );

    // Invalid kind value
    let mut bad_kind = valid_role_mat.clone();
    bad_kind["kind"] = json!("invalid_kind");
    assert_eq!(
        PersonaMaterialRequest::parse(&bad_kind).unwrap_err().code,
        codes::INVALID_REQUEST
    );

    // persona.check
    let check_role = json!({ "kind": "role", "target": "spec.aggregator" });
    let parsed_check = PersonaCheckRequest::parse(&check_role).unwrap();
    assert_eq!(parsed_check.kind, Some(PersonaKind::Role));
    assert_eq!(
        parsed_check.selector,
        Some(CatalogSelector::Role("spec.aggregator".into()))
    );

    let check_bad_kind = json!({ "kind": "bad", "target": "spec.aggregator" });
    assert_eq!(
        PersonaCheckRequest::parse(&check_bad_kind)
            .unwrap_err()
            .code,
        codes::INVALID_REQUEST
    );

    // persona.flush
    let flush_bad_kind = json!({ "kind": "bad", "target": "spec.aggregator", "reason": "test" });
    assert_eq!(
        FlushRequest::parse(&flush_bad_kind).unwrap_err().code,
        codes::INVALID_REQUEST
    );
}

#[test]
fn material_defaults_to_agent_but_management_requires_unambiguous_selector() {
    let env = TestEnv::new("ac1-omitted-kind");
    let role = "spec.aggregator";

    // 1. persona.material: omitting `kind` takes the agent path. A bare string is the
    //    ambiguous target form and resolves under the agent grammar, where a dotted
    //    role id is not a valid identifier, so the request is refused as invalid
    //    rather than silently routed to the role loader.
    let req = json!({
        "context_version": "persona-context/v1",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "invocation_id": "inv-1" },
    });
    let outcome = dispatch_with_project(
        OP_MATERIAL,
        req,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        outcome["error"]["code"], "invalid_request",
        "omitted kind takes the agent path, whose id grammar refuses a dotted role id"
    );

    // With kind: "role", it takes the role path and succeeds:
    let role_req = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "invocation_id": "inv-2" },
    });
    let role_outcome = dispatch_with_project(
        OP_MATERIAL,
        role_req,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert!(
        role_outcome.get("bytes_utf8").is_some(),
        "role kind resolves at dispatch: {:?}",
        role_outcome
    );

    // Check does not guess which catalog an ambiguous bare target names.
    let check_omitted = json!({ "target": role });
    let check_outcome = dispatch_with_project(
        OP_CHECK,
        check_omitted,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(check_outcome["error"]["code"], "ambiguous_selector");

    // With kind: "role", persona.check checks roles/ and succeeds:
    let check_role = json!({
        "kind": "role",
        "target": role
    });
    let check_role_outcome = dispatch_with_project(
        OP_CHECK,
        check_role,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(check_role_outcome["roles"][0]["role"], role);
    assert_eq!(check_role_outcome["roles"][0]["status"], "valid");

    // Flush shares check's selector grammar and refuses the same ambiguity.
    let flush_omitted = json!({
        "target": role,
        "reason": "testing flush without kind"
    });
    let flush_outcome = dispatch_with_project(
        OP_FLUSH,
        flush_omitted,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        flush_outcome["error"]["code"], "ambiguous_selector",
        "omitted kind must not silently choose an activation target kind"
    );

    // With kind: "role", persona.flush returns persona_role_dispatch_resolved
    let flush_role = json!({
        "kind": "role",
        "target": role,
        "reason": "testing flush with role kind"
    });
    let flush_role_outcome = dispatch_with_project(
        OP_FLUSH,
        flush_role,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        flush_role_outcome["error"]["code"],
        codes::PERSONA_ROLE_DISPATCH_RESOLVED
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Built-in prompts ignore retired disk overrides; absent roles still refuse.
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn role_roots_and_embedded_base_resolution() {
    let env = TestEnv::new("ac2-roots");
    let ws = "ws-test";
    // Use an intentionally unregistered role ID so embedded definitions cannot affect
    // this test of authored-only resolution.
    let role = "foundation.authored.only";

    // embedded_base::find returns None in standard operation
    assert!(
        embedded_base::find(role).is_none(),
        "CR-M2: foundation slice ships no prompt bytes, find must return None"
    );

    // When role does not exist at any tier:
    let inputs = env.role_inputs(Some(ws));
    let layers = resolve_role_layers(&inputs, role).unwrap();
    assert!(layers.is_empty());

    let loaded_none = load_role(&inputs, role, None).unwrap();
    assert!(loaded_none.is_none());

    // Call persona.material with role kind when role has no layers -> unknown role error code
    let mat_req = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "invocation_id": "inv-absent" },
    });
    let mat_outcome = dispatch_with_project(
        OP_MATERIAL,
        mat_req,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        mat_outcome["error"]["code"],
        codes::PERSONA_UNKNOWN_ROLE,
        "role with no layer at any tier refuses with persona_unknown_role"
    );

    let role = "mason";
    let mut context = fixture_context(role);
    context["harness"]["capabilities"]["remote_runs"] = json!(false);
    context["contract"] = json!({"submit_tool": false});
    let render = || {
        let mut loaded = load_role(&inputs, role, None).unwrap().unwrap();
        prefrontal_core_module::persona::role::check::validate_captured_role(
            &mut loaded,
            "persona-context/v1",
            None,
        )
        .unwrap();
        assert_eq!(loaded.layer_origins, ["base"]);
        assert_eq!(loaded.capture.layers[0].tier, RoleTier::Base);
        loaded.render_material(&context).unwrap()
    };
    let baseline = render();
    assert!(baseline.contains("## Final result contract"));
    let source = standard_role_persona_md(role, "RETIRED DISK OVERRIDE");
    for path in [
        env.write_global_role(role, &source),
        env.write_workspace_role(ws, role, &source),
        env.write_project_role(role, &source),
    ] {
        std::fs::write(path.with_file_name("prompt.legacy.md"), "IGNORED").unwrap();
    }
    assert_eq!(render(), baseline);
    let checked =
        prefrontal_core_module::persona::role::check::check_role(&inputs, role, None).unwrap();
    assert_eq!(checked.layers, ["base"]);
    assert_eq!(
        prefrontal_core_module::persona::role::derive_resolution_scope(&inputs),
        format!(
            "(base, {}, workspace:{ws}, project:{})",
            env.home.join(".config/cortexkit/roles").display(),
            env.project.display(),
        )
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Role id character set validation enforces [a-z0-9._] before any path join
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn role_id_validation_refuses_invalid_characters_and_placeholders() {
    let env = TestEnv::new("ac3-id-val");
    let inputs = env.role_inputs(None);

    let invalid_ids = [
        "<lane>",
        "<...>",
        "sub/dir",
        "sub\\dir",
        "../escape",
        "../../etc/passwd",
        "spec-aggregator", // Hyphenated legacy seat name must be refused
        "spec-member",
        "role#1",
        "role?query",
        "ROLE",
        "role name",
        "",
        ".",
        "..",
        "role..path",
    ];

    for id in invalid_ids {
        assert!(
            !is_valid_role_id(id),
            "is_valid_role_id should refuse `{id}`"
        );

        let res = resolve_role_layers(&inputs, id);
        assert!(
            matches!(res, Err(RoleResolutionError::InvalidRoleId(_))),
            "resolve_role_layers must refuse `{id}` without hitting filesystem"
        );

        let load_res = load_role(&inputs, id, None);
        assert!(load_res.is_err(), "load_role must refuse `{id}`");
    }

    let valid_ids = [
        "spec.aggregator",
        "spec.member",
        "mason",
        "explore",
        "sidekick.planner",
        "sidekick.reader.answer",
        "custom.role",
        "role_1",
        "role.v2",
        "a",
        "z0.9_test",
    ];

    for id in valid_ids {
        assert!(
            is_valid_role_id(id),
            "is_valid_role_id should accept `{id}`"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// One captured source set per resolution (interleaving test)
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn one_captured_source_set_interleaving_edit_test() {
    let env = TestEnv::new("ac4-interleaving");
    let role = "foundation.capture";
    let inputs = env.role_inputs(None);
    let revisions = TestRoleRevisions::default();
    let initial_content = standard_role_persona_md(role, "Initial served role body.");
    revisions.set(role, &initial_content);
    let capture = capture_role_sources(&inputs, role).unwrap().unwrap();
    let loaded = prefrontal_core_module::persona::role::compose_role(capture, None).unwrap();

    let later_content = standard_role_persona_md(role, "Later embedded source.");
    revisions.set(role, &later_content);
    let prepared = prepare_role_revision(&inputs, &loaded).unwrap();
    let rendered = prepared.templates.render(&fixture_context(role)).unwrap();
    assert!(rendered.contains("Initial served role body."));
    assert!(!rendered.contains("Later embedded source."));
    let expected_layer_payload = LayerSourcePayload {
        schema: PERSONA_LAYER_SOURCE_V1.to_string(),
        tier: "registry".to_string(),
        logical_path: format!("roles/base/{role}"),
        files: vec![LayerFileDigest {
            logical_path: "PERSONA.md".to_string(),
            sha256: sha256_hex_bytes(initial_content.as_bytes()),
        }],
    };
    assert_eq!(
        prepared.payload.layers[0].sha256,
        expected_layer_payload.sha256()
    );
    assert_ne!(
        sha256_hex_bytes(initial_content.as_bytes()),
        sha256_hex_bytes(later_content.as_bytes())
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Persona.material resolves at dispatch time, never returns PERSONA_NO_ACTIVE_REVISION,
//      applies dispatch-unit short-circuit; persona.flush returns persona_role_dispatch_resolved.
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn material_call_time_resolution_and_dispatch_unit_short_circuit() {
    let env = TestEnv::new("ac5-short-circuit");
    let role = "spec.aggregator";
    let revisions = TestRoleRevisions::default();
    revisions.set(role, &standard_role_persona_md(role, "Prompt turn 1"));

    // Call 1: Turn 1 on session ses_alpha
    let mat_turn1 = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": "ses_alpha", "turn_id": "turn_1" },
    });
    let outcome1 = dispatch_with_project(
        OP_MATERIAL,
        mat_turn1,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert!(
        outcome1.get("bytes_utf8").is_some(),
        "turn 1 resolves successfully"
    );
    let bytes1 = outcome1["bytes_utf8"].as_str().unwrap().to_string();
    assert!(bytes1.contains("Prompt turn 1"));

    revisions.set(role, &standard_role_persona_md(role, "Prompt turn 2 edit"));

    // Call 2: Turn 2 on same session ses_alpha with distinct turn_id:
    let mat_turn2 = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": "ses_alpha", "turn_id": "turn_2" },
    });
    let outcome2 = dispatch_with_project(
        OP_MATERIAL,
        mat_turn2,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    let bytes2 = outcome2["bytes_utf8"].as_str().unwrap().to_string();
    assert_eq!(
        bytes1, bytes2,
        "turn 2 must serve identical bytes despite the new embedded revision"
    );
    assert_eq!(
        outcome1["material_hash"], outcome2["material_hash"],
        "material identity must be identical"
    );

    // Call 3: Turn 3 on same session ses_alpha:
    let mat_turn3 = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": "ses_alpha", "turn_id": "turn_3" },
    });
    let outcome3 = dispatch_with_project(
        OP_MATERIAL,
        mat_turn3,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(bytes1, outcome3["bytes_utf8"].as_str().unwrap());

    // Call 4: Fresh session ses_beta -> re-resolves and picks up the edit!
    let mat_fresh = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "session_id": "ses_beta", "turn_id": "turn_1" },
    });
    let outcome_fresh = dispatch_with_project(
        OP_MATERIAL,
        mat_fresh,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    let bytes_fresh = outcome_fresh["bytes_utf8"].as_str().unwrap();
    assert!(
        bytes_fresh.contains("Prompt turn 2 edit"),
        "fresh dispatch unit resolves the new embedded revision"
    );

    // persona.flush on role returns persona_role_dispatch_resolved
    let flush_req = json!({
        "kind": "role",
        "target": role,
        "reason": "testing flush on role"
    });
    let flush_outcome = dispatch_with_project(
        OP_FLUSH,
        flush_req,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        flush_outcome["error"]["code"],
        codes::PERSONA_ROLE_DISPATCH_RESOLVED
    );
    assert!(
        flush_outcome["error"]["message"]
            .as_str()
            .unwrap()
            .contains("dispatch-time"),
        "flush refusal must name dispatch-time resolution"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Unauthenticated on absent session identity
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn unauthenticated_on_absent_session_identity() {
    let env = TestEnv::new("ac6-auth");
    let role = "spec.aggregator";

    // 1. persona.material without identity:
    let mat_req = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "invocation_id": "inv-no-auth" },
    });
    let mat_outcome = dispatch_with_project(
        OP_MATERIAL,
        mat_req,
        None, // No session identity!
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        mat_outcome["error"]["code"],
        codes::UNAUTHENTICATED,
        "persona.material without identity must answer unauthenticated"
    );

    // 2. persona.check without identity:
    let check_req = json!({ "kind": "role", "target": role });
    let check_outcome = dispatch_with_project(
        OP_CHECK,
        check_req,
        None,
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        check_outcome["error"]["code"],
        codes::UNAUTHENTICATED,
        "persona.check without identity must answer unauthenticated"
    );

    // 3. persona.flush without identity:
    let flush_req = json!({
        "kind": "role",
        "target": role,
        "reason": "no auth flush"
    });
    let flush_outcome = dispatch_with_project(
        OP_FLUSH,
        flush_req,
        None,
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        flush_outcome["error"]["code"],
        codes::UNAUTHENTICATED,
        "persona.flush without identity must answer unauthenticated"
    );

    // When identity IS present but not authorized, persona_unauthorized is reserved:
    let non_op_actor = AuthenticatedActor {
        session_id: "unauthorized_agent_session".to_string(),
        person: false,
    };
    let unauth_flush = json!({
        "selector": "global",
        "reason": "unauthorized global flush"
    });
    let unauth_outcome = dispatch_with_project(
        OP_FLUSH,
        unauth_flush,
        Some(non_op_actor),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        unauth_outcome["error"]["code"],
        codes::PERSONA_UNAUTHORIZED,
        "present identity lacking authority answers persona_unauthorized"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Embedded prompts reject the em dash (U+2014).
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn typographic_rejection_applies_to_embedded_base() {
    let env = TestEnv::new("ac7-typographic");
    let role = "spec.aggregator";
    assert_eq!(
        REJECTED_CHARACTER, '\u{2014}',
        "rejected character is U+2014 em-dash"
    );

    let inputs = env.role_inputs(None);
    let base_with_emdash: &'static str = Box::leak(
        standard_role_persona_md(
            role,
            &format!("Embedded base with forbidden {REJECTED_CHARACTER} em-dash"),
        )
        .into_boxed_str(),
    );

    with_test_embedded_role(role, base_with_emdash, || {
        let base_load_err = load_role(&inputs, role, None).unwrap_err();
        assert_eq!(
            base_load_err.code,
            codes::PERSONA_TEXT_FORBIDDEN_CHAR,
            "CR-M1: embedded base layer with U+2014 must be rejected (no exemption)"
        );
    });
}

// ─────────────────────────────────────────────────────────────────────────────
// Ledger plumbing and literal serialization test
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn literal_serialization_and_ledger_plumbing() {
    // 1. Pin literal error codes:
    assert_eq!(codes::PERSONA_ROLE_UNRESOLVED, "persona_role_unresolved");
    assert_eq!(
        codes::PERSONA_ROLE_DISPATCH_RESOLVED,
        "persona_role_dispatch_resolved"
    );
    assert_eq!(
        codes::PERSONA_ROLE_PIN_CONTRACT_STALE,
        "persona_role_pin_contract_stale"
    );
    assert_eq!(codes::ROLE_DYNAMIC_MATERIAL, "role_dynamic_material");

    // 2. Pin the 7 persisted leg field names:
    assert_eq!(
        PERSISTED_LEG_FIELD_NAMES,
        [
            "source_revision_hash",
            "top_tier",
            "context_hash",
            "contract_hash",
            "rendered_digest",
            "persona_kind",
            "role_id",
        ]
    );

    // Verify LegIdentity serialization shape:
    let leg = LegIdentity::new(
        "s_hash_1",
        "base",
        "ctx_hash_1",
        None, // No derived contract -> empty string
        "digest_1",
        PersonaKind::Role,
        "spec.aggregator",
    );
    let leg_json = serde_json::to_value(&leg).unwrap();
    let leg_map = leg_json.as_object().unwrap();
    assert_eq!(leg_map.len(), 7);
    for name in PERSISTED_LEG_FIELD_NAMES {
        assert!(leg_map.contains_key(name), "leg must contain {name}");
        assert!(!leg_map[name].is_null(), "{name} must be non-null");
    }
    assert_eq!(
        leg.contract_hash, "",
        "contract_hash must be empty string when absent"
    );
    assert_eq!(leg_json["contract_hash"], "");

    // 3. Pin the 9 attempted_resolution field names:
    assert_eq!(
        ATTEMPTED_RESOLUTION_FIELD_NAMES,
        [
            "role_id",
            "persona_kind",
            "resolution_scope",
            "failure_stage",
            "source_revision_hash",
            "top_tier",
            "context_hash",
            "contract_hash",
            "rendered_digest",
        ]
    );

    let attempt = AttemptedResolution {
        role_id: "spec.aggregator".to_string(),
        persona_kind: PersonaKind::Role,
        resolution_scope: "(base)".to_string(),
        failure_stage: FailureStage::TransportUnavailable,
        source_revision_hash: None,
        top_tier: None,
        context_hash: None,
        contract_hash: None,
        rendered_digest: None,
    };
    let attempt_json = serde_json::to_value(&attempt).unwrap();
    let attempt_map = attempt_json.as_object().unwrap();
    assert_eq!(attempt_map.len(), 9);
    for name in ATTEMPTED_RESOLUTION_FIELD_NAMES {
        assert!(
            attempt_map.contains_key(name),
            "attempted_resolution must contain {name}"
        );
    }

    // 4. FailureStage variants: exactly 3, source_render absent:
    let failure_stages = FailureStage::ALL
        .iter()
        .map(|s| s.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        failure_stages,
        ["transport_unavailable", "context_parse", "base_render"]
    );
    assert!(
        !failure_stages.contains(&"source_render"),
        "source_render must be strictly absent from failure_stage"
    );

    // 5. Request field `kind` values: "agent" and "role":
    assert_eq!(PersonaKind::Agent.as_str(), "agent");
    assert_eq!(PersonaKind::Role.as_str(), "role");
    assert_eq!(
        serde_json::to_value(PersonaKind::Agent).unwrap(),
        json!("agent")
    );
    assert_eq!(
        serde_json::to_value(PersonaKind::Role).unwrap(),
        json!("role")
    );

    // 6. Two top_tier sets as separate literal sets:
    assert_eq!(ROLE_TOP_TIERS, ["base", "global", "workspace", "project"]);
    assert_eq!(
        AGENT_TOP_TIERS,
        ["registry", "global", "workspace", "project", "agent"]
    );
    assert!(
        !AGENT_TOP_TIERS.contains(&"base"),
        "base must be strictly absent from agent top_tier set"
    );

    // 7. A role whose only contributing layer is embedded base serializes `base`:
    let env = TestEnv::new("ac9-embedded-base-tier");
    let role = "spec.aggregator";
    let inputs = env.role_inputs(None);

    let base_prompt: &'static str =
        Box::leak(standard_role_persona_md(role, "Only embedded base prompt.").into_boxed_str());

    with_test_embedded_role(role, base_prompt, || {
        let loaded = load_role(&inputs, role, None).unwrap().unwrap();
        assert_eq!(loaded.capture.layers.len(), 1);
        let top_tier = loaded.capture.layers.last().unwrap().tier;
        assert_eq!(top_tier, RoleTier::Base);
        assert_eq!(top_tier.as_str(), "base");
        assert_eq!(serde_json::to_value(top_tier).unwrap(), json!("base"));
    });
}

// Included fragments change revision identity and cannot resolve outside their role bundle.

// A Unix file symlink must not redirect a review include outside the bundle.
// A Unix directory symlink must not redirect a review include outside the bundle.
// The bundle path is a Unix directory symlink to the real bundle.
// ─────────────────────────────────────────────────────────────────────────────
// Live dispatch wiring for material, check, and flush
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn live_dispatch_wiring() {
    let env = TestEnv::new("ac10-crm3-wiring");
    let role = "spec.aggregator";

    // 1. Live persona.material dispatch:
    let mat_req = json!({
        "context_version": "persona-context/v1",
        "kind": "role",
        "target": role,
        "context": fixture_context(role),
        "correlation": { "invocation_id": "inv-crm3" },
    });
    let mat_result = dispatch_with_project(
        OP_MATERIAL,
        mat_req,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert!(
        mat_result.get("bytes_utf8").is_some(),
        "persona.material reached role path: {:?}",
        mat_result
    );

    // 2. Live persona.check dispatch:
    let check_req = json!({
        "kind": "role",
        "target": role,
    });
    let check_result = dispatch_with_project(
        OP_CHECK,
        check_req,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(check_result["roles"][0]["role"], role);
    assert_eq!(check_result["roles"][0]["status"], "valid");

    // 3. Live persona.flush dispatch:
    let flush_req = json!({
        "kind": "role",
        "target": role,
        "reason": "live flush test"
    });
    let flush_result = dispatch_with_project(
        OP_FLUSH,
        flush_req,
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(
        flush_result["error"]["code"],
        codes::PERSONA_ROLE_DISPATCH_RESOLVED
    );
}
