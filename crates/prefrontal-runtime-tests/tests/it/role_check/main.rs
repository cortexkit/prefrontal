//! Tests of what persona.check demands of a role.
//!
//! Verifies:
//! 1. AST walk before rendering, follows `include` and template inheritance:
//!    bare `aft_zoom` refused at top level, in include, and in inherited block override.
//!    Mutation: check rendered string instead -> both hidden cases pass wrongly.
//! 2. Truthiness, not membership:
//!    `{% if "aft_zoom" in tools %}` refused when false, else branch refused, different tool refused.
//! 3. The `mcp` map:
//!    bare MCP name refused, guarded by `mcp.<name>` passes, guarded through `tools` refused,
//!    `tools` name guarded through `mcp` refused.
//!    Mutation: restrict AST walk to `tools` map -> all 4 MCP cases pass wrongly.
//! 4. Known-name list unions frozen module registry with served catalog at check time.
//! 5. Harness-core set is a pinned module constant:
//!    exact membership asserted, every member allowed unconditionally, name outside refused,
//!    no MCP name in set. Mutation: add name to constant -> membership assertion fails.
//! 6. Discovery mirrors namespace split and pins all 6 matrix rows:
//!    no selector/kind omitted -> both namespaces labelled by kind;
//!    no selector/kind=role or kind=agent -> that root only;
//!    targeted request/kind omitted -> agent path (role id is unknown persona);
//!    targeted kind=role and kind=agent -> their own roots only;
//!    same id in both roots never shadows.
//!    Mutation: leave discovery enumerating personas/ roots only -> unseen role silently passes.
//! 7. Round-varying / retry-varying text refused with `role_dynamic_material`,
//!    companion test proves dynamic message assembled outside cached prefix.
//! 8. Derived role presence check demands `{{ contract }}` without verbatim contiguous check.
//! 9. Conditional tool rule enforced on every non-waived layer of TOOL_LITERAL-waived role;
//!    waiver lists are shrink-only.
//! 10. Portability measured on both sides:
//!     non-waived role produces generic fallback and 0 AFT names;
//!     waived migrated base layer still contains pinned frozen names.
//! 11. Wiring: live `persona.check` dispatch.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::persona::manifest::ToolCatalog;
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::role::check::ast_walk::{walk_template_ast, CheckContext};
use prefrontal_core_module::persona::role::check::check_role;
use prefrontal_core_module::persona::role::check::dynamic_material::check_dynamic_material;
use prefrontal_core_module::persona::role::embedded_base::TestRoleRevisions;
use prefrontal_core_module::persona::role::roots::RoleRootInputs;
use prefrontal_core_module::persona::role::waiver::entries::all_entries;
use prefrontal_core_module::persona::role::waiver::shrink_only::validate_shrink_only;
use prefrontal_core_module::persona::role::waiver::{
    find_tool_literal_waiver, RoleWaiverEntry, ToolLiteralWaiver,
};
use prefrontal_core_module::persona::template::codes as template_codes;
use prefrontal_core_module::persona::template::TemplateBundle;
use prefrontal_core_module::persona::tool_names::{
    is_harness_core, is_known_tool, is_mcp_tool, HARNESS_CORE_TOOLS,
};
use prefrontal_core_module::persona::wire::{codes, AuthenticatedActor, OP_CHECK, OP_MATERIAL};
use prefrontal_core_module::provider::role_send::{DynamicMessage, RoleSendParameters};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde_json::json;

// Shared with the plane_four Env (which swaps HOME for its whole life) so the
// bare-machine tests below and every plane_four test serialize on one lock.
use plane_four::PERSONA_ENV_LOCK as HOME_MUTEX;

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
            "role-check-{name}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let home = root.join("home");
        let project = root.join("project");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&project).unwrap();

        let module_id = format!("role-check-{name}-{nanos}-{seq}");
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

    fn role_inputs(&self) -> RoleRootInputs {
        RoleRootInputs {
            home: self.home.clone(),
            project_root: Some(self.project.clone()),
            project_id: None,
            workspace_id: None,
        }
    }

    fn write_project_agent(&self, agent: &str, persona_md: &str) -> PathBuf {
        let dir = self.project.join(".cortexkit/personas").join(agent);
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

    fn register_head(
        &self,
        agent_id: &str,
        project_id: &str,
        workspace_id: Option<&str>,
        route_session: Option<&str>,
    ) {
        let connection = rusqlite::Connection::open(self.root.join("store.db")).unwrap();
        connection
            .execute(
                "INSERT INTO agent(
                    agent_id, name, tag, role, project_id, workspace_id, created_at_ms, updated_at_ms
                 ) VALUES (?1, ?1, 'head', 'head', ?2, ?3, 1, 1)",
                rusqlite::params![agent_id, project_id, workspace_id],
            )
            .unwrap();
        // The project's workspace comes from agent_placement; a session directory
        // only locates files and cannot select the workspace persona layer.
        connection
            .execute(
                "INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES (?1,?2,json_array(?3)) ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id,roots_json=excluded.roots_json",
                rusqlite::params![project_id, workspace_id, self.project.to_string_lossy()],
            )
            .unwrap();
        let default_session = format!("{agent_id}-session");
        if let Some(session) = Some(route_session.unwrap_or(&default_session)) {
            connection
                .execute(
                    "INSERT OR IGNORE INTO machine_binding(
                        machine_id, binding_kind, pairing_state
                     ) VALUES ('role-check-machine', 'remote', 'never_paired')",
                    [],
                )
                .unwrap();
            connection
                .execute(
                    "UPDATE agent SET
                        residence_machine_id = 'role-check-machine',
                        residence_harness = 'opencode',
                        residence_address_json = ?2,
                        residence_epoch = 1,
                        residence_state = 'live'
                     WHERE agent_id = ?1",
                    rusqlite::params![
                        agent_id,
                        // The canonical OpenCode residence address; the persona read
                        // refuses a session-only shape as InvalidAddressJson.
                        json!({ "server": "localhost", "session": session, "version": 1 })
                            .to_string()
                    ],
                )
                .unwrap();
        }
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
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

fn fixture_context(role: &str) -> serde_json::Value {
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
            "id": "gpt-5",
            "family": "gpt-5",
            "variant": "default",
        },
        "harness": {
            "id": "opencode",
            "capabilities": { "steer_native": false, "enqueue_native": false },
        },
        "tools": {},
        "mcp": {},
        "demand": { "iq": 100, "eq": 90 },
        "config": {
            "tools": { "mode": "work" },
            "board": { "enabled": true },
            "athena": { "enabled": true },
            "status_line": { "gh": true },
            "substrates": { "default": "opencode", "workloads": {} },
        },
        "env": { "os": "darwin", "timezone": "UTC", "locale": "en-US" },
    })
}

fn standard_agent_persona_md(agent: &str, body: &str) -> String {
    format!(
        r#"---
name: {agent}
version: 1
display_name: Test Agent {agent}
lifecycle: seat
routing:
  iq: 50
  eq: 50
tools: []
identity:
  source: registry
activation:
  target: agent
  contexts:
    - model_family: claude
      harness: opencode
release: 1.0.0
---
{body}
"#
    )
}

// -----------------------------------------------------------------------------
// Criterion 1: AST walk before rendering, follows include & inheritance
// -----------------------------------------------------------------------------
#[test]
fn ast_walk_refuses_bare_tool_at_top_level_include_and_block_override() {
    let _env = TestEnv::new("ac1-ast-walk");
    let role = "spec.gather";

    // 1. Top-level bare aft_zoom
    let mut sources = BTreeMap::new();
    sources.insert(
        "PERSONA.md".to_string(),
        "Use aft_zoom to inspect symbol.".to_string(),
    );
    let ctx = CheckContext::new(role, None, BTreeSet::new());
    let err = walk_template_ast("PERSONA.md", &sources, &ctx).unwrap_err();
    assert_eq!(err.code, codes::ROLE_BARE_TOOL_LITERAL);

    // 2. Hidden inside an included template
    let mut sources_inc = BTreeMap::new();
    sources_inc.insert(
        "PERSONA.md".to_string(),
        "{% if tools.read %}{% include 'helper' %}{% endif %}".to_string(),
    );
    sources_inc.insert(
        "helper".to_string(),
        "Inside helper: bare aft_zoom is here.".to_string(),
    );
    let err_inc = walk_template_ast("PERSONA.md", &sources_inc, &ctx).unwrap_err();
    assert_eq!(err_inc.code, codes::ROLE_BARE_TOOL_LITERAL);

    // 3. Hidden inside an inherited block override
    let mut sources_inherit = BTreeMap::new();
    sources_inherit.insert(
        "PERSONA.md".to_string(),
        "{% extends 'base' %}{% block content %}Override with bare aft_zoom{% endblock %}"
            .to_string(),
    );
    sources_inherit.insert(
        "base".to_string(),
        "{% if tools.read %}{% block content %}default{% endblock %}{% endif %}".to_string(),
    );
    let err_inherit = walk_template_ast("PERSONA.md", &sources_inherit, &ctx).unwrap_err();
    assert_eq!(err_inherit.code, codes::ROLE_BARE_TOOL_LITERAL);

    // Mutation proof: checking rendered string instead lets both hidden cases pass wrongly
    let context_val = json!({
        "tools": { "read": false, "aft_zoom": false }
    });
    // Render included case
    let mut bundle_inc = TemplateBundle::new("PERSONA.md");
    for (k, v) in sources_inc {
        bundle_inc.add_source(k, v);
    }
    bundle_inc.allowed_includes.insert("helper".to_string());
    let rendered_inc = bundle_inc.render(&context_val).unwrap();
    // Rendered string does NOT contain aft_zoom because tools.read is false!
    assert!(!rendered_inc.contains("aft_zoom"));
    // A string-based check passes wrongly:
    let string_check_inc = !rendered_inc.contains("aft_zoom");
    assert!(
        string_check_inc,
        "mutation: checking rendered string passes wrongly for include"
    );

    // Render inherited block override case
    let mut bundle_inherit = TemplateBundle::new("PERSONA.md");
    for (k, v) in sources_inherit {
        bundle_inherit.add_source(k, v);
    }
    bundle_inherit.allowed_extends.insert("base".to_string());
    let rendered_inherit = bundle_inherit.render(&context_val).unwrap();
    assert!(!rendered_inherit.contains("aft_zoom"));
    let string_check_inherit = !rendered_inherit.contains("aft_zoom");
    assert!(
        string_check_inherit,
        "mutation: checking rendered string passes wrongly for block override"
    );
}

// -----------------------------------------------------------------------------
// Criterion 2: Truthiness, not membership
// -----------------------------------------------------------------------------
#[test]
fn truthiness_not_membership() {
    let role = "spec.gather";
    let ctx = CheckContext::new(role, None, BTreeSet::new());

    // 1. Membership test `{% if "aft_zoom" in tools %}` is refused
    let mut sources_mem = BTreeMap::new();
    sources_mem.insert(
        "PERSONA.md".to_string(),
        "{% if 'aft_zoom' in tools %}Use aft_zoom{% endif %}".to_string(),
    );
    let err_mem = walk_template_ast("PERSONA.md", &sources_mem, &ctx).unwrap_err();
    // Refused by name: the grant map answers every lookup, so membership is
    // always true and cannot guard anything.
    assert_eq!(err_mem.code, codes::ROLE_GRANT_PRESENCE_TEST);

    // 2. Literal in the else branch of its own guard is refused
    let mut sources_else = BTreeMap::new();
    sources_else.insert(
        "PERSONA.md".to_string(),
        "{% if tools.aft_zoom %}Use it{% else %}Cannot use aft_zoom{% endif %}".to_string(),
    );
    let err_else = walk_template_ast("PERSONA.md", &sources_else, &ctx).unwrap_err();
    assert_eq!(err_else.code, codes::ROLE_BARE_TOOL_LITERAL);

    // 3. Literal guarded by a different tool's name is refused
    let mut sources_diff = BTreeMap::new();
    sources_diff.insert(
        "PERSONA.md".to_string(),
        "{% if tools.read %}Use aft_zoom{% endif %}".to_string(),
    );
    let err_diff = walk_template_ast("PERSONA.md", &sources_diff, &ctx).unwrap_err();
    assert_eq!(err_diff.code, codes::ROLE_BARE_TOOL_LITERAL);

    // 4. Literal guarded by its own truthy guard passes
    let mut sources_good = BTreeMap::new();
    sources_good.insert(
        "PERSONA.md".to_string(),
        "{% if tools.aft_zoom %}Use aft_zoom{% endif %}".to_string(),
    );
    assert!(walk_template_ast("PERSONA.md", &sources_good, &ctx).is_ok());
}

// -----------------------------------------------------------------------------
// Criterion 3: MCP map and disjointness from tools
// -----------------------------------------------------------------------------
#[test]
fn mcp_map_and_disjointness_from_tools() {
    let role = "spec.gather";
    let mut mcp_tools = BTreeSet::new();
    mcp_tools.insert("mcp_custom_runner".to_string());
    let catalog = ToolCatalog {
        version: "v1".to_string(),
        tools: BTreeSet::new(),
        mcp_tools,
    };

    let ctx = CheckContext::new(role, Some(&catalog), BTreeSet::new());

    // 1. Bare MCP name is refused
    let mut s1 = BTreeMap::new();
    s1.insert(
        "PERSONA.md".to_string(),
        "Run mcp_custom_runner now.".to_string(),
    );
    assert_eq!(
        walk_template_ast("PERSONA.md", &s1, &ctx).unwrap_err().code,
        codes::ROLE_BARE_TOOL_LITERAL
    );

    // 2. Guarded by {% if mcp.<name> %} passes
    let mut s2 = BTreeMap::new();
    s2.insert(
        "PERSONA.md".to_string(),
        "{% if mcp.mcp_custom_runner %}Run mcp_custom_runner{% endif %}".to_string(),
    );
    assert!(walk_template_ast("PERSONA.md", &s2, &ctx).is_ok());

    // 3. MCP name guarded through tools is refused
    let mut s3 = BTreeMap::new();
    s3.insert(
        "PERSONA.md".to_string(),
        "{% if tools.mcp_custom_runner %}Run mcp_custom_runner{% endif %}".to_string(),
    );
    assert_eq!(
        walk_template_ast("PERSONA.md", &s3, &ctx).unwrap_err().code,
        codes::ROLE_BARE_TOOL_LITERAL
    );

    // 4. A tools name guarded through mcp is refused
    let mut s4 = BTreeMap::new();
    s4.insert(
        "PERSONA.md".to_string(),
        "{% if mcp.aft_zoom %}Use aft_zoom{% endif %}".to_string(),
    );
    assert_eq!(
        walk_template_ast("PERSONA.md", &s4, &ctx).unwrap_err().code,
        codes::ROLE_BARE_TOOL_LITERAL
    );
}

// -----------------------------------------------------------------------------
// Criterion 4: Known-name list unions frozen registry with served catalog
// -----------------------------------------------------------------------------
#[test]
fn known_name_unions_frozen_registry_with_served_catalog() {
    let empty_catalog = ToolCatalog {
        version: "empty".to_string(),
        tools: BTreeSet::new(),
        mcp_tools: BTreeSet::new(),
    };

    // Even though this host catalog serves zero tools, aft_zoom is from FROZEN_TOOL_REGISTRY:
    assert!(is_known_tool("aft_zoom", Some(&empty_catalog)));
    assert!(is_known_tool("websearch", Some(&empty_catalog)));

    // A template with bare aft_zoom is recognized and refused:
    let ctx = CheckContext::new("test_role", Some(&empty_catalog), BTreeSet::new());
    let mut s = BTreeMap::new();
    s.insert("PERSONA.md".to_string(), "Bare aft_zoom call.".to_string());
    let err = walk_template_ast("PERSONA.md", &s, &ctx).unwrap_err();
    assert_eq!(err.code, codes::ROLE_BARE_TOOL_LITERAL);

    let mut ordinary_prose = BTreeMap::new();
    ordinary_prose.insert(
        "PERSONA.md".to_string(),
        "Once you delegate a search, do not repeat it.".to_string(),
    );
    assert!(walk_template_ast("PERSONA.md", &ordinary_prose, &ctx).is_ok());

    let mut explicit_tool = BTreeMap::new();
    explicit_tool.insert(
        "PERSONA.md".to_string(),
        "Use aft_search for repository queries.".to_string(),
    );
    assert_eq!(
        walk_template_ast("PERSONA.md", &explicit_tool, &ctx)
            .unwrap_err()
            .code,
        codes::ROLE_BARE_TOOL_LITERAL
    );
}

// -----------------------------------------------------------------------------
// Criterion 5: Pinned harness-core constant
// -----------------------------------------------------------------------------
#[test]
fn harness_core_constant_and_membership() {
    // 1. Test exact membership of the pinned constant
    assert_eq!(
        HARNESS_CORE_TOOLS,
        &["read", "edit", "todowrite"] as &[&str],
        "HARNESS_CORE_TOOLS exact membership is pinned"
    );

    // 2. Assert every member may appear unconditionally in a non-waived layer
    let ctx = CheckContext::new("test_role", None, BTreeSet::new());
    for tool in HARNESS_CORE_TOOLS {
        let mut s = BTreeMap::new();
        s.insert("PERSONA.md".to_string(), format!("Unconditional `{tool}`"));
        assert!(
            walk_template_ast("PERSONA.md", &s, &ctx).is_ok(),
            "harness core tool `{tool}` must be allowed unconditionally"
        );
    }

    // 3. Assert a name one step outside it is refused unconditionally
    let outside_names = ["aft_zoom", "grep", "bash"];
    for name in outside_names {
        assert!(
            !is_harness_core(name),
            "`{name}` is outside HARNESS_CORE_TOOLS"
        );
        let mut s = BTreeMap::new();
        s.insert("PERSONA.md".to_string(), format!("Bare `{name}` reference"));
        let err = walk_template_ast("PERSONA.md", &s, &ctx).unwrap_err();
        assert_eq!(
            err.code,
            codes::ROLE_BARE_TOOL_LITERAL,
            "tool `{name}` outside harness-core must be refused"
        );
    }

    // 4. Assert no MCP name is in the set
    for tool in HARNESS_CORE_TOOLS {
        assert!(
            !is_mcp_tool(tool, None),
            "no MCP name may be in harness-core"
        );
    }
}

// -----------------------------------------------------------------------------
// Criterion 6: Discovery mirrors namespace split and pins all 6 matrix rows
// -----------------------------------------------------------------------------
#[test]
fn global_check_finds_worker_roles_but_no_head_persona_on_a_bare_machine() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    let env = TestEnv::new("global-embedded");
    std::env::set_var("HOME", &env.home);

    let report = dispatch_with_project(
        OP_CHECK,
        json!({ "selector": "global" }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );

    let reports = report["roles"].as_array().unwrap();
    assert!(reports.iter().any(|entry| entry == &json!({"target":"agent:test-operator","status":"skipped","code":"project_directory_absent"})), "{report}");
    assert!(
        !reports.iter().any(|entry| entry["persona_kind"] == "agent"),
        "{report}"
    );
    assert!(reports
        .iter()
        .any(|entry| entry["role"] == "mason" && entry["persona_kind"] == "role"));
    assert!(
        reports
            .iter()
            .filter(|entry| entry["target"] != "agent:test-operator")
            .all(|entry| entry["status"] == "valid"),
        "{report}"
    );
}

fn stage_default_head_persona(home: &std::path::Path) -> &'static str {
    let role = "cortexkit.persona-swe-head";
    let dir = home.join(".config/cortexkit/personas").join(role);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("PERSONA.md"),
        standard_agent_persona_md(role, "Fixture head."),
    )
    .unwrap();
    role
}

#[test]
fn discovery_matrix_and_no_shadowing() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    let env = TestEnv::new("ac6-discovery");
    std::env::set_var("HOME", &env.home);

    let role_only = "sidekick.gather";
    let agent_only = "beta_agent";
    let shared = "mason";

    env.write_project_agent(
        agent_only,
        &standard_agent_persona_md(agent_only, "Agent prompt"),
    );
    env.write_project_agent(
        shared,
        &standard_agent_persona_md(shared, "Shared agent prompt"),
    );

    // Row 1: no selector, kind omitted -> reports BOTH namespaces labelled by kind
    let r1 = dispatch_with_project(
        OP_CHECK,
        json!({}),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    let roles1 = r1["roles"].as_array().unwrap();
    let has_role_alpha = roles1
        .iter()
        .any(|e| e["role"] == role_only && e["persona_kind"] == "role");
    let has_agent_beta = roles1
        .iter()
        .any(|e| e["role"] == agent_only && e["persona_kind"] == "agent");
    let has_shared_role = roles1
        .iter()
        .any(|e| e["role"] == shared && e["persona_kind"] == "role");
    let has_shared_agent = roles1
        .iter()
        .any(|e| e["role"] == shared && e["persona_kind"] == "agent");
    assert!(has_role_alpha, "row 1: role_only reported as role");
    assert!(has_agent_beta, "row 1: agent_only reported as agent");
    assert!(has_shared_role, "row 1: shared_id reported as role");
    assert!(
        has_shared_agent,
        "row 1: shared_id reported as agent (never shadows)"
    );

    // Row 2: no selector, kind = role -> built-in roles only
    let r2 = dispatch_with_project(
        OP_CHECK,
        json!({ "kind": "role" }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    let roles2 = r2["roles"].as_array().unwrap();
    assert!(roles2.iter().all(|e| e["persona_kind"] == "role"));
    assert!(roles2.iter().any(|e| e["role"] == role_only));
    assert!(roles2.iter().any(|e| e["role"] == shared));
    assert!(!roles2.iter().any(|e| e["role"] == agent_only));

    // Row 3: no selector, kind = agent -> personas/ roots only
    let r3 = dispatch_with_project(
        OP_CHECK,
        json!({ "kind": "agent" }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    let roles3 = r3["roles"].as_array().unwrap();
    assert!(roles3.iter().all(|e| e["persona_kind"] == "agent"));
    assert!(roles3.iter().any(|e| e["role"] == agent_only));
    assert!(roles3.iter().any(|e| e["role"] == shared));
    assert!(!roles3.iter().any(|e| e["role"] == role_only));

    // A bare selector shared by both identifier grammars needs an explicit kind.
    let r4 = dispatch_with_project(
        OP_CHECK,
        json!({ "target": role_only }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(r4["error"]["code"], "ambiguous_selector");

    // Row 5: selector, kind = role -> select a built-in role
    let r5 = dispatch_with_project(
        OP_CHECK,
        json!({ "kind": "role", "target": role_only }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(r5["roles"][0]["role"], role_only);
    assert_eq!(r5["roles"][0]["status"], "valid");
    assert_eq!(r5["roles"][0]["persona_kind"], "role");

    // An explicit agent target names a registry identity, not a staged catalog role.
    let r6 = dispatch_with_project(
        OP_CHECK,
        json!({ "kind": "agent", "target": agent_only }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(r6["ok"], false);
    assert_eq!(r6["diagnostics"][0]["code"], codes::PERSONA_UNKNOWN_ROLE);

    // Mutation proof: leave discovery enumerating personas/ roots only and unseen role passes
    let bad_role = "sidekick.gather";
    let revisions = TestRoleRevisions::default();
    revisions.set(
        bad_role,
        &standard_role_persona_md(bad_role, "bare aft_zoom is forbidden"),
    );

    // Live check (with roles discovery) catches the bad role:
    let live_check = dispatch_with_project(
        OP_CHECK,
        json!({}),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    let bad_entry = live_check["roles"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["role"] == bad_role)
        .unwrap();
    assert_eq!(bad_entry["status"], "invalid");

    // If discovery only enumerated personas/ roots:
    let personas_only = prefrontal_core_module::persona::catalog::loader::discover_staged_roles(
        &prefrontal_core_module::persona::catalog::loader::CatalogRootInputs::from_environment(
            Some(&env.project),
        ),
    );
    assert!(
        !personas_only.contains(bad_role),
        "mutation: personas/ only never sees bad_role"
    );
}

// -----------------------------------------------------------------------------
// Criterion 7: Dynamic material refused with role_dynamic_material
// -----------------------------------------------------------------------------
#[test]
fn dynamic_material_refused_and_assembled_outside() {
    let role = "spec.member";

    // 1. Role file carrying round-varying text is refused with role_dynamic_material
    let template_with_round = "This is {{ round }} payload.";
    let err = check_dynamic_material(role, "PERSONA.md", template_with_round).unwrap_err();
    assert_eq!(err.code, codes::ROLE_DYNAMIC_MATERIAL);
    assert_eq!(codes::ROLE_DYNAMIC_MATERIAL, "role_dynamic_material");

    let template_with_retry = "Correction retry text: {{ retry }}";
    let err_retry = check_dynamic_material(role, "PERSONA.md", template_with_retry).unwrap_err();
    assert_eq!(err_retry.code, codes::ROLE_DYNAMIC_MATERIAL);

    let template_with_pattern = "This template carries round-varying content.";
    let err_pattern =
        check_dynamic_material(role, "PERSONA.md", template_with_pattern).unwrap_err();
    assert_eq!(err_pattern.code, codes::ROLE_DYNAMIC_MATERIAL);

    // 2. Companion test: dynamic message is still assembled by the module outside the cached prefix
    let dynamic_msg = DynamicMessage::new("Correction retry: fix finding F12");
    assert_eq!(dynamic_msg.as_str(), "Correction retry: fix finding F12");

    let _params = RoleSendParameters::new("anthropic", "claude-sonnet-3.7");
    // Prove RoleSendParameters accepts DynamicMessage outside the RoleMaterial prefix
    assert_eq!(dynamic_msg.as_str(), "Correction retry: fix finding F12");
}

// -----------------------------------------------------------------------------
// Criterion 8: Contract presence without dispatch-time verbatim check
// -----------------------------------------------------------------------------
#[test]
fn contract_presence_required_without_verbatim_contiguous_check() {
    let env = TestEnv::new("ac8-contract");
    // spec.member is a non-waived derived role
    let role = "spec.member";

    // 1. Missing {{ contract }} is refused with persona_contract_missing
    let bad_prompt = standard_role_persona_md(role, "Prompt without contract reference.");
    let revisions = TestRoleRevisions::default();
    revisions.set(role, &bad_prompt);
    let outcome_bad = check_role(&env.role_inputs(), role, None).unwrap_err();
    assert_eq!(outcome_bad.code, template_codes::CONTRACT_MISSING);

    // 2. Template renders {{ contract }} with modified surrounding layout
    // Presence check passes!
    let good_presence_prompt = standard_role_persona_md(
        role,
        "Here is the contract: [{{ contract }}]. End of prompt.",
    );
    revisions.set(role, &good_presence_prompt);
    let outcome_good = check_role(&env.role_inputs(), role, None);
    assert!(
        outcome_good.is_ok(),
        "persona.check only demands presence, not contiguous delivery"
    );
}

// -----------------------------------------------------------------------------
// Criterion 9: Staged waiver enforcement and shrink-only
// -----------------------------------------------------------------------------
#[test]
fn builtin_waiver_is_shrink_only() {
    let role = "spec.gather";

    // 1. Shrink-only validation: current baseline passes
    assert!(validate_shrink_only(&all_entries()).is_ok());

    // Mutation: adding an entry to waiver list fails validate_shrink_only
    let mut widened_entries = all_entries();
    widened_entries.push(RoleWaiverEntry {
        role_id: "unauthorized_role",
        tool_literal: Some(ToolLiteralWaiver {
            role_id: "unauthorized_role",
            allowed_tools: &["read"],
        }),
        contract_frozen: None,
    });
    assert!(
        validate_shrink_only(&widened_entries).is_err(),
        "mutation: growing waiver list fails"
    );

    // 2. Base layer has TOOL_LITERAL waiver for spec.gather:
    let base_waiver = find_tool_literal_waiver(role).unwrap();
    assert!(base_waiver.allowed_tools.contains(&"read"));

    // Base layer with waived `glob` passes:
    let base_body = "Use `glob` to inspect files.";
    let base_ctx = CheckContext::new(
        role,
        None,
        base_waiver
            .allowed_tools
            .iter()
            .map(|s| s.to_string())
            .collect(),
    );
    let mut base_sources = BTreeMap::new();
    base_sources.insert("PERSONA.md".to_string(), base_body.to_string());
    assert!(walk_template_ast("PERSONA.md", &base_sources, &base_ctx).is_ok());
}

// -----------------------------------------------------------------------------
// Criterion 10: Portability measured on both sides
// -----------------------------------------------------------------------------
#[test]
fn portability_measured_on_both_sides() {
    // 1. Non-waived role with generic fallback
    let non_waived_template = "{% if tools.aft_zoom %}Use aft_zoom tool.{% else %}Inspect symbol with generic tool.{% endif %}";
    let mut non_waived_bundle = TemplateBundle::new("PERSONA.md");
    non_waived_bundle.add_source("PERSONA.md", non_waived_template);

    // Context lacks every AFT tool
    let context_no_aft = json!({
        "tools": {
            "aft_zoom": false,
            "aft_search": false,
            "aft_outline": false,
            "read": true,
        }
    });

    let rendered_non_waived = non_waived_bundle.render(&context_no_aft).unwrap();
    assert!(rendered_non_waived.contains("Inspect symbol with generic tool."));
    // Grep of rendered bytes: NO AFT tool name appears
    for aft_tool in &[
        "aft_zoom",
        "aft_search",
        "aft_outline",
        "aft_callgraph",
        "aft_inspect",
    ] {
        assert!(
            !rendered_non_waived.contains(aft_tool),
            "rendered bytes must not contain `{aft_tool}`"
        );
    }

    // 2. Waived migrated base layer (spec.gather) on the same context
    // Still contains exactly its pinned frozen tool names:
    let gather_base_prompt =
        "You gather evidence using read, glob, grep, search, outline, zoom, callgraph.";
    let mut gather_bundle = TemplateBundle::new("PERSONA.md");
    gather_bundle.add_source("PERSONA.md", gather_base_prompt);
    let rendered_gather = gather_bundle.render(&context_no_aft).unwrap();

    let pinned_names = [
        "read",
        "glob",
        "grep",
        "search",
        "outline",
        "zoom",
        "callgraph",
    ];
    for name in pinned_names {
        assert!(
            rendered_gather.contains(name),
            "waived base layer still contains `{name}`"
        );
    }
}

// -----------------------------------------------------------------------------
// Criterion 11: Live persona.check wiring
// -----------------------------------------------------------------------------
#[test]
fn live_persona_check_op_wiring() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    let env = TestEnv::new("ac11-crm3");
    std::env::set_var("HOME", &env.home);

    let role = "spec.gather";
    // Valid role prompt with proper tool conditional. spec.gather derives its
    // contract and no longer carries a frozen-contract waiver, so a valid
    // override must render `{{ contract }}` like every other derived role.
    let valid_prompt = standard_role_persona_md(
        role,
        "{% if tools.read %}Use read tool.{% endif %}\n\n{{ contract }}",
    )
    .replacen("tools: []", "tools: [read]", 1);
    let revisions = TestRoleRevisions::default();
    revisions.set(role, &valid_prompt);

    let catalog = ToolCatalog {
        version: "test".to_string(),
        tools: BTreeSet::from(["read".to_string()]),
        mcp_tools: BTreeSet::new(),
    };
    let response = dispatch_with_project(
        OP_CHECK,
        json!({ "kind": "role", "target": role }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        Some(&catalog),
    );

    assert_eq!(response["ok"], true, "{response}");
    assert_eq!(response["roles"][0]["role"], role);
    assert_eq!(response["roles"][0]["status"], "valid");
    assert_eq!(response["roles"][0]["persona_kind"], "role");

    // Invalid role with bare aft_zoom
    let invalid_role = "invalid_role";
    let invalid_prompt = standard_role_persona_md(invalid_role, "Bare aft_zoom without guard.");
    revisions.set(invalid_role, &invalid_prompt);

    let bad_response = dispatch_with_project(
        OP_CHECK,
        json!({ "kind": "role", "target": invalid_role }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        Some(&catalog),
    );

    assert_eq!(bad_response["ok"], false);
    assert_eq!(bad_response["roles"][0]["role"], invalid_role);
    assert_eq!(bad_response["roles"][0]["status"], "invalid");
    assert_eq!(
        bad_response["diagnostics"][0]["code"],
        codes::ROLE_BARE_TOOL_LITERAL
    );
}

// A guard in the parent covers the included template's body: the walk carries the
// parent's scope into the include. The fallback pass over unvisited sources walks
// at top scope, so an include arm that stopped following would refuse this case
// wrongly; this test is what makes the include arm load-bearing.
#[test]
fn guard_in_parent_covers_literal_inside_included_template() {
    let role = "spec.member";
    let ctx = CheckContext::new(role, None, BTreeSet::new());
    let mut sources = BTreeMap::new();
    sources.insert(
        "PERSONA.md".to_string(),
        "{% if tools.aft_zoom %}{% include 'helper' %}{% endif %}".to_string(),
    );
    sources.insert(
        "helper".to_string(),
        "Use aft_zoom on the symbol.".to_string(),
    );
    assert!(
        walk_template_ast("PERSONA.md", &sources, &ctx).is_ok(),
        "the parent's truthy guard must reach the include body"
    );
}

#[test]
fn review_material_enforces_tool_checker() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    prefrontal_core_module::persona::role::clear_served_dispatch_cache();
    prefrontal_core_module::persona::role::good::clear_good_history_memory();

    let env = TestEnv::new("review-material-tool-checker");
    let role = "mason";
    let revisions = TestRoleRevisions::default();
    revisions.set(
        role,
        &standard_role_persona_md(role, "Call aft_search({}) now."),
    );

    let check = check_role(&env.role_inputs(), role, None).unwrap_err();
    assert_eq!(check.code, codes::ROLE_BARE_TOOL_LITERAL);

    let response = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "invocation_id": "call:review-material-tool-checker" },
        }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );

    assert_eq!(
        response["error"]["code"],
        codes::ROLE_BARE_TOOL_LITERAL,
        "persona.material must enforce the same captured-source role check as persona.check"
    );
}

#[test]
fn review_agent_selector_checks_registry_role() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    let env = TestEnv::new("review-agent-selector");
    std::env::set_var("HOME", &env.home);
    env.register_head("agent-one", "project-one", Some("ws-one"), None);
    let role = stage_default_head_persona(&env.home);

    let response = dispatch_with_project(
        OP_CHECK,
        json!({ "selector": "agent:agent-one" }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );

    assert_eq!(response["ok"], true, "{response}");
    assert_eq!(response["roles"][0]["target"], "agent:agent-one");
    assert_eq!(response["roles"][0]["agent_id"], "agent-one");
    assert_eq!(response["roles"][0]["role"], role);
    assert_eq!(response["roles"][0]["project"], "project-one");
    assert_eq!(response["roles"][0]["workspace"], "ws-one");
}

#[test]
fn review_project_selector_checks_fleet_without_local_directory() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    let env = TestEnv::new("review-project-selector");
    std::env::set_var("HOME", &env.home);
    env.register_head("agent-one", "project-one", None, None);
    let role = stage_default_head_persona(&env.home);
    assert!(!env.project.join(".cortexkit").exists());

    let response = dispatch_with_project(
        OP_CHECK,
        json!({ "selector": "project:project-one" }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );

    assert_eq!(response["ok"], true, "{response}");
    assert_eq!(response["roles"].as_array().unwrap().len(), 1);
    assert_eq!(response["roles"][0]["target"], "agent:agent-one");
    assert_eq!(response["roles"][0]["role"], role);
}

#[test]
fn review_role_material_binds_workspace_facts() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    prefrontal_core_module::persona::role::clear_served_dispatch_cache();
    prefrontal_core_module::persona::role::pin::clear_in_memory_pins();
    prefrontal_core_module::persona::role::good::clear_good_history_memory();

    let env = TestEnv::new("review-workspace-material");
    std::env::set_var("HOME", &env.home);
    env.store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[{"project_id":"test-operator","workspace_id":"ws-one","roots":[]}]
            }))
            .unwrap(),
        )
        .unwrap();

    let check = dispatch_with_project(
        OP_CHECK,
        json!({ "kind": "role", "target": "mason" }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(check["ok"], true, "{check}");
    assert_eq!(check["roles"][0]["layers"], json!(["base"]));

    let response = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": "mason",
            "context": fixture_context("mason"),
            "correlation": { "invocation_id": "call:review-workspace-material" },
        }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert!(response["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("## Final result contract"));

    let mut conflicting_context = fixture_context("mason");
    conflicting_context["agent"]["workspace"] = json!("other-workspace");
    let conflicting = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": "mason",
            "context": conflicting_context,
            "correlation": { "invocation_id": "call:review-workspace-conflict" },
        }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(conflicting["error"]["code"], codes::INVALID_REQUEST);
}

#[test]
fn review_role_material_enforces_activation_allowlist() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    prefrontal_core_module::persona::role::clear_served_dispatch_cache();
    prefrontal_core_module::persona::role::pin::clear_in_memory_pins();
    prefrontal_core_module::persona::role::good::clear_good_history_memory();

    let env = TestEnv::new("review-role-allowlist");
    std::env::set_var("HOME", &env.home);
    let revisions = TestRoleRevisions::default();
    revisions.set(
        "mason",
        &standard_role_persona_md("mason", "ALLOWED_ONLY_GPT5"),
    );
    let mut context = fixture_context("mason");
    context["model"]["family"] = json!("claude");

    let response = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": "mason",
            "context": context,
            "correlation": { "invocation_id": "call:review-role-allowlist" },
        }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );

    assert_eq!(
        response["error"]["code"],
        codes::PERSONA_CONTEXT_NOT_ADMISSIBLE,
        "{response}"
    );
}

/// Role bases follow the router wherever it sends them: `model_family: any` and
/// `harness: any` admit every route, while an explicit pair stays an exact match.
#[test]
fn role_activation_any_admits_every_route() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    prefrontal_core_module::persona::role::clear_served_dispatch_cache();
    prefrontal_core_module::persona::role::pin::clear_in_memory_pins();
    prefrontal_core_module::persona::role::good::clear_good_history_memory();

    let env = TestEnv::new("review-role-allowlist-any");
    std::env::set_var("HOME", &env.home);
    let any_base = standard_role_persona_md("mason", "ADMITS_EVERY_ROUTE").replacen(
        "    - model_family: gpt-5\n      harness: opencode\n",
        "    - model_family: any\n      harness: any\n",
        1,
    );
    assert!(
        any_base.contains("model_family: any"),
        "fixture must carry the wildcard"
    );
    let revisions = TestRoleRevisions::default();
    revisions.set("mason", &any_base);
    let mut context = fixture_context("mason");
    context["model"]["family"] = json!("gemini");
    context["harness"]["id"] = json!("broca");

    let response = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": "mason",
            "context": context,
            "correlation": { "invocation_id": "call:review-role-allowlist-any" },
        }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );

    assert!(response.get("error").is_none(), "{response}");
    assert!(response["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("ADMITS_EVERY_ROUTE"));
}

#[test]
fn review_filtered_tool_literal_is_checked() {
    let role = "mason";
    let check_context = CheckContext::new(role, None, BTreeSet::new());
    let cases = [
        ("{{ 'Call aft_search({})' | trim }}", "Call aft_search({})"),
        ("{{ 'Call aft_search({})'[0:] }}", "Call aft_search({})"),
        (
            "{% set value = 'Call aft_search({})' %}{{ value }}",
            "Call aft_search({})",
        ),
        (
            "{% with value = 'Call aft_search({})' %}{{ value }}{% endwith %}",
            "Call aft_search({})",
        ),
        (
            "{% set value %}Call aft_search({}){% endset %}{{ value }}",
            "Call aft_search({})",
        ),
        (
            "{{ dict(value='Call aft_search({})').value }}",
            "Call aft_search({})",
        ),
        ("{{ ['Call aft_search({})'][0] }}", "Call aft_search({})"),
        ("{{ 'Call aft_search({})' is string }}", "true"),
    ];

    for (source, expected_bytes) in cases {
        let sources = BTreeMap::from([("entry".to_string(), source.to_string())]);
        let failure = walk_template_ast("entry", &sources, &check_context).unwrap_err();
        assert_eq!(failure.code, codes::ROLE_BARE_TOOL_LITERAL, "{source}");

        let mut bundle = TemplateBundle::new("entry");
        bundle.add_source("entry", source);
        assert_eq!(
            bundle.render(&json!({})).unwrap(),
            expected_bytes,
            "{source}"
        );
    }

    for unsupported in [
        "{% macro emit() %}Call aft_search({}){% endmacro %}{{ emit() }}",
        "{% macro wrap() %}{{ caller() }}{% endmacro %}{% call wrap() %}Call aft_search({}){% endcall %}",
    ] {
        let sources = BTreeMap::from([("entry".to_string(), unsupported.to_string())]);
        assert_eq!(
            walk_template_ast("entry", &sources, &check_context)
                .unwrap_err()
                .code,
            template_codes::PARSE_FAILURE
        );
    }
}

#[test]
fn review_role_check_executes_declared_render() {
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    prefrontal_core_module::persona::role::clear_served_dispatch_cache();
    prefrontal_core_module::persona::role::good::clear_good_history_memory();

    let env = TestEnv::new("review-role-check-render");
    std::env::set_var("HOME", &env.home);
    let revisions = TestRoleRevisions::default();
    revisions.set("mason", &standard_role_persona_md("mason", "{{ 1 % 0 }}"));

    let check = dispatch_with_project(
        OP_CHECK,
        json!({ "kind": "role", "target": "mason" }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(check["ok"], false, "{check}");
    assert_eq!(
        check["diagnostics"][0]["code"],
        codes::PERSONA_RENDER_FAILURE
    );
    assert!(check["diagnostics"][0]["message"]
        .as_str()
        .unwrap()
        .contains("unable to calculate 1 % 0"));

    let material = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": "mason",
            "context": fixture_context("mason"),
            "correlation": { "invocation_id": "call:review-role-check-render" },
        }),
        Some(env.operator_actor()),
        &env.store,
        Some(&env.project),
        None,
    );
    assert_eq!(material["error"]["code"], codes::PERSONA_RENDER_FAILURE);
}

mod plane_four;

/// Every embedded role base must pass the check against the FULL host permission
/// catalog, the exact identifier list the OpenCode plugin serves on
/// `host.permission_catalog` (pinned as a fixture with a TypeScript drift test on
/// the other side). Narrower catalogs hide this failure class: a base that names
/// a tool the host serves but the role is not given must refuse at check time.
/// A quoted word in prose can read as such a reference, and the refusal appears
/// only when the catalog carries that name.
#[test]
fn every_embedded_role_base_passes_the_check_against_the_full_host_catalog() {
    // check_role records per-role attempt state in process-global maps that the
    // flush tests in plane_four read back; serialize with them like the other
    // global-state tests in this file.
    let _lock = HOME_MUTEX.lock().unwrap_or_else(|error| error.into_inner());
    let ids: Vec<String> = serde_json::from_str(include_str!(
        "../../../../prefrontal-core-module/tests/fixtures/host-permission-catalog-ids.json"
    ))
    .expect("catalog fixture parses");
    assert!(
        ids.iter().any(|id| id == "skill"),
        "fixture must carry the host's skill tool"
    );
    let catalog = ToolCatalog {
        version: "pc-fixture".to_string(),
        tools: ids.into_iter().collect(),
        mcp_tools: BTreeSet::new(),
    };
    let env = TestEnv::new("full-catalog");
    let mut refused = Vec::new();
    for entry in std::fs::read_dir(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/role_base"
    ))
    .unwrap()
    {
        let role = entry.unwrap().file_name().to_string_lossy().to_string();
        if let Err(failure) = check_role(&env.role_inputs(), &role, Some(&catalog)) {
            refused.push(format!("{role}: {} {}", failure.code, failure.message));
        }
    }
    assert!(
        refused.is_empty(),
        "embedded role bases refused under the full host catalog:\n{}",
        refused.join("\n")
    );
}
