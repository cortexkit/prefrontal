#[path = "support/mason_material.rs"]
mod mason_material;
use mason_material::assert_mason_material;

use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::persona::{
    self,
    ops::dispatch_with_project,
    role,
    role::embedded_base::TestRoleRevisions,
    wire::{AuthenticatedActor, OP_CHECK, OP_FLUSH, OP_MATERIAL},
};
use prefrontal_core_store::agent_identity_replica::IdentitySnapshot;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

/// Every Env swaps the process-wide HOME and clears process-wide persona caches,
/// so tests in this binary must not overlap: the guard lives in the Env and is
/// released at drop, after HOME is restored.
static SUITE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct Env {
    _suite: std::sync::MutexGuard<'static, ()>,
    root: PathBuf,
    project: PathBuf,
    home: PathBuf,
    old_home: Option<std::ffi::OsString>,
    store: Arc<AlfonsoCoreStore>,
}
impl Env {
    fn new(name: &str) -> Self {
        let suite = SUITE_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        role::clear_served_dispatch_cache();
        role::pin::clear_in_memory_pins();
        role::good::clear_good_history_memory();
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "persona-plane-two-{name}-{}-{nonce}",
            std::process::id()
        ));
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
        Self {
            _suite: suite,
            root,
            project,
            home,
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
        // Project-bound identities get their workspace from project placement,
        // not the legacy agent column or the session's filesystem directory.
        rusqlite::Connection::open(self.root.join("store.db"))
            .unwrap()
            .execute(
                "INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES ('project-one',?1,'[]') ON CONFLICT(project_id) DO UPDATE SET workspace_id=excluded.workspace_id",
                rusqlite::params![workspace],
            )
            .unwrap();
        // The store validates every residence it reads back, so this raw row must
        // carry a complete, canonical OpenCode address (sorted keys, version 1).
        self.sql(&format!("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('test-machine','remote','never_paired'); UPDATE agent SET residence_machine_id='test-machine',residence_harness='opencode',residence_epoch=1,residence_state='live',residence_address_json='{{\"server\":\"localhost\",\"session\":\"{id}-session\",\"version\":1}}' WHERE agent_id='{id}';"));
        self.bind_project_directory(id, &self.project);
    }
    fn cut(&self, agents: &[(&str, &str)]) {
        let snapshot: IdentitySnapshot = serde_json::from_value(json!({
            "incarnation": "0123456789abcdef", "generation": 10,
            "agents": agents.iter().map(|(id, role)| json!({
                "agent_id": id, "name": id, "name_version": 1,
                "name_normalization_version": 1, "tag": id, "labels": [],
                "role": role, "project_id": "project-one", "workspace_id": null,
                "avatar": null, "github_identity": null, "status": "live",
                "merged_into": null, "supervisor_agent_id": null, "request_key": null,
                "created_at_ms": 1, "updated_at_ms": 1, "terminal_at_ms": null,
                "agent_generation": 1,
            })).collect::<Vec<_>>(),
            "claims": agents.iter().enumerate().map(|(index, (id, _))| json!({
                "claim_id": index + 1, "agent_id": id,
                "namespace_kind": "workspace", "namespace_key": "ws-one",
                "name_normalization_version": 1, "normalized_name": id,
                "display_name": id, "claimed_at_ms": 1, "released_at_ms": null,
            })).collect::<Vec<_>>(),
        }))
        .unwrap();
        let epoch = self
            .store
            .begin_agent_identity_sync("persona fixture")
            .unwrap();
        self.store
            .replace_agent_identity_snapshot(&snapshot, epoch, 3)
            .unwrap();
        self.store.activate_agent_identity_replica(4).unwrap();
        assert!(self.store.is_agent_identity_cut());
        for (id, _) in agents {
            assert_eq!(
                self.store.get_agent_row(id).unwrap().unwrap().workspace_id,
                None
            );
        }
    }
    fn bind_project_directory(&self, id: &str, directory: &Path) {
        rusqlite::Connection::open(self.root.join("store.db"))
            .unwrap()
            .execute(
                "UPDATE agent_placement SET roots_json=json_array(?2) WHERE project_id=(SELECT project_id FROM agent WHERE agent_id=?1)",
                rusqlite::params![id, directory.to_string_lossy()],
            )
            .unwrap();
    }
    fn write_at(&self, root: &Path, role: &str, body: &str, kind: &str, extra: &str) -> PathBuf {
        let dir = root.join(role);
        std::fs::create_dir_all(dir.join("fragments")).unwrap();
        std::fs::write(dir.join("PERSONA.md"),format!("---\nname: {role}\nversion: 1\ndisplay_name: Review\nlifecycle: both\nrouting:\n  iq: 100\n  eq: 90\ntools: []\nidentity:\n  source: registry\nactivation:\n  target: {kind}\n  contexts:\n    - model_family: gpt\n      harness: opencode\n{extra}---\n{body}\n")).unwrap();
        dir
    }
    fn dispatch_as(&self, op: &str, params: Value, actor: &str) -> Value {
        dispatch_with_project(
            op,
            params,
            Some(AuthenticatedActor {
                session_id: actor.into(),
            }),
            &self.store,
            Some(&self.project),
            Some(&persona::ToolCatalog::default()),
        )
    }
    fn dispatch(&self, op: &str, params: Value) -> Value {
        self.dispatch_as(op, params, "operator")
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
fn context(role: &str) -> Value {
    json!({"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":role},"model":{"provider":"openai","id":"gpt-5","family":"gpt","variant":"default"},"harness":{"id":"opencode","capabilities":{"steer_native":false,"enqueue_native":false}},"tools":{},"mcp":{},"demand":{"iq":100,"eq":90},"config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":true},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"UTC","locale":"en-US"}})
}
fn request(role: &str, unit: &str) -> Value {
    json!({"context_version":"persona-context/v2","kind":"role","target":role,"context":context(role),"correlation":{"invocation_id":unit}})
}

fn scoped_mason_revision() -> TestRoleRevisions {
    let revisions = TestRoleRevisions::default();
    let (frontmatter, _) = role::embedded_base::find("mason")
        .unwrap()
        .rsplit_once("\n---\n")
        .unwrap();
    let body = "HIRE_SCOPE={{ agent.project }}/{{ agent.workspace }}";
    revisions.set("mason", &format!("{frontmatter}\n---\n{body}"));
    revisions
}

#[test]
fn review_hiree_route_retains_registry_scope() {
    let e = Env::new("hiree-scope");
    let _revision = scoped_mason_revision();
    e.agent("hire-one", "hiree", Some("ws-one"));
    e.cut(&[("hire-one", "hiree")]);
    let r = e.dispatch_as(
        OP_MATERIAL,
        request("mason", "call:hire-scope"),
        "hire-one-session",
    );
    assert_mason_material(&r, "HIRE_SCOPE=project-one/ws-one");
}

#[test]
fn review_head_material_and_cache_keys_are_identical_across_identity_cut() {
    const ROLE: &str = "cortexkit.persona-swe-head";
    let e = Env::new("head-cut-parity");
    e.agent("head-one", "head", Some("ws-one"));
    // Before registry extraction, agent.workspace_id can hold a name namespace
    // instead of a workspace. Project placement must select the same workspace
    // layer before and after the writable registry is replaced by replica rows.
    e.sql("UPDATE agent SET workspace_id='old-project-namespace' WHERE agent_id='head-one'");
    e.write_at(
        &e.home.join(".config/cortexkit/workspaces/ws-one/personas"),
        ROLE,
        "HEAD_WORKSPACE",
        "agent",
        "",
    );
    let mut agent_context = context(ROLE);
    agent_context["agent"] = json!({
        "name":"head-one", "agent_id":"head-one", "project":"project-one",
        "workspace":"ws-one", "role":ROLE,
    });
    let material_request = |invocation: &str| {
        json!({
            "context_version":"persona-context/v2", "kind":"agent",
            "target":{"kind":"agent", "role":ROLE, "agent_id":"head-one"},
            "context": agent_context,
            "correlation":{"invocation_id":invocation},
        })
    };
    let check = e.dispatch(OP_CHECK, json!({"selector":"agent:head-one"}));
    assert_eq!(check["ok"], true, "{check}");
    assert_eq!(check["roles"][0]["workspace"], "ws-one", "{check}");
    let flush = e.dispatch(
        OP_FLUSH,
        json!({"selector":"agent:head-one","reason":"workspace fixture"}),
    );
    assert_eq!(flush["resolved"], json!(["agent:head-one"]), "{flush}");
    assert_eq!(flush["changes"][0]["target"], "agent:head-one", "{flush}");
    // The test represents a running head with an applied staged revision.
    // A material read alone must not activate it.
    e.store
        .with_board_write_for_test(|db| {
            db.execute(
                "INSERT INTO catalog_plan_applied VALUES (?1,?2)",
                [
                    "head-one",
                    &json!({"persona":ROLE,"material_key":null,"pins":{}}).to_string(),
                ],
            )
        })
        .unwrap();
    let before = e.dispatch_as(
        OP_MATERIAL,
        material_request("call:head-before-cut"),
        "head-one-session",
    );
    assert_eq!(before["bytes_utf8"], "HEAD_WORKSPACE", "{before}");

    e.cut(&[("head-one", "head")]);
    role::clear_served_dispatch_cache();
    role::pin::clear_in_memory_pins();
    role::good::clear_good_history_memory();
    let check = e.dispatch_as(
        OP_CHECK,
        json!({"selector":"agent:head-one"}),
        "head-one-session",
    );
    assert_eq!(check["ok"], true, "{check}");
    assert_eq!(check["roles"][0]["role"], ROLE, "{check}");
    assert_eq!(check["roles"][0]["workspace"], "ws-one", "{check}");
    // Flush re-captures the catalog from files after registry extraction. Merely
    // serving a cached older render could conceal a lost workspace-layer lookup.
    let flush = e.dispatch_as(
        OP_FLUSH,
        json!({"selector":"agent:head-one", "reason":"workspace parity"}),
        "head-one-session",
    );
    assert_eq!(flush["failed"], json!([]), "{flush}");
    assert_eq!(flush["skipped"], json!([]), "{flush}");
    assert_eq!(flush["resolved"], json!(["agent:head-one"]), "{flush}");
    let after = e.dispatch_as(
        OP_MATERIAL,
        material_request("call:head-after-cut"),
        "head-one-session",
    );
    assert_eq!(after["bytes_utf8"], "HEAD_WORKSPACE", "{after}");
    for field in [
        "bytes_utf8",
        "source_revision_hash",
        "context_hash",
        "material_hash",
    ] {
        assert!(before[field].is_string(), "missing {field}: {before}");
        assert_eq!(after[field], before[field], "cut changed {field}: {after}");
    }
}

#[test]
fn review_replica_hiree_activates_without_losing_workspace_scope() {
    let e = Env::new("replica-role");
    let _revision = scoped_mason_revision();
    e.agent("agent-one", "head", Some("ws-one"));
    // A hiree in the replica can activate a head persona and still resolves the
    // route's workspace from project placement.
    e.cut(&[("agent-one", "hiree")]);
    let expansion = e
        .store
        .expand_persona_targets_with_report(&prefrontal_core_store::PersonaLedgerScope::Global)
        .unwrap();
    assert_eq!(expansion.targets.len(), 1);
    assert_eq!(expansion.targets[0].target, "agent:agent-one");
    assert_eq!(expansion.excluded_hirees, 0);
    assert!(e.store.persona_target("agent:agent-one").unwrap().is_some());
    let role_check = e.dispatch_as(
        OP_CHECK,
        json!({"kind":"role", "target":"mason"}),
        "agent-one-session",
    );
    assert_eq!(role_check["ok"], true, "{role_check}");
    assert_eq!(role_check["roles"][0]["layers"], json!(["base"]));

    let foreign_check = e.dispatch_as(
        OP_CHECK,
        json!({"selector":"workspace:ws-two"}),
        "agent-one-session",
    );
    assert_eq!(
        foreign_check["error"]["code"], "persona_unauthorized",
        "{foreign_check}"
    );
    assert_eq!(
        foreign_check["error"]["details"]["subject_class"],
        "agent_self"
    );
    assert_eq!(
        prefrontal_core_module::agent_registry_ops::require_primary_operator(
            &e.store,
            Some("agent-one-session")
        )
        .unwrap_err()
        .code,
        "unauthorized"
    );
    let served = e.dispatch_as(
        OP_MATERIAL,
        request("mason", "call:replica-hiree"),
        "agent-one-session",
    );
    assert_mason_material(&served, "HIRE_SCOPE=project-one/ws-one");
    role::clear_served_dispatch_cache();
    role::pin::clear_in_memory_pins();
    let resumed = e.dispatch_as(
        OP_MATERIAL,
        request("mason", "call:replica-hiree"),
        "agent-one-session",
    );
    assert_eq!(resumed["bytes_utf8"], served["bytes_utf8"], "{resumed}");
    assert_eq!(resumed["context_hash"], served["context_hash"], "{resumed}");
}

#[test]
fn review_registered_none_workspace_refuses_claim() {
    let e = Env::new("null-workspace");
    e.agent("head-one", "head", None);
    e.write_at(
        &e.home.join(".config/cortexkit/workspaces/foreign/roles"),
        "mason",
        "FOREIGN_WORKSPACE",
        "role",
        "",
    );
    let mut q = request("mason", "call:foreign-ws");
    q["context"]["agent"]["workspace"] = json!("foreign");
    let r = e.dispatch_as(OP_MATERIAL, q, "head-one-session");
    println!("registered no-workspace reply={r}");
    assert!(
        r.get("bytes_utf8").is_none(),
        "registered absence of workspace must not be treated as unregistered authority"
    );
}

#[test]
fn review_flush_bare_agent_target_honors_kind() {
    let e = Env::new("flush-bare");
    e.agent("headone", "head", None);
    e.write_at(
        &e.project.join(".cortexkit/personas"),
        "cortexkit.persona-swe-head",
        "PREFIX",
        "agent",
        "",
    );
    let r = e.dispatch(
        OP_FLUSH,
        json!({"kind":"agent","target":"headone","reason":"review"}),
    );
    println!("bare agent flush={r}");
    assert!(
        e.store
            .active_persona_revision("agent:headone")
            .unwrap()
            .is_some(),
        "explicit agent target must activate the agent"
    );
}

#[test]
fn review_global_check_checks_agent_overrides() {
    let e = Env::new("global-check");
    e.agent("head-one", "head", None);
    let dir = e
        .home
        .join(".config/cortexkit/agents/head-one/personas/cortexkit.persona-swe-head");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("PERSONA.md"), "---\ninvalid_key: true\n---\nBAD").unwrap();
    let check = e.dispatch(OP_CHECK, json!({"kind":"agent","selector":"global"}));
    let flush = e.dispatch(OP_FLUSH, json!({"selector":"global","reason":"review"}));
    println!("global check={check}; flush={flush}");
    assert_eq!(flush["activated"], 0, "{flush}");
    assert_eq!(
        flush["skipped"],
        json!([{"target":"agent:test-operator","code":"project_directory_absent"}]),
        "{flush}"
    );
    assert_eq!(
        flush["failed"],
        json!([{
            "target": "agent:head-one",
            "code": "persona_parse_failure",
            "message": "unknown key `invalid_key` in manifest",
            "retryable": false,
        }]),
        "a global flush must report an invalid registered override on its target"
    );
    assert_eq!(
        check["ok"], false,
        "global check must cover the same registry targets as global flush"
    );
}

#[tokio::test]
async fn review_broca_campaign_without_opencode_catalog_can_start() {
    use prefrontal_core_module::manager_runtime::ManagerRuntime;
    let e = Env::new("broca-catalog");
    let runtime = Arc::new(ManagerRuntime::new_for_tests(
        Arc::clone(&e.store),
        e.root.join("connection.json"),
        e.root.join("store.db"),
        e.project.clone(),
    ));
    // Campaign material is unit-scoped since the pin lifecycle fix: the caller must
    // be the campaign's own caller session, so seed that row as a real fire would.
    rusqlite::Connection::open(e.root.join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO consult (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, roster_json, selection_mode, available_models_json, exclude_route_keys_json, subscription_keys_json, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
         VALUES (?1, 'verdict', 'standalone', 'primary', ?2, '/project', '{}', '{}', '[]', 'roster', '[]', '[]', '[]', 'classify', 0, -1, 1, 1, '/project', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
            rusqlite::params!["ct_broca", "operator"],
        )
        .unwrap();
    let mut q = request("spec.member", "campaign:ct_broca");
    q["context"]["harness"]["id"] = json!("broca");
    let r =
        runtime.dispatch_persona_with_project(OP_MATERIAL, q, Some("operator"), Some(&e.project));
    println!("broca-only campaign material={r}");
    assert!(
        r.get("bytes_utf8").is_some(),
        "embedded tool-free campaign material must be available without an unrelated OpenCode host"
    );
}

#[test]
fn review_check_target_alias_matches_selector() {
    let e = Env::new("check-target-alias");
    e.agent("head-one", "head", None);
    e.write_at(
        &e.project.join(".cortexkit/personas"),
        "cortexkit.persona-swe-head",
        "Fixture",
        "agent",
        "",
    );
    let agent_selector = e.dispatch(OP_CHECK, json!({"selector":"agent:head-one"}));
    assert_eq!(agent_selector["ok"], true);
    let agent = e.dispatch(OP_CHECK, json!({"kind":"agent","target":"head-one"}));
    let role = e.dispatch(OP_CHECK, json!({"target":"role:mason"}));
    println!("check target aliases: agent={agent}; role={role}");
    assert_eq!([agent["ok"].clone(),role["ok"].clone()],[json!(true),json!(true)],"parsed check targets must preserve the same kind and registry expansion as equivalent selectors");
}

#[test]
fn review_registered_none_project_refuses_claim() {
    let e = Env::new("null-project");
    e.agent("head-one", "head", Some("ws-one"));
    e.sql("UPDATE agent SET role='workspace_head', project_id=NULL WHERE agent_id='head-one'");
    let mut q = request("mason", "call:foreign-project");
    q["context"]["agent"]["project"] = json!("foreign");
    let before = e.store.persona_ledger_counts().unwrap();
    let r = e.dispatch_as(OP_MATERIAL, q, "head-one-session");
    assert_eq!(r["error"]["code"], "invalid_request", "{r}");
    assert!(r.get("bytes_utf8").is_none());
    assert_eq!(before, e.store.persona_ledger_counts().unwrap());
}

#[test]
fn review_ambiguous_selector_refuses_without_activation() {
    let e = Env::new("ambiguous-selector");
    e.agent("headone", "head", None);
    for key in ["target", "selector"] {
        let mut q = json!({"reason":"review"});
        q[key] = json!("headone");
        let r = e.dispatch(OP_FLUSH, q);
        assert_eq!(r["error"]["code"], "ambiguous_selector", "{r}");
        assert!(r["error"]["message"]
            .as_str()
            .unwrap()
            .contains("agent:headone"));
        assert!(r["error"]["message"]
            .as_str()
            .unwrap()
            .contains("role:headone"));
        assert!(e
            .store
            .active_persona_revision("agent:headone")
            .unwrap()
            .is_none());
    }
}

#[test]
fn review_check_explicit_target_objects_and_dotted_roles() {
    let e = Env::new("target-objects");
    e.agent("head-one", "head", None);
    e.write_at(
        &e.project.join(".cortexkit/personas"),
        "cortexkit.persona-swe-head",
        "Fixture",
        "agent",
        "",
    );
    for q in [
        json!({"target":{"kind":"agent","agent_id":"head-one"}}),
        json!({"target":{"kind":"role","role":"spec.member"}}),
        json!({"selector":"role:spec.member"}),
    ] {
        let r = e.dispatch(OP_CHECK, q);
        assert_eq!(r["ok"], true, "{r}");
    }
}

#[test]
fn review_global_check_uses_each_registered_project_and_workspace() {
    let e = Env::new("global-scoped-check");
    e.agent("head-one", "head", Some("ws-one"));
    let other = e.root.join("other-project");
    let bundle = e.write_at(
        &other.join(".cortexkit/personas"),
        "swe-head",
        "PREFIX",
        "agent",
        "",
    );
    e.bind_project_directory("head-one", &other);
    e.cut(&[("head-one", "head")]);
    std::fs::write(
        bundle.join("PERSONA.md"),
        "---\ninvalid_key: true\n---\nBAD",
    )
    .unwrap();
    let project_check = e.dispatch_as(
        OP_CHECK,
        json!({"kind":"agent", "target":"global"}),
        "head-one-session",
    );
    assert_eq!(project_check["ok"], false, "{project_check}");
    assert!(project_check["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .any(|d| d["target"] == "agent:head-one"));
    e.write_at(
        &other.join(".cortexkit/personas"),
        "cortexkit.persona-swe-head",
        "PREFIX",
        "agent",
        "",
    );
    let ws = e
        .home
        .join(".config/cortexkit/workspaces/ws-one/personas/cortexkit.persona-swe-head");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join("PERSONA.md"), "---\ninvalid_key: true\n---\nBAD").unwrap();
    let workspace_check = e.dispatch_as(
        OP_CHECK,
        json!({"kind":"agent", "selector":"global"}),
        "head-one-session",
    );
    assert_eq!(workspace_check["ok"], false, "{workspace_check}");
}

#[tokio::test]
async fn review_broca_catalog_admits_served_tool_and_refuses_unknown_tool() {
    use prefrontal_core_module::manager_runtime::ManagerRuntime;
    let e = Env::new("broca-tool-inventory");
    let revisions = persona::role::embedded_base::TestRoleRevisions::default();
    let source = persona::role::embedded_base::find("mason").unwrap();
    let (frontmatter, _) = source.rsplit_once("\n---\n").unwrap();
    let source = format!(
        "{}\n---\n{{% if tools.emit_section %}}emit_section{{% endif %}}",
        frontmatter.replace("tools: []", "tools: [emit_section]")
    );
    revisions.set("mason", &source);
    let runtime = ManagerRuntime::new_for_tests(
        Arc::clone(&e.store),
        e.root.join("connection.json"),
        e.root.join("store.db"),
        e.project.clone(),
    );
    let mut q = request("mason", "call:broca-known-tool");
    q["context"]["harness"]["id"] = json!("broca");
    q["context"]["tools"]["emit_section"] = json!(true);
    let r = runtime.dispatch_persona_with_project(
        OP_MATERIAL,
        q.clone(),
        Some("operator"),
        Some(&e.project),
    );
    assert_mason_material(&r, "emit_section");
    revisions.set("mason", &source.replace("emit_section", "nonexistent_tool"));
    q["correlation"]["invocation_id"] = json!("call:broca-unknown-tool");
    // Use a new scope so retained good material cannot mask the invalid declaration.
    q["context"]["agent"]["workspace"] = json!("fresh-scope");
    let refused =
        runtime.dispatch_persona_with_project(OP_MATERIAL, q, Some("operator"), Some(&e.project));
    assert!(refused.get("bytes_utf8").is_none(), "{refused}");
}
