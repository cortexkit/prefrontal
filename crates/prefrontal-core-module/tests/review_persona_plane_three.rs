use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::persona::{
    self,
    ops::dispatch_with_project,
    role,
    wire::{AuthenticatedActor, OP_FLUSH, OP_MATERIAL, OP_RENDER},
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

const HEAD_ROLE: &str = "cortexkit.persona-swe-head";

fn write_head_source(dir: &Path, body: &str) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("PERSONA.md"), format!("---\nname: {HEAD_ROLE}\nversion: 1\ndisplay_name: Fixture\nlifecycle: both\nrouting: {{iq: 0, eq: 0}}\ntools: []\nidentity: {{source: registry}}\nactivation:\n  target: agent\n  contexts:\n    - {{ model_family: gpt-5, harness: opencode }}\n---\n{body}")).unwrap();
}

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
struct Env {
    // Every test swaps the process-wide HOME (and clears process-wide persona
    // caches); two tests in flight at once read each other's home and serve the
    // wrong base. One process lock serializes them; the suite is otherwise
    // order-independent.
    _guard: std::sync::MutexGuard<'static, ()>,
    root: PathBuf,
    home: PathBuf,
    project: PathBuf,
    old_home: Option<std::ffi::OsString>,
    store: AlfonsoCoreStore,
}
impl Env {
    fn new(name: &str) -> Self {
        let guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        role::clear_served_dispatch_cache();
        role::pin::clear_in_memory_pins();
        role::good::clear_good_history_memory();
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../.cortexkit/review-three-data")
            .join(name);
        let home = root.join("home");
        let project = root.join("project");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&project).unwrap();
        let old_home = std::env::var_os("HOME");
        std::env::set_var("HOME", &home);
        let store = open_migrated_for_tests(&dev_descriptor(
            &format!("review-three-{name}"),
            root.join("store.db").to_string_lossy().to_string(),
        ))
        .unwrap();
        store
            .seed_board_agent_for_tests(
                "test-operator",
                &RoomIdentity::new("opencode", "operator"),
                prefrontal_core_store::agent_registry::AgentRole::Head,
            )
            .unwrap();
        Self {
            _guard: guard,
            root,
            home,
            project,
            old_home,
            store,
        }
    }
    fn agent(&self, id: &str, project: &str) {
        rusqlite::Connection::open(self.root.join("store.db")).unwrap().execute_batch(&format!("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('test-machine','remote','never_paired'); INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES ('{id}','{id}','{id}','head','{project}','test-machine','opencode','{{\"server\":\"localhost\",\"session\":\"{id}-session\",\"version\":1}}',1,'live',1,1);")).unwrap();
    }
    fn agent_source(&self, id: &str, body: &str) {
        rusqlite::Connection::open(self.root.join("store.db")).unwrap().execute(
            "INSERT OR IGNORE INTO agent_placement(project_id,roots_json) SELECT project_id,?2 FROM agent WHERE agent_id=?1",
            rusqlite::params![id, json!([self.project]).to_string()],
        ).unwrap();
        let dir = self
            .home
            .join(".config/cortexkit/agents")
            .join(id)
            .join("personas")
            .join(HEAD_ROLE);
        write_head_source(&dir, body);
    }
    fn dispatch(&self, op: &str, q: Value, actor: &str) -> Value {
        dispatch_with_project(
            op,
            q,
            Some(AuthenticatedActor {
                session_id: actor.into(),
            }),
            &self.store,
            Some(&self.project),
            Some(&persona::ToolCatalog::default()),
        )
    }
    fn flush(&self) -> Value {
        let r = self.dispatch(
            OP_FLUSH,
            json!({"selector":"global","reason":"review"}),
            "operator",
        );
        assert!(r.get("error").is_none(), "{r}");
        for change in r["changes"].as_array().unwrap() {
            let target = change["target"].as_str().unwrap();
            let agent = target.strip_prefix("agent:").unwrap();
            let revision = self.store.active_persona_revision(target).unwrap().unwrap();
            let plan_identity = format!("fixture-plan:{revision}");
            self.store.record_runner_head_plan(&prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: agent.into(), runner_module: "thalamus-harness".into(), harness: "opencode2".into(),
                native_session: format!("{agent}-session"), project_root: self.project.display().to_string(),
                model: json!({"provider":"openai","model":"gpt-5"}),
                plan: json!({"system_text_items":[{"provider":prefrontal_core::MODULE_ID,"params":{
                    (prefrontal_core_module::forwarding_provider::system_text::OPTIONS_REVISION_PARAM):revision
                }}]}),
                plan_identity: plan_identity.clone(), host_started_at_ms: None, adopted_at_ms: None,
            }, 1).unwrap();
            self.store
                .mark_runner_head_adopted(agent, &plan_identity, 2)
                .unwrap();
        }
        r
    }

    fn retire_head_role_for_history_test(&self, agent: &str) {
        // Seed real catalog history as a head first. The same agent keeps its
        // history after becoming a hiree, but no longer has operator authority.
        let changed = self
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE agent_identity_replica_agent SET role='hiree' WHERE agent_id=?1",
                    [agent],
                )
            })
            .unwrap();
        assert_eq!(changed, 1);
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
fn context() -> Value {
    json!({"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":"mason"},"model":{"provider":"openai","id":"gpt-5","family":"gpt-5","variant":"default"},"harness":{"id":"opencode","capabilities":{"steer_native":false,"enqueue_native":false}},"tools":{},"mcp":{},"demand":{"iq":100,"eq":90},"config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":true},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"UTC","locale":"en-US"}})
}
fn agent_request(id: &str) -> Value {
    let mut c = context();
    c["agent"] = json!({"name":id,"agent_id":id,"project":null,"workspace":null,"role":HEAD_ROLE});
    json!({"context_version":"persona-context/v1","target":{"kind":"agent","role":HEAD_ROLE,"agent_id":id},"context":c,"correlation":{"session_id":"same-session","turn_id":"same-turn"}})
}

#[test]
fn review_flush_uses_each_targets_registered_project_root() {
    let e = Env::new("flush-roots");
    e.agent("head-one", "p-one");
    e.agent("head-two", "p-two");
    let sql = rusqlite::Connection::open(e.root.join("store.db")).unwrap();
    for (project, root, body) in [
        ("p-one", e.project.clone(), "PROJECT_ONE"),
        ("p-two", e.root.join("project-two"), "PROJECT_TWO"),
    ] {
        let dir = root.join(".cortexkit/personas").join(HEAD_ROLE);
        write_head_source(&dir, body);
        sql.execute(
            "INSERT INTO agent_placement(project_id,roots_json) VALUES (?1, ?2)",
            rusqlite::params![project, json!([root]).to_string()],
        )
        .unwrap();
    }
    let checked = e.dispatch(
        persona::wire::OP_CHECK,
        json!({"kind":"agent","selector":"global"}),
        "operator",
    );
    let roles = checked["roles"].as_array().unwrap();
    for agent in ["agent:head-one", "agent:head-two"] {
        assert!(
            roles
                .iter()
                .any(|row| row["target"] == agent && row["status"] == "valid"),
            "{checked}"
        );
    }
    e.flush();
    let response = e.dispatch(OP_MATERIAL, agent_request("head-two"), "operator");
    println!("head-two after global flush={response}");
    assert_eq!(
        response["bytes_utf8"], "PROJECT_TWO",
        "flush must use each target's registered project directory, as check does"
    );
}

#[test]
fn review_historical_render_is_bound_to_agent_scope() {
    let e = Env::new("history-scope");
    e.agent("head-one", "p-one");
    e.agent("head-two", "p-two");
    e.agent_source("head-one", "ONE_ONLY");
    e.agent_source("head-two", "TWO_ONLY");
    e.flush();
    e.retire_head_role_for_history_test("head-one");
    let foreign = e
        .store
        .active_persona_revision("agent:head-two")
        .unwrap()
        .unwrap();
    let mut q = agent_request("head-one");
    q.as_object_mut().unwrap().remove("correlation");
    q["selector"] = json!({"source_revision_hash":foreign});
    let r = e.dispatch(OP_RENDER, q, "head-one-session");
    println!("own target with foreign revision={r}");
    assert_ne!(
        r["bytes_utf8"], "TWO_ONLY",
        "agent-self historical render must not load another agent's private override"
    );
}

#[test]
fn review_agent_replay_never_returns_another_target() {
    let e = Env::new("replay-target");
    e.agent("head-one", "p-one");
    e.agent("head-two", "p-two");
    e.agent_source("head-one", "ONE_ONLY");
    e.agent_source("head-two", "TWO_ONLY");
    e.flush();
    let first = e.dispatch(OP_MATERIAL, agent_request("head-one"), "operator");
    assert_eq!(first["bytes_utf8"], "ONE_ONLY");
    let second = e.dispatch(OP_MATERIAL, agent_request("head-two"), "operator");
    println!("second target replay={second}");
    assert_ne!(
        second["bytes_utf8"], "ONE_ONLY",
        "a replay for another target must refuse or return that target's own material"
    );
}

#[test]
fn role_preview_matches_builtin_material() {
    let e = Env::new("role-render");
    let served=e.dispatch(OP_MATERIAL,json!({"context_version":"persona-context/v2","kind":"role","target":"mason","context":context(),"correlation":{"invocation_id":"call:role-render-control"}}),"operator");
    assert!(served["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("## Final result contract"));
    let q = json!({"context_version":"persona-context/v2","target":{"kind":"role","role":"mason"},"context":context(),"selector":{"staged":true}});
    let r = e.dispatch(OP_RENDER, q, "operator");
    println!("staged role preview={r}");
    assert_eq!(r["bytes_utf8"], served["bytes_utf8"]);
}

#[test]
fn flush_reports_skipped_and_failed_targets_and_commits_resolved_once() {
    let e = Env::new("partial-flush");
    e.agent("good", "good-project");
    e.agent("missing", "missing-project");
    e.agent("invalid", "invalid-project");
    e.agent_source("good", "GOOD");
    e.agent_source("invalid", "BAD");
    std::fs::write(
        e.home
            .join(".config/cortexkit/agents/invalid/personas")
            .join(HEAD_ROLE)
            .join("PERSONA.md"),
        "---\nunknown_field: true\n---\nBAD",
    )
    .unwrap();
    let reply = e.flush();
    assert_eq!(reply["resolved"], json!(["agent:good"]), "{reply}");
    assert_eq!(
        reply["skipped"],
        json!([{"target":"agent:missing", "code":"project_directory_absent"}, {"target":"agent:test-operator", "code":"project_directory_absent"}])
    );
    assert_eq!(reply["failed"][0]["target"], "agent:invalid");
    assert_eq!(reply["changes"].as_array().unwrap().len(), 1);
    assert_eq!(
        e.store.persona_ledger_counts().unwrap()["persona_activation_event"],
        1
    );
    assert!(e
        .store
        .active_persona_revision("agent:missing")
        .unwrap()
        .is_none());
    assert!(e
        .store
        .active_persona_revision("agent:invalid")
        .unwrap()
        .is_none());
}

#[test]
fn historical_scope_allows_own_history_and_operator_but_refuses_foreign_rollback() {
    let e = Env::new("history-policy");
    e.agent("head-one", "p-one");
    e.agent("head-two", "p-two");
    e.agent_source("head-one", "ONE");
    e.agent_source("head-two", "TWO");
    e.flush();
    e.retire_head_role_for_history_test("head-one");
    let subject = |session: &str| {
        persona::authz::classify_subject(
            &AuthenticatedActor {
                session_id: session.into(),
            },
            &e.store,
        )
        .unwrap()
    };
    assert!(matches!(
        subject("head-two-session"),
        persona::authz::PersonaSubject::Operator { .. }
    ));
    assert_eq!(
        subject("head-one-session"),
        persona::authz::PersonaSubject::AgentSelf {
            agent_id: "head-one".into()
        }
    );
    let own = e
        .store
        .active_persona_revision("agent:head-one")
        .unwrap()
        .unwrap();
    let foreign = e
        .store
        .active_persona_revision("agent:head-two")
        .unwrap()
        .unwrap();
    let mut q = agent_request("head-one");
    q.as_object_mut().unwrap().remove("correlation");
    q["selector"] = json!({"source_revision_hash": own});
    assert_eq!(
        e.dispatch(OP_RENDER, q.clone(), "head-one-session")["bytes_utf8"],
        "ONE"
    );
    q["selector"] = json!({"source_revision_hash": foreign});
    assert_eq!(
        e.dispatch(OP_RENDER, q.clone(), "operator")["bytes_utf8"],
        "TWO"
    );
    assert_eq!(
        e.dispatch(OP_RENDER, q, "head-one-session")["error"]["code"],
        "persona_unknown_revision"
    );
    let rollback = e.dispatch("persona.rollback", json!({"targets":["agent:head-one"], "revision":{"source_revision_hash":foreign}, "expected_active":[{"target":"agent:head-one", "source_revision_hash":own}], "reason":"scope test"}), "head-one-session");
    assert_eq!(
        rollback["error"]["code"], "persona_unknown_revision",
        "{rollback}"
    );
    assert_eq!(
        e.store.active_persona_revision("agent:head-one").unwrap(),
        Some(own)
    );
}

#[test]
fn role_preview_has_no_publication_and_ignores_agent_namespace() {
    let e = Env::new("preview-no-publication");
    let other = e.project.join(".cortexkit/personas/mason");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(
        other.join("PERSONA.md"),
        "---\nunknown_field: true\n---\nWRONG",
    )
    .unwrap();
    let before = e.store.persona_ledger_counts().unwrap();
    let reply = e.dispatch(OP_RENDER, json!({"context_version":"persona-context/v2", "target":{"kind":"role","role":"mason"}, "context":context(), "selector":{"staged":true}}), "operator");
    assert!(reply["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("## Final result contract"));
    assert_eq!(before, e.store.persona_ledger_counts().unwrap());
    use prefrontal_core::store::role_good_revision::RoleGoodRevisionStore;
    let scope =
        role::derive_resolution_scope(&role::RoleRootInputs::from_environment(Some(&e.project)));
    assert!(e
        .store
        .list_role_good_revisions("mason", &scope)
        .unwrap()
        .is_empty());
}
