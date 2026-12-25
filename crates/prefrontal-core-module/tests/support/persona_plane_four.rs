use self::module::persona::{
    self,
    ops::dispatch_with_project,
    role,
    wire::{AuthenticatedActor, OP_FLUSH},
};
use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

/// Every Env swaps the process-wide HOME and clears process-global role caches, so
/// two live Envs in one test binary read each other's homes (a second test's
/// invalid agent persona vanished mid-flush and was activated as valid). One lock
/// per process, held for the Env's whole life; poison-tolerant because a failed
/// assertion in one test must not fail every later one.
///
/// The lock is the crate-wide HOME lock, not a fixture-private one: other test
/// modules in the same binary (knowhow, persona ops, manager runtime) swap HOME
/// under `knowhow::TEST_ENV_LOCK`, and a resolution scope derives from HOME, so
/// two locks let a neighbour's swap land between an Env's capture and its publish
/// (the 1-in-4 flake in `capture_tests` under parallel threads).
pub(crate) static PERSONA_ENV_LOCK: &std::sync::Mutex<()> = &module::knowhow::TEST_ENV_LOCK;

pub struct Env {
    pub root: PathBuf,
    pub project: PathBuf,
    pub(crate) home: PathBuf,
    pub(crate) old_home: Option<std::ffi::OsString>,
    pub store: AlfonsoCoreStore,
    _lock: std::sync::MutexGuard<'static, ()>,
}
impl Env {
    pub fn new(name: &str) -> Self {
        let lock = PERSONA_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        role::clear_served_dispatch_cache();
        role::pin::clear_in_memory_pins();
        role::good::clear_good_history_memory();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "persona-four-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let project = root.join("project");
        let home = root.join("home");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        let old_home = std::env::var_os("HOME");
        std::env::set_var("HOME", &home);
        let store = open_migrated_for_tests(&dev_descriptor(
            &format!("persona-four-{name}"),
            root.join("store.db").to_string_lossy().to_string(),
        ))
        .unwrap();
        store
            .seed_board_agent_for_tests("test-operator", &RoomIdentity::new("opencode", "operator"), prefrontal_core_store::agent_registry::AgentRole::Head)
            .unwrap();
        Self {
            root,
            project,
            home,
            old_home,
            store,
            _lock: lock,
        }
    }
    pub fn sql(&self, sql: &str) {
        rusqlite::Connection::open(self.root.join("store.db"))
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }
    pub fn agent(&self, id: &str, project: &str) {
        self.sql(&format!("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('test-machine','remote','never_paired'); INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES ('{id}','{id}','{id}','head','{project}','test-machine','opencode','{{\"server\":\"localhost\",\"session\":\"{id}-session\",\"version\":1}}',1,'live',1,1);"));
    }
    pub(crate) fn bind(&self, id: &str, root: &Path) {
        rusqlite::Connection::open(self.root.join("store.db")).unwrap().execute(
            "INSERT INTO agent_placement(project_id,roots_json) SELECT project_id,json_array(?2) FROM agent WHERE agent_id=?1",
            rusqlite::params![id,root.to_string_lossy()],
        ).unwrap();
    }
    pub(crate) fn source(&self, root: &Path, body: &str) {
        let dir = root.join(".cortexkit/personas/cortexkit.persona-swe-head");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("PERSONA.md"),format!("---\nname: cortexkit.persona-swe-head\nversion: 1\ndisplay_name: Fixture\nlifecycle: both\nrouting: {{iq: 100, eq: 90}}\ntools: []\nidentity: {{source: registry}}\nactivation:\n  target: agent\n  contexts:\n    - model_family: gpt-5\n      harness: opencode\n---\n{body}")).unwrap();
    }
    pub fn dispatch(&self, op: &str, q: Value, actor: &str) -> Value {
        dispatch_with_project(
            op,
            q,
            Some(AuthenticatedActor {
                session_id: actor.into(),
person: actor == "operator",

            }),
            &self.store,
            Some(&self.project),
            Some(&persona::ToolCatalog::default()),
        )
    }
    pub(crate) fn flush(&self) -> Value {
        self.dispatch(
            OP_FLUSH,
            json!({"selector":"global","reason":"review"}),
            "operator",
        )
    }
    pub fn scope(&self) -> String {
        role::derive_resolution_scope(&role::RoleRootInputs::from_environment(Some(&self.project)))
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
pub(crate) fn context(role: &str) -> Value {
    json!({"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":role},"model":{"provider":"openai","id":"gpt-5","family":"gpt-5","variant":"default"},"harness":{"id":"opencode","capabilities":{"steer_native":false,"enqueue_native":false}},"tools":{},"mcp":{},"demand":{"iq":100,"eq":90},"config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":true},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"UTC","locale":"en-US"}})
}
pub fn role_request(role: &str, unit: &str) -> Value {
    json!({"context_version":"persona-context/v2","kind":"role","target":role,"context":context(role),"correlation":{"invocation_id":unit}})
}
pub(crate) fn agent_request(id: &str) -> Value {
    let role = "cortexkit.persona-swe-head";
    let mut c = context(role);
    c["agent"] = json!({"name":id,"agent_id":id,"project":null,"workspace":null,"role":role});
    json!({"context_version":"persona-context/v1","target":{"kind":"agent","role":role,"agent_id":id},"context":c,"correlation":{"session_id":"review-session","turn_id":"review-turn"}})
}
