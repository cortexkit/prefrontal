#[path = "support/mason_material.rs"]
mod mason_material;
use mason_material::assert_mason_material;

use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::persona::{
    self,
    ops::dispatch_with_project,
    role,
    wire::{AuthenticatedActor, OP_MATERIAL},
};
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
    revisions: role::embedded_base::TestRoleRevisions,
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
            "persona-composition-{name}-{}-{nonce}",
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
            revisions: role::embedded_base::TestRoleRevisions::default(),
        }
    }

    fn write_at(&self, root: &Path, role: &str, body: &str, kind: &str, extra: &str) -> PathBuf {
        let dir = root.join(role);
        std::fs::create_dir_all(dir.join("fragments")).unwrap();
        std::fs::write(dir.join("PERSONA.md"),format!("---\nname: {role}\nversion: 1\ndisplay_name: Review\nlifecycle: both\nrouting:\n  iq: 100\n  eq: 90\ntools: []\nidentity:\n  source: registry\nactivation:\n  target: {kind}\n  contexts:\n    - model_family: gpt-5\n      harness: opencode\n{extra}---\n{body}\n")).unwrap();
        dir
    }
    fn set_role(&self, role: &str, body: &str, extra: &str) {
        self.revisions.set(role, &role_source(role, body, extra));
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
fn role_source(role: &str, body: &str, extra: &str) -> String {
    format!("---\nname: {role}\nversion: 1\ndisplay_name: Review\nlifecycle: both\nrouting:\n  iq: 100\n  eq: 90\ntools: []\nidentity:\n  source: registry\nactivation:\n  target: role\n  contexts:\n    - model_family: gpt-5\n      harness: opencode\n{extra}---\n{body}\n")
}
fn context(role: &str) -> Value {
    json!({"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":role},"model":{"provider":"openai","id":"gpt-5","family":"gpt-5","variant":"default"},"harness":{"id":"opencode","capabilities":{"steer_native":false,"enqueue_native":false}},"tools":{},"mcp":{},"demand":{"iq":100,"eq":90},"config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":true},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"UTC","locale":"en-US"}})
}
fn request(role: &str, unit: &str) -> Value {
    json!({"context_version":"persona-context/v2","kind":"role","target":role,"context":context(role),"correlation":{"invocation_id":unit}})
}

#[test]
fn review_raw_extends_is_not_rewritten() {
    let e = Env::new("raw-extends");
    e.set_role("mason", "{% raw %}{% extends \"mason\" %}{% endraw %}", "");
    let r = e.serve("mason", "call:raw-extends");
    println!("raw extends={r}");
    assert_mason_material(&r, "{% extends \"mason\" %}");
}
#[test]
fn review_good_history_memory_obeys_retention_cap() {
    let e = Env::new("history-memory");
    for n in 0..5 {
        e.set_role("mason", &format!("REVISION_{n}"), "");
        assert_mason_material(
            &e.serve("mason", &format!("call:history-{n}")),
            &format!("REVISION_{n}"),
        );
    }
    let scope =
        role::derive_resolution_scope(&role::RoleRootInputs::from_environment(Some(&e.project)));
    let durable = role::good::fetch_good_revisions(Some(&e.store), "mason", &scope).unwrap();
    let memory = role::good::fetch_good_revisions(None, "mason", &scope).unwrap();
    println!(
        "retained snapshots: durable={} memory={}",
        durable.len(),
        memory.len()
    );
    assert!(
        memory.len() <= role::retention::GOOD_HISTORY_RETENTION_CAP,
        "the daemon's source snapshot history must be bounded, not only its SQLite copy"
    );
}
#[test]
fn review_equal_timestamp_retention_keeps_newest_pointer_valid() {
    use prefrontal_core::store::role_good_revision::{
        RoleGoodRevisionRecord, RoleGoodRevisionStore,
    };
    let e = Env::new("history-pointer");
    for hash in ["a", "b", "c", "d", "a"] {
        e.store
            .persist_role_good_revision(&RoleGoodRevisionRecord {
                role_id: "mason".into(),
                resolution_scope: "scope".into(),
                source_revision_hash: hash.into(),
                tier_hashes: vec![],
                contract_hash: "".into(),
                rendered_digest: hash.into(),
                composed_source_snapshot: "{}".into(),
                served_at: 100,
            })
            .unwrap();
    }
    assert_eq!(
        e.store
            .get_newest_role_good("mason", "scope")
            .unwrap()
            .unwrap()
            .source_revision_hash,
        "a"
    );
    let evicted =
        role::retention::apply_good_history_retention(&e.store, "mason", "scope").unwrap();
    let newest = e.store.get_newest_role_good("mason", "scope").unwrap();
    println!(
        "same-ms eviction={evicted:?}; newest pointer resolves={}",
        newest.is_some()
    );
    assert!(
        newest.is_some(),
        "same-millisecond serves must not leave a dangling newest-good pointer"
    );
}

#[test]
fn control_agent_exact_tier_and_parsed_extends() {
    use persona::catalog::{load_catalog_role, CatalogRootInputs};
    let e = Env::new("agent-composition");
    e.write_at(
        &e.home.join(".config/cortexkit/personas"),
        "probe",
        "{% block prefix %}GLOBAL{% endblock %}",
        "agent",
        "",
    );
    e.write_at(
        &e.home.join(".config/cortexkit/workspaces/ws-one/personas"),
        "probe",
        "{% block prefix %}WORKSPACE{% endblock %}",
        "agent",
        "",
    );
    e.write_at(
        &e.project.join(".cortexkit/personas"),
        "probe",
        "{%- extends \"probe\" -%}",
        "agent",
        "extends:\n  role: probe\n  tier: global\n",
    );
    let mut inputs = CatalogRootInputs::from_environment(Some(&e.project));
    inputs.workspace_id = Some("ws-one".into());
    let render = || {
        load_catalog_role(&inputs, "probe", Some(&persona::ToolCatalog::default()))
            .unwrap()
            .unwrap()
            .templates
            .render(&context("probe"))
            .unwrap()
    };
    assert_eq!(render(), "GLOBAL");
    e.write_at(
        &e.project.join(".cortexkit/personas"),
        "probe",
        "{% raw %}{% extends \"probe\" %}{% endraw %}",
        "agent",
        "",
    );
    assert_eq!(render(), "{% extends \"probe\" %}");
}

#[test]
fn control_missing_declared_parent_refuses_in_both_loaders() {
    let e = Env::new("missing-parent");
    let extra = "extends:\n  role: mason\n  tier: global\n";
    e.set_role("mason", "{% extends \"mason\" %}", extra);
    let inputs = role::RoleRootInputs::from_environment(Some(&e.project));
    assert!(role::load_role(&inputs, "mason", Some(&persona::ToolCatalog::default())).is_err());
    e.write_at(
        &e.project.join(".cortexkit/personas"),
        "alfonso",
        "{% extends \"alfonso\" %}",
        "agent",
        "extends:\n  role: alfonso\n  tier: global\n",
    );
    let inputs = persona::catalog::CatalogRootInputs::from_environment(Some(&e.project));
    assert!(persona::catalog::load_catalog_role(
        &inputs,
        "alfonso",
        Some(&persona::ToolCatalog::default())
    )
    .is_err());
}

#[test]
fn control_retention_uses_publication_order_and_preserves_pins() {
    use prefrontal_core::store::role_good_revision::{
        RoleGoodRevisionRecord, RoleGoodRevisionStore,
    };
    let e = Env::new("retention-order-control");
    let record = |hash: &str, served_at| RoleGoodRevisionRecord {
        role_id: "mason".into(),
        resolution_scope: "scope".into(),
        source_revision_hash: hash.into(),
        tier_hashes: vec![],
        contract_hash: String::new(),
        rendered_digest: hash.into(),
        composed_source_snapshot: "{}".into(),
        served_at,
    };
    for hash in ["a", "b", "c", "d", "a"] {
        e.store
            .persist_role_good_revision(&record(hash, 100))
            .unwrap();
    }
    assert_eq!(
        e.store
            .list_role_good_revisions("mason", "scope")
            .unwrap()
            .iter()
            .map(|r| r.source_revision_hash.as_str())
            .collect::<Vec<_>>(),
        ["a", "d", "c", "b"]
    );
    assert_eq!(
        role::retention::apply_good_history_retention(&e.store, "mason", "scope").unwrap(),
        ["b"]
    );
    // A publication with an older wall-clock value must still keep its pointer alive.
    e.store
        .persist_role_good_revision(&record("older-clock", 1))
        .unwrap();
    assert_eq!(
        role::retention::apply_good_history_retention(&e.store, "mason", "scope").unwrap(),
        ["c"]
    );
    assert_eq!(
        e.store
            .get_newest_role_good("mason", "scope")
            .unwrap()
            .unwrap()
            .source_revision_hash,
        "older-clock"
    );
    assert_eq!(
        e.store
            .evict_oldest_good_revisions("mason", "scope", 0)
            .unwrap()
            .len(),
        2
    );
    assert!(e
        .store
        .get_newest_role_good("mason", "scope")
        .unwrap()
        .is_some());

    e.set_role("mason", "PINNED", "");
    let first = e.serve("mason", "call:retained-pin");
    let pin_hash = first["source_revision_hash"].as_str().unwrap();
    for n in 0..8 {
        e.set_role("mason", &format!("NEW_{n}"), "");
        assert_mason_material(
            &e.serve("mason", &format!("call:retention-control-{n}")),
            &format!("NEW_{n}"),
        );
    }
    let scope =
        role::derive_resolution_scope(&role::RoleRootInputs::from_environment(Some(&e.project)));
    let durable = role::good::fetch_good_revisions(Some(&e.store), "mason", &scope).unwrap();
    let memory = role::good::fetch_good_revisions(None, "mason", &scope).unwrap();
    assert_eq!(memory, durable);
    assert_eq!(memory.len(), role::retention::GOOD_HISTORY_RETENTION_CAP);
    assert!(!memory.iter().any(|r| r.source_revision_hash == pin_hash));
    assert_eq!(e.serve("mason", "call:retained-pin"), first);
    // A delayed publication of an already evicted row must not resurrect it.
    role::good::record_good_revision_in_memory(RoleGoodRevisionRecord {
        resolution_scope: scope.clone(),
        source_revision_hash: pin_hash.into(),
        ..record("unused", 1)
    });
    assert!(
        role::retention::apply_good_history_retention(&e.store, "mason", &scope)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        role::good::fetch_good_revisions(None, "mason", &scope).unwrap(),
        durable
    );
}

/// A role the catalog has retired keeps serving its last good bytes to a caller
/// that still asks for it from a scope that never captured one. The unified
/// sidekick cutover retired the three lane roles while the running host bundle
/// kept requesting them; every fresh worktree failed closed until the restart.
#[test]
fn control_retired_role_serves_its_newest_good_revision_from_any_scope() {
    let e = Env::new("retired-role");
    // The old binary shipped this role; the new binary can still read its retained capture.
    let source = Box::leak(role_source("retired.lane", "RETIRED_EDITION", "").into_boxed_str());
    let original = role::embedded_base::with_test_embedded_role("retired.lane", source, || {
        e.serve("retired.lane", "call:retired-capture")
    });
    assert_eq!(original["bytes_utf8"], "RETIRED_EDITION");
    let other = e.root.join("other-project");
    std::fs::create_dir_all(&other).unwrap();
    let served = dispatch_with_project(
        OP_MATERIAL,
        request("retired.lane", "call:retired-other-scope"),
        Some(AuthenticatedActor {
            session_id: "operator".into(),
            person: true,
        }),
        &e.store,
        Some(&other),
        Some(&persona::ToolCatalog::default()),
    );
    println!("retired other scope={served}");
    assert_eq!(
        served["bytes_utf8"], "RETIRED_EDITION",
        "a scope that never captured the role is served the role's newest good edition"
    );
    let never = dispatch_with_project(
        OP_MATERIAL,
        request("never.captured", "call:never"),
        Some(AuthenticatedActor {
            session_id: "operator".into(),
            person: true,
        }),
        &e.store,
        Some(&other),
        Some(&persona::ToolCatalog::default()),
    );
    assert!(
        never.get("bytes_utf8").is_none(),
        "a role nobody ever captured still fails closed: {never}"
    );
}
