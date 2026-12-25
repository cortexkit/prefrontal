#[path = "../support/mason_material.rs"]
mod mason_material;
use mason_material::assert_mason_material;

use prefrontal_core::rooms::types::RoomIdentity;
use std::path::{Path, PathBuf};

use prefrontal_core_module::persona::{
    self,
    ops::dispatch_with_project,
    role::{self},
    wire::{AuthenticatedActor, PersonaMaterialRequest, OP_MATERIAL},
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
struct Env {
    _guard: std::sync::MutexGuard<'static, ()>,
    root: PathBuf,
    project: PathBuf,
    home: PathBuf,
    old_home: Option<std::ffi::OsString>,
    store: std::sync::Arc<AlfonsoCoreStore>,
    revisions: role::embedded_base::TestRoleRevisions,
}
impl Env {
    fn new(name: &str) -> Self {
        let guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        role::clear_served_dispatch_cache();
        role::pin::clear_in_memory_pins();
        role::good::clear_good_history_memory();
        let root = prefrontal_test_support::scratch_root()
            .join("persona-coherence")
            .join(format!("{}-{name}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let project = root.join("project");
        let home = root.join("home");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        let old_home = std::env::var_os("HOME");
        std::env::set_var("HOME", &home);
        let store = open_migrated_for_tests(&dev_descriptor(
            &format!("plane-{name}"),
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
        rusqlite::Connection::open(root.join("store.db")).unwrap().execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('test-machine','remote','never_paired')",[]).unwrap();
        Self {
            _guard: guard,
            root,
            project,
            home,
            old_home,
            store: std::sync::Arc::new(store),
            revisions: role::embedded_base::TestRoleRevisions::default(),
        }
    }
    fn write_at(
        &self,
        root: &Path,
        role: &str,
        body: &str,
        kind: &str,
        fragments: bool,
    ) -> PathBuf {
        let dir = root.join(role);
        std::fs::create_dir_all(dir.join("fragments")).unwrap();
        let frag = if fragments { "fragments: [part]\n" } else { "" };
        std::fs::write(dir.join("PERSONA.md"), format!("---\nname: {role}\nversion: 1\ndisplay_name: Review\nlifecycle: both\nrouting:\n  iq: 100\n  eq: 90\ntools: []\nidentity:\n  source: registry\nactivation:\n  target: {kind}\n  contexts:\n    - model_family: gpt-5\n      harness: opencode\n{frag}---\n{body}\n")).unwrap();
        dir
    }
    fn set_mason(&self, body: &str) {
        let base = include_str!("../../role_base/mason/PERSONA.md");
        let (header, _) = base.split_once("\n---\n").unwrap();
        self.revisions
            .set("mason", &format!("{header}\n---\n{body}"));
    }
    fn dispatch(&self, op: &str, params: Value) -> Value {
        dispatch_with_project(
            op,
            params,
            Some(AuthenticatedActor {
                session_id: "operator".into(),
                person: true,
            }),
            &self.store,
            Some(&self.project),
            None,
        )
    }
    fn serve(&self, role: &str, unit: &str) -> Value {
        self.dispatch(OP_MATERIAL, request(role, json!({"invocation_id":unit})))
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
    json!({"agent":{"name":null,"agent_id":null,"project":null,"workspace":null,"role":role},"model":{"provider":"openai","id":"gpt-5","family":"gpt-5","variant":"default"},"harness":{"id":"opencode","capabilities":{"steer_native":false,"enqueue_native":false}},"tools":{},"mcp":{},"demand":{"iq":100,"eq":90},"config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":true},"status_line":{"gh":true},"substrates":{"default":"opencode","workloads":{}}},"env":{"os":"darwin","timezone":"UTC","locale":"en-US"}})
}
fn request(role: &str, correlation: Value) -> Value {
    json!({"context_version":"persona-context/v2","kind":"role","target":role,"context":context(role),"correlation":correlation})
}

#[test]
fn review_agent_capture_hash_is_coherent() {
    let e = Env::new("agent-reread");
    let roots = e.project.join(".cortexkit/personas");
    e.write_at(&roots, "alfonso", "ALPHA", "agent", false);
    let inputs = persona::catalog::CatalogRootInputs {
        folders: Some(persona::catalog::PersonFolders::under_home(&e.home)),
        project_root: Some(e.project.clone()),
        workspace_id: None,
        agent_id: Some("agent-one".into()),
    };
    let a = persona::catalog::load_catalog_role(&inputs, "alfonso", None)
        .unwrap()
        .unwrap();
    e.write_at(&roots, "alfonso", "BETA", "agent", false);
    let prepared_a = persona::revision::prepare_loaded_revision(&inputs, &a).unwrap();
    let b = persona::catalog::load_catalog_role(&inputs, "alfonso", None)
        .unwrap()
        .unwrap();
    let prepared_b = persona::revision::prepare_loaded_revision(&inputs, &b).unwrap();
    let mut ctx = context("alfonso");
    ctx["agent"]["name"] = json!("Agent");
    ctx["agent"]["agent_id"] = json!("agent-one");
    let bytes_a = prepared_a.templates.render(&ctx).unwrap();
    let bytes_b = prepared_b.templates.render(&ctx).unwrap();
    assert_eq!(bytes_a, "ALPHA");
    assert_eq!(bytes_b, "BETA");
    println!(
        "ALPHA hash={} BETA hash={}",
        prepared_a.source_revision_hash, prepared_b.source_revision_hash
    );
    assert_ne!(
        prepared_a.source_revision_hash, prepared_b.source_revision_hash,
        "different captured source bytes must not have the same identity"
    );
}
#[test]
fn review_target_rejects_unknown_fields_with_inferred_kind() {
    for kind in ["role", "agent"] {
        for explicit in [false, true] {
            let role = if kind == "role" { "mason" } else { "alfonso" };
            let mut req = request(role, json!({"invocation_id":"call:wire"}));
            req["kind"] = json!(kind);
            req["target"] = json!({"role":role});
            if kind == "agent" {
                req["target"]["agent_id"] = json!("agent-one");
                req["context"]["agent"]["agent_id"] = json!("agent-one");
                req["context"]["agent"]["name"] = json!("Agent");
            }
            if explicit {
                req["target"]["kind"] = json!(kind);
            }
            assert!(PersonaMaterialRequest::parse(&req).is_ok(), "{req}");
            req["target"]["surprise"] = json!(true);
            assert_eq!(
                PersonaMaterialRequest::parse(&req).unwrap_err().code,
                "invalid_request",
                "{req}"
            );
        }
    }
}
#[test]
fn review_model_family_is_an_optional_routing_hint() {
    let schema: Value = serde_json::from_str(persona::context::PERSONA_CONTEXT_V1_SCHEMA).unwrap();
    assert!(!schema["properties"]["model"]["required"]
        .as_array()
        .unwrap()
        .contains(&json!("family")));
    for family in [None, Some(Value::Null), Some(json!("unknown"))] {
        for version in ["persona-context/v1", "persona-context/v2"] {
            let mut req = request("mason", json!({"invocation_id":"call:family"}));
            req["context_version"] = json!(version);
            req["context"]["model"]
                .as_object_mut()
                .unwrap()
                .remove("family");
            if let Some(value) = &family {
                req["context"]["model"]["family"] = value.clone();
            }
            let result = PersonaMaterialRequest::parse(&req);
            assert!(result.is_ok(), "{req}");
        }
    }
}
#[tokio::test]
async fn review_task_cancel_evicts_spawn_pin_and_served_cache() {
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    use prefrontal_core_module::manager_runtime::ManagerRuntime;
    use std::sync::Arc;
    let e = Env::new("cancel");
    e.set_mason("PINNED_PREFIX");
    let r = e.dispatch(
        OP_MATERIAL,
        request(
            "mason",
            json!({"session_id":"spawn-cancel","turn_id":"one"}),
        ),
    );
    assert_mason_material(&r, "PINNED_PREFIX");
    let store = Arc::clone(&e.store);
    let row = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_review_cancel".into(),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("test-owner".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    store
        .set_task_session("bg_review_cancel", "spawn-cancel", row.row_version, 2)
        .unwrap();
    let rt = Arc::new(ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        e.root.join("connection.json"),
        e.root.join("store.db"),
        e.project.clone(),
    ));
    let cancelled = rt
        .dispatch(
            "manager.cancel",
            json!({"backgroundTaskId":"bg_review_cancel","reason":"audit cleanup"}),
        )
        .await
        .unwrap();
    let task = store.get_task("bg_review_cancel").unwrap().unwrap();
    println!(
        "cancel reply={cancelled}; state={:?}; spawn_pin={} served_cache={}",
        task.task_state,
        role::pin::get_spawn_pin("spawn-cancel", "mason").is_some(),
        role::get_served_dispatch_material("session:spawn-cancel", "mason").is_some()
    );
    assert_eq!(task.task_state.as_deref(), Some("cancelled"));
    assert!(
        role::pin::get_spawn_pin("spawn-cancel", "mason").is_none()
            && role::get_served_dispatch_material("session:spawn-cancel", "mason").is_none(),
        "terminal spawn must release both caches"
    );
    // The comment reviewer derives its facts from the captured spawn context; a released
    // session must not keep serving that context either.
    assert!(
        role::pin::get_spawn_context("spawn-cancel").is_none(),
        "terminal spawn must release the captured context"
    );
}
#[test]
fn review_material_identity_binds_context_and_source() {
    let e = Env::new("material-identity");
    e.set_mason("SAME BYTES");
    let a = e.serve("mason", "call:identity-a");
    let mut req = request("mason", json!({"invocation_id":"call:identity-b"}));
    req["context"]["model"]["id"] = json!("MiniMax-M2.5");
    let b = e.dispatch(OP_MATERIAL, req);
    assert_ne!(a["context_hash"], b["context_hash"]);
    assert_eq!(a["bytes_utf8"], b["bytes_utf8"]);
    println!(
        "context changed; material a={} b={}",
        a["material_hash"], b["material_hash"]
    );
    assert_ne!(
        a["material_hash"], b["material_hash"],
        "material identity must bind its input identities, not only output bytes"
    );
}
#[test]
fn review_published_schema_accepts_relaxed_model_id() {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let schema: Value = serde_json::from_str(persona::context::PERSONA_CONTEXT_V1_SCHEMA).unwrap();
    assert_eq!(
        schema["properties"]["model"]["properties"]["id"]["$ref"],
        "#/$defs/provider_token"
    );
    assert_eq!(
        persona::context::PERSONA_CONTEXT_V1_SCHEMA
            .matches("#/$defs/provider_token")
            .count(),
        1
    );
    let values = vec![
        json!("qwen3.5:397b"),
        json!("MiniMax-M2.5"),
        json!("é".repeat(128)),
        json!("a".repeat(256)),
        json!("a".repeat(257)),
        json!("é".repeat(129)),
        json!(""),
        json!("has space"),
        json!("tab\there"),
        json!("line\n"),
        json!("\u{85}"),
        json!("\u{2003}"),
        json!("\u{7f}"),
        json!("\u{0}"),
        json!(null),
        json!(42),
    ];
    // Evaluate the published token definition, including the schema's UTF-8 byte
    // extension. Python's regex engine is independent of the Rust token parser.
    let mut child = Command::new("python3")
        .args([
            "-c",
            r#"
import json, re, sys
schema, values = json.load(sys.stdin.buffer)
def valid(v):
    return (isinstance(v, str) and len(v) >= schema['minLength']
        and len(v) <= schema['maxLength']
        and len(v.encode('utf-8')) <= schema['x-maxUtf8Bytes']
        and re.search(schema['pattern'], v) is not None)
print(json.dumps([valid(v) for v in values]))
"#,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(
            serde_json::to_string(&json!([schema["$defs"]["provider_token"], values]))
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let accepted: Vec<bool> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(schema["$defs"]["provider_token"]["type"], "string");
    assert_eq!(
        accepted,
        vec![
            true, true, true, true, false, false, false, false, false, false, false, false, false,
            false, false, false
        ]
    );
    for (value, schema_accepts) in values.into_iter().zip(accepted) {
        let mut ctx = context("mason");
        ctx["model"]["id"] = value.clone();
        let parser_accepts = persona::context::PersonaContext::parse(
            &ctx,
            persona::context::ContextTargetKind::Role,
        )
        .is_ok();
        assert_eq!(parser_accepts, schema_accepts, "model.id={value}");
    }
}

#[test]
fn capture_keeps_fragment_and_manifest_bytes_after_source_deletion() {
    let e = Env::new("capture-fragment");
    let roots = e.project.join(".cortexkit/personas");
    let dir = e.write_at(&roots, "alfonso", "{% include \"part\" %}", "agent", true);
    std::fs::write(dir.join("fragments/part.md"), "CAPTURED").unwrap();
    let inputs = persona::catalog::CatalogRootInputs {
        folders: Some(persona::catalog::PersonFolders::under_home(&e.home)),
        project_root: Some(e.project.clone()),
        workspace_id: None,
        agent_id: Some("agent-one".into()),
    };
    let a = persona::catalog::load_catalog_role(&inputs, "alfonso", None)
        .unwrap()
        .unwrap();
    let before = persona::revision::prepare_loaded_revision(&inputs, &a).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    let after = persona::revision::prepare_loaded_revision(&inputs, &a).unwrap();
    assert_eq!(before.source_revision_hash, after.source_revision_hash);
    assert_eq!(
        after.templates.render(&context("alfonso")).unwrap(),
        "CAPTURED"
    );
}

#[test]
fn agent_unused_fragment_and_transitive_include_identity() {
    let e = Env::new("agent-closure");
    let roots = e.project.join(".cortexkit/personas");
    let dir = e.write_at(&roots, "alfonso", "FIXED_PREFIX", "agent", true);
    let fragment = dir.join("fragments/part.md");
    let inputs = persona::catalog::CatalogRootInputs {
        folders: Some(persona::catalog::PersonFolders::under_home(&e.home)),
        project_root: Some(e.project.clone()),
        workspace_id: None,
        agent_id: Some("agent-one".into()),
    };
    let prepare = || {
        let loaded = persona::catalog::load_catalog_role(&inputs, "alfonso", None)
            .unwrap()
            .unwrap();
        persona::revision::prepare_loaded_revision(&inputs, &loaded).unwrap()
    };
    std::fs::write(&fragment, "UNUSED_A").unwrap();
    let a = prepare();
    std::fs::write(&fragment, "UNUSED_B").unwrap();
    assert_eq!(a.source_revision_hash, prepare().source_revision_hash);
    let source = std::fs::read_to_string(dir.join("PERSONA.md"))
        .unwrap()
        .replace("fragments: [part]", "fragments: [part, nested]")
        .replace("FIXED_PREFIX", "{% include \"part\" %}");
    std::fs::write(dir.join("PERSONA.md"), source).unwrap();
    std::fs::write(&fragment, "{% include \"nested\" %}").unwrap();
    std::fs::write(dir.join("fragments/nested.md"), "NESTED_A").unwrap();
    let a = prepare();
    std::fs::write(dir.join("fragments/nested.md"), "NESTED_B").unwrap();
    let b = prepare();
    assert_ne!(a.source_revision_hash, b.source_revision_hash);
    assert_eq!(b.templates.sources["nested"], "NESTED_B");
}

#[test]
fn material_identity_remains_input_bound_on_pinned_and_degraded_replies() {
    let e = Env::new("identity-replay");
    e.set_mason("SAME BYTES");
    let req = request(
        "mason",
        json!({"session_id":"identity-session", "turn_id":"one"}),
    );
    let a = e.dispatch(OP_MATERIAL, req.clone());
    assert_mason_material(&a, "SAME BYTES");
    role::clear_served_dispatch_cache();
    let b = e.dispatch(OP_MATERIAL, req);
    assert_eq!(a["material_hash"], b["material_hash"]);
    let pin = role::pin::get_spawn_pin("identity-session", "mason").unwrap();
    assert_eq!(
        pin.rendered_digest,
        persona::revision::sha256_hex_bytes(a["bytes_utf8"].as_str().unwrap().as_bytes())
    );
    assert_ne!(a["material_hash"], pin.rendered_digest);
    e.set_mason("{{ missing }}");
    let mut req = request("mason", json!({"invocation_id":"call:degraded-identity"}));
    req["context"]["model"]["id"] = json!("MiniMax-M2.5");
    let degraded = e.dispatch(OP_MATERIAL, req);
    assert_mason_material(&degraded, "SAME BYTES");
    assert_eq!(a["source_revision_hash"], degraded["source_revision_hash"]);
    assert_ne!(a["context_hash"], degraded["context_hash"]);
    assert_ne!(a["material_hash"], degraded["material_hash"]);
}
