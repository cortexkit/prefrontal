//! Persona wire contract tests.
//!
//! All persona operations must be advertised in the manifest, accepted by
//! runtime handling, and reach their dispatch arms. Removing any registration
//! fails a test here.
//! - Transport identity: module dispatch without a transport-derived session
//!   identity is rejected with the `unauthenticated` envelope.

use std::sync::Arc;

use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use prefrontal_core_module::persona::wire::{
    advertised_operations, codes, handles, AuthenticatedActor, PersonaMaterialRequest,
    PersonaTarget, OP_ACTIVE_REVISION, OP_CHECK,
};
use prefrontal_core_store::{
    dev_descriptor, AlfonsoCoreStore, PersonaActivationInput, PersonaPointerWrite,
    PersonaRevisionWrite,
};
use serde_json::{json, Value};
use subc_protocol::manifest::ManagementOperationKind;

fn fresh_store(name: &str) -> Arc<AlfonsoCoreStore> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "persona_wire_{name}_{}_{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let module_id = format!("persona-wire-test-{name}-{}", std::process::id());
    Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            module_id.as_str(),
            dir.join("store.db").to_string_lossy().to_string(),
        ))
        .unwrap(),
    )
}

fn runtime(name: &str) -> (Arc<ManagerRuntime>, Arc<AlfonsoCoreStore>) {
    let store = fresh_store(name);
    let dir = prefrontal_test_support::scratch_root().join(format!("persona_wire_rt_{name}"));
    std::fs::create_dir_all(&dir).unwrap();
    let runtime = Arc::new(ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        dir.join("conn.json"),
        dir.join("store.db"),
        dir,
    ));
    (runtime, store)
}

fn session(id: &str) -> Option<AuthenticatedActor> {
    AuthenticatedActor::from_route_session(Some(id))
}

fn error_code(envelope: &Value) -> &str {
    envelope["error"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("expected an error envelope, got {envelope}"))
}

// ── Wire registration in all three places ─────────────────────────────

#[test]
fn unregistered_agent_material_request_shape_is_pinned() {
    let request = PersonaMaterialRequest::parse(&json!({
        "context_version": "persona-context/v1",
        "kind": "agent",
        "target": { "kind": "agent", "role": "swe-head" },
        "context": {
            "agent": { "name": null, "agent_id": null, "project": null, "workspace": null, "role": "swe-head" },
            "model": { "provider": "openai", "id": "gpt-5", "family": "gpt-5", "variant": "default" },
            "harness": { "id": "opencode", "capabilities": { "steer_native": false, "enqueue_native": false } },
            "tools": {}, "mcp": {}, "demand": { "iq": 100, "eq": 90 },
            "config": { "tools": { "mode": "work" }, "board": { "enabled": false }, "athena": { "enabled": false }, "status_line": { "gh": false }, "substrates": { "default": "opencode", "workloads": {} } },
            "env": { "os": "darwin", "timezone": "UTC", "locale": "en-US" }
        },
        "correlation": { "session_id": "session-without-registry-row", "turn_id": "turn-1" }
    }))
    .expect("wire accepts the role-only agent target with null identity");

    assert_eq!(
        request.target,
        PersonaTarget::UnregisteredAgent {
            role: "swe-head".into()
        }
    );
}

#[test]
fn persona_active_revision_returns_pointers_and_refuses_invalid_requests() {
    let (runtime, store) = runtime("active_revision");
    store
        .seed_board_agent_for_tests(
            "test-chair",
            &RoomIdentity::new("opencode", "ses_chair"),
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    // A Fonso's session isn't the person, whatever board it owns.
    for caller in ["untrusted", "ses_chair"] {
        assert_eq!(
            error_code(&runtime.dispatch_persona(
                OP_ACTIVE_REVISION,
                json!({"targets":["agent:one"]}),
                session(caller)
            )),
            codes::PERSONA_UNAUTHORIZED
        );
    }
    let hash = "a".repeat(64);
    let event = store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "operator".into(),
            actor_id: "operator".into(),
            selector: "global".into(),
            reason: "test".into(),
            created_at: 1,
            changes: vec![PersonaPointerWrite {
                target: "agent:one".into(),
                role: "alfonso".into(),
                source_revision_hash: hash.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: hash.clone(),
                role: "alfonso".into(),
                payload_json: "{}".into(),
                template_bundle_json: "{}".into(),
                created_at: 1,
            }],
            renders: vec![],
            fail_after_pointer_writes: None,
        })
        .unwrap();
    assert!(handles(OP_ACTIVE_REVISION));
    assert!(ManagerRuntime::handles(OP_ACTIVE_REVISION));
    assert_eq!(
        advertised_operations()
            .iter()
            .find(|op| op.name == OP_ACTIVE_REVISION)
            .unwrap()
            .kind,
        ManagementOperationKind::Query
    );
    let result = runtime.dispatch_persona(
        OP_ACTIVE_REVISION,
        json!({"targets":["agent:missing", "agent:one"]}),
        Some(AuthenticatedActor::person("ses_app")),
    );
    assert_eq!(
        result,
        json!({"revisions":[
            {"target":"agent:missing", "source_revision_hash":null, "activation_id":null},
            {"target":"agent:one", "source_revision_hash":hash, "activation_id":event.activation_id}
        ]})
    );
    for params in [
        json!({}),
        json!({"targets":[]}),
        json!({"targets":["role:mason"]}),
        json!({"targets":["agent:"]}),
        json!({"targets":[4]}),
        json!({"targets":vec!["agent:one"; 201]}),
        json!({"targets":["agent:one"], "extra":true}),
    ] {
        assert_eq!(
            error_code(&runtime.dispatch_persona(
                OP_ACTIVE_REVISION,
                params,
                Some(AuthenticatedActor::person("ses_app"))
            )),
            "invalid_params"
        );
    }
    assert_eq!(
        error_code(&runtime.dispatch_persona(
            OP_ACTIVE_REVISION,
            json!({"targets":["agent:one"]}),
            None
        )),
        codes::UNAUTHENTICATED
    );
}

#[test]
fn persona_ops_are_advertised_on_the_management_surface() {
    let ops = advertised_operations();
    let find = |name: &str| {
        ops.iter()
            .find(|op| op.name == name)
            .unwrap_or_else(|| panic!("`{name}` missing from manifest advertisement"))
    };
    assert_eq!(find(OP_CHECK).kind, ManagementOperationKind::Query);
}

#[test]
fn persona_ops_are_accepted_by_runtime_handling() {
    for op in advertised_operations().iter().map(|op| op.name.as_str()) {
        assert!(handles(op), "`{op}` missing from persona wire handling");
        assert!(
            ManagerRuntime::handles(op),
            "`{op}` missing from ManagerRuntime::handles"
        );
    }
    assert!(!handles("persona.unknown"));
}

#[test]
fn persona_ops_reach_their_dispatch_arms() {
    let (runtime, _store) = runtime("dispatch_arms");
    let envelope = runtime.dispatch_persona(
        OP_CHECK,
        json!({ "scope": "invalid" }),
        session("ses_chair"),
    );
    assert_eq!(error_code(&envelope), codes::INVALID_REQUEST);
    // A non-persona method is not silently absorbed by the persona arm.
    let unknown = runtime.dispatch_persona("persona.unknown", json!({}), session("ses_chair"));
    assert_eq!(error_code(&unknown), codes::INVALID_REQUEST);
    assert!(unknown["error"]["message"]
        .as_str()
        .unwrap()
        .contains("not a persona wire op"));
}

#[tokio::test]
async fn direct_generic_dispatch_preserves_each_operation_family_error_namespace() {
    // An absent identity is `unauthenticated` for every family: the catalog's closed
    // `persona_unauthorized` code names a PRESENT identity without authority, so a
    // caller can tell "bind a session" from "this session may not do that".
    let (runtime, _store) = runtime("direct_dispatch");
    for op in [OP_CHECK, OP_ACTIVE_REVISION] {
        let result = runtime
            .dispatch(op, json!({}))
            .await
            .expect("persona arm returns an envelope result, not a transport error");
        assert_eq!(error_code(&result), codes::UNAUTHENTICATED, "`{op}`");
    }
}

#[test]
fn an_empty_route_session_is_unauthenticated() {
    let (runtime, _store) = runtime("empty_session");
    for session in [None, Some(""), Some("   ")] {
        let envelope = runtime.dispatch_persona(
            OP_CHECK,
            json!({ "selector": "global" }),
            AuthenticatedActor::from_route_session(session),
        );
        assert_eq!(error_code(&envelope), codes::UNAUTHENTICATED, "{session:?}");
    }
}

#[test]
fn global_flush_target_report_wire_fixture() {
    let store = fresh_store("flush-report");
    store
        .seed_board_agent_for_tests(
            "test-operator",
            &RoomIdentity::new("opencode", "operator"),
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let reply = prefrontal_core_module::persona::ops::dispatch_with_project(
        "persona.flush",
        json!({"selector":"global", "reason":"wire fixture"}),
        Some(AuthenticatedActor {
            session_id: "operator".into(),
            person: true,
        }),
        &store,
        None,
        None,
    );
    assert_eq!(
        reply,
        json!({
            "selector":"global", "reason":"wire fixture", "activated":0, "changes":[],
            "resolved":[], "skipped":[{"target":"agent:test-operator","code":"project_directory_absent"}], "failed":[],
            "excluded":{"count":0,"reason":"no persona targets excluded"}
        })
    );
}

/// Recording an assembly never deletes old rows; that would put a delete on
/// every served turn's write. Expiry belongs to the retention pass, whose
/// default window is fourteen days.
#[test]
fn persona_assembly_record_expires_in_retention_after_fourteen_days() {
    use prefrontal_core_store::{
        PersonaAssemblyInput, PersonaRetentionConfig, PersonaServeCorrelation,
    };
    let (_directory, store, db) = assembly_store("assembly-retention");
    let now = 40 * 86_400_000;
    let write = |turn: &str, assembled_at| {
        store
            .record_persona_assembly(&PersonaAssemblyInput {
                correlation: PersonaServeCorrelation::Session {
                    session_id: "retention-session".into(),
                    turn_id: turn.into(),
                },
                activation_target: "session:retention-session".into(),
                material_hash: "a".repeat(64),
                suffix_sha256: "b".repeat(64),
                assembled_at,
            })
            .unwrap()
    };
    write("expired", now - 14 * 86_400_000 - 1);
    write("boundary", now - 14 * 86_400_000);
    write("current", now);
    let turns = || -> Vec<String> {
        db.prepare("SELECT turn_id FROM persona_assembly_record ORDER BY turn_id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert_eq!(turns(), vec!["boundary", "current", "expired"]);
    store
        .run_persona_retention(PersonaRetentionConfig::default(), now)
        .unwrap();
    assert_eq!(turns(), vec!["boundary", "current"]);
}

fn assembly_store(name: &str) -> (std::path::PathBuf, AlfonsoCoreStore, rusqlite::Connection) {
    // These tests exercise room behaviour, not announcement scoping; attribute
    // every room event this test thread appends to a test caller.
    prefrontal_core_store::bus_outbox::set_test_thread_room_caller(
        &prefrontal_core::rooms::types::RoomIdentity::new("test", "room-caller"),
    );
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let directory = prefrontal_test_support::scratch_root()
        .join(format!("{name}-{}-{nonce}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("store.db");
    let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        name,
        path.to_string_lossy().to_string(),
    ))
    .unwrap();
    let db = rusqlite::Connection::open(path).unwrap();
    (directory, store, db)
}
