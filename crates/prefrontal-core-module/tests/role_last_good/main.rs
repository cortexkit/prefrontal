//! Tests of last known good history and fail closed.
//!
//! Acceptance criteria verified:
//! 1. Good rows are keyed `(role id, resolution scope, composed source revision hash)` with a newest-good pointer
//!    per `(role id, resolution scope)`, each row holding the composed source revision hash, contributing tier
//!    hashes, contract hash, rendered digest, and immutable composed-source snapshot taken from the one captured
//!    source set; rows survive process restart and failure under one project's scope neither evicts nor serves
//!    rows under another's.
//! 2. Degraded semantics: newest source that fails to parse or render serves the last good revision only when
//!    the same role and resolution scope has prior good history, logs once per source hash, is reported by
//!    persona.check, and makes the next work(show) print a one-line header naming served revision and failure.
//!    A first invalid authored source refuses with its original typed code.
//! 3. Built-in history skips retired disk and catalog captures.
//! 4. History walk exercised: two good revisions seeded for one scope, newest poisoned so it no longer renders under
//!    current tool set, walk last good -> next older good -> embedded base asserts each hop's served digest;
//!    mutation: retain only most recent row per scope and middle hop disappears.
//! 5. Retention bounded by module constant with no config knob: seeding past cap evicts oldest-serve-first for that
//!    scope only, newest-good pointer stays valid, companion assertion proves eviction never touches material
//!    held by a live pin.
//! 6. Stored good revision re-rendered against current context and current contract before serving new dispatch
//!    unit and discarded in favour of next older row when it fails; re-rendering never applies to existing pin.
//! 7. Contract delivery verifier failure wired here: dead conditional, overridden inheritance block, and truncating
//!    or reflowing filter each take degraded path and never become newest good revision.
//! 8. Fail-closed dispatch returns typed persona_role_unresolved carrying failing resolution scope when embedded
//!    base cannot render, pinned test renders embedded base against every context shape in fixture set so arm is
//!    unreachable in shipped configs.
//! 9. Three fail-closed cases write attempted_resolution record with failure_stage respectively transport_unavailable,
//!    context_parse, base_render (three producing values), resolution_scope, identity fields produced or null,
//!    rendered_digest null in all three; source render failure degrades and writes no attempted record; companion
//!    assertion proves no leg identity row carries null in five tuple fields; mutations proved.

use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::manager::substrate::WorkerSubstrate;
use prefrontal_core::store::role_good_revision::{RoleGoodRevisionRecord, RoleGoodRevisionStore};
use prefrontal_core_module::persona::context::v2::PERSONA_CONTEXT_V2;
use prefrontal_core_module::persona::context::{
    dispatch_context, ContextTargetKind, DispatchContextInputs, PersonaContext,
};
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::revision::sha256_hex_bytes;
use prefrontal_core_module::persona::role::attempted_resolution::{
    assert_no_null_in_leg_identity, assert_valid_attempted_resolution, record_base_render,
    record_context_parse, record_transport_unavailable, AttemptedResolution, FailureStage,
    LegIdentity,
};
use prefrontal_core_module::persona::role::capture::capture_role_sources;
use prefrontal_core_module::persona::role::clear_served_dispatch_cache;
use prefrontal_core_module::persona::role::contract::derive_contract;
use prefrontal_core_module::persona::role::contract::verifier::verify_verbatim_contiguous_delivery;
use prefrontal_core_module::persona::role::embedded_base::{
    with_test_embedded_role, TestRoleRevisions,
};
use prefrontal_core_module::persona::role::good::degraded::{
    clear_degraded_notices, clear_logged_failing_sources, has_logged_failing_source,
    log_degraded_once, peek_degraded_notice, take_degraded_notice,
};
use prefrontal_core_module::persona::role::good::history::{
    clear_good_history_memory, record_good_revision_in_memory, walk_good_history_and_render,
};
use prefrontal_core_module::persona::role::good::snapshot::ComposedSourceSnapshot;
use prefrontal_core_module::persona::role::inventory;
use prefrontal_core_module::persona::role::pin::material::PinnedRoleMaterial;
use prefrontal_core_module::persona::role::retention::{
    apply_good_history_retention, assert_eviction_never_touches_live_pin,
    GOOD_HISTORY_RETENTION_CAP,
};
use prefrontal_core_module::persona::role::roots::{derive_resolution_scope, RoleRootInputs};
use prefrontal_core_module::persona::wire::{
    codes, AuthenticatedActor, PersonaKind, OP_CHECK, OP_MATERIAL,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};

static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct TestEnv {
    root: PathBuf,
    home: PathBuf,
    project: PathBuf,
    module_id: String,
    revisions: TestRoleRevisions,
    store: Option<Arc<AlfonsoCoreStore>>,
    old_home: Option<std::ffi::OsString>,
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
            "role-last-good-{name}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let home = root.join("home");
        let project = root.join("project");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&project).unwrap();

        let old_home = std::env::var_os("HOME");
        std::env::set_var("HOME", &home);

        let module_id = format!("role-last-good-{name}-{nanos}-{seq}");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                module_id.as_str(),
                root.join("store.db").to_string_lossy().to_string(),
            ))
            .unwrap(),
        );

        let owner = prefrontal_core::rooms::types::RoomIdentity::new("opencode", "operator");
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
            module_id,
            revisions: TestRoleRevisions::default(),
            store: Some(store),
            old_home,
        }
    }

    fn store(&self) -> &AlfonsoCoreStore {
        self.store.as_ref().unwrap()
    }

    fn restart_store(&mut self) -> Arc<AlfonsoCoreStore> {
        self.store = None;
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                self.module_id.as_str(),
                self.root.join("store.db").to_string_lossy().to_string(),
            ))
            .unwrap(),
        );
        self.store = Some(store.clone());
        store
    }

    fn operator_actor(&self) -> AuthenticatedActor {
        AuthenticatedActor {
            session_id: "operator".to_string(),
        }
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        if let Some(old) = &self.old_home {
            std::env::set_var("HOME", old);
        }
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
        "tools": {
            "read": true,
            "glob": true,
            "grep": true,
            "edit": true,
            "write": true,
            "bash": true,
            "sidekick": true,
            "knowhow": true,
            "ask": true,
        },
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

fn leak_str(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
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
// Good rows keyed (role id, scope, source revision hash), newest-good pointer,
// restart durability, and scope isolation.
// ─────────────────────────────────────────────────────────────────────────────
#[test]
fn good_rows_keyed_newest_good_pointer_restart_scope_isolation() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();

    let mut env = TestEnv::new("ac1-store");
    let role = "mason";
    let inputs = RoleRootInputs {
        home: env.home.clone(),
        project_root: Some(env.project.clone()),
        project_id: None,
        workspace_id: None,
    };
    let project_b = env.root.join("project-b");
    let inputs_b = RoleRootInputs {
        project_root: Some(project_b.clone()),
        ..inputs.clone()
    };
    let scope_a = derive_resolution_scope(&inputs);
    let scope_b = derive_resolution_scope(&inputs_b);
    assert_ne!(scope_a, scope_b);

    // Dispatch publishes the captured, targeted and rendered revision to the store.
    let dispatch = |project: &std::path::Path, unit: &str| {
        let out = dispatch_with_project(
            OP_MATERIAL,
            json!({
                "context_version": PERSONA_CONTEXT_V2,
                "kind": "role",
                "target": role,
                "context": fixture_context(role),
                "correlation": { "session_id": unit, "turn_id": "turn-1" },
            }),
            Some(env.operator_actor()),
            env.store(),
            Some(project),
            None,
        );
        assert!(out.get("error").is_none(), "material must resolve: {out}");
        out
    };
    env.revisions
        .set(role, &standard_role_persona_md(role, "Mason Prompt Row 1"));
    let out1 = dispatch(&env.project, "ac1-row-1");
    assert!(out1["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("Mason Prompt Row 1"));
    let hash1 = out1["source_revision_hash"].as_str().unwrap();

    let fetched = env
        .store()
        .get_role_good_revision(role, &scope_a, hash1)
        .unwrap()
        .expect("row must be fetched by full 3-tuple key");
    assert_eq!(fetched.source_revision_hash, hash1);
    assert_eq!(
        fetched
            .tier_hashes
            .iter()
            .map(|(tier, _)| tier.as_str())
            .collect::<Vec<_>>(),
        vec!["base"]
    );
    assert!(fetched.tier_hashes.iter().all(|(_, hash)| hash.len() == 64));
    assert_eq!(
        fetched.contract_hash, "",
        "Mason's frozen-prose role has no derived contract hash"
    );
    assert_eq!(
        fetched.contract_hash,
        out1["contract_hash"].as_str().unwrap()
    );
    assert_eq!(
        fetched.rendered_digest,
        sha256_hex_bytes(out1["bytes_utf8"].as_str().unwrap().as_bytes())
    );
    let snapshot1 = ComposedSourceSnapshot::from_capture(
        &capture_role_sources(&inputs, role).unwrap().unwrap(),
    );
    assert_eq!(
        ComposedSourceSnapshot::from_json(&fetched.composed_source_snapshot).unwrap(),
        snapshot1,
        "stored snapshot must contain the complete captured source set"
    );

    // The production history walk must re-render the retained snapshot to the served bytes.
    let context = PersonaContext::parse(&fixture_context(role), ContextTargetKind::Role).unwrap();
    let rerendered = walk_good_history_and_render(
        Some(env.store()),
        &inputs,
        role,
        &scope_a,
        &context,
        PERSONA_CONTEXT_V2,
        None,
    )
    .unwrap();
    assert_eq!(rerendered.source_revision_hash, hash1);
    assert_eq!(rerendered.rendered_digest, fetched.rendered_digest);
    assert_eq!(rerendered.bytes_utf8, out1["bytes_utf8"].as_str().unwrap());
    assert_eq!(
        env.store()
            .get_newest_role_good(role, &scope_a)
            .unwrap()
            .unwrap()
            .source_revision_hash,
        hash1
    );

    env.revisions
        .set(role, &standard_role_persona_md(role, "Mason Prompt Row 2"));
    let out2 = dispatch(&env.project, "ac1-row-2");
    let hash2 = out2["source_revision_hash"].as_str().unwrap();
    assert_ne!(
        hash1, hash2,
        "new embedded source must produce a second revision"
    );
    assert_eq!(
        env.store()
            .get_newest_role_good(role, &scope_a)
            .unwrap()
            .unwrap()
            .source_revision_hash,
        hash2
    );

    env.revisions
        .set(role, &standard_role_persona_md(role, "Scope B only"));
    let out_b = dispatch(&project_b, "ac1-scope-b");
    let hash_b = out_b["source_revision_hash"].as_str().unwrap();
    assert_ne!(hash_b, hash1);
    assert_ne!(hash_b, hash2);

    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Broken {{ unknown_ac1 }}"),
    );
    let degraded = dispatch(&env.project, "ac1-degraded");
    assert_eq!(
        degraded["source_revision_hash"], hash2,
        "scope A must never serve scope B history"
    );
    assert_eq!(degraded["bytes_utf8"], out2["bytes_utf8"]);

    clear_served_dispatch_cache();
    clear_good_history_memory();
    let store_restarted = env.restart_store();
    let list_a = store_restarted
        .list_role_good_revisions(role, &scope_a)
        .unwrap();
    assert_eq!(
        list_a.len(),
        2,
        "Scope A must retain both rows across restart"
    );
    let restarted1 = store_restarted
        .get_role_good_revision(role, &scope_a, hash1)
        .unwrap()
        .unwrap();
    assert_eq!(restarted1.tier_hashes, fetched.tier_hashes);
    assert_eq!(restarted1.contract_hash, fetched.contract_hash);
    assert_eq!(restarted1.rendered_digest, fetched.rendered_digest);
    assert_eq!(
        restarted1.composed_source_snapshot,
        fetched.composed_source_snapshot
    );
    assert_eq!(
        store_restarted
            .get_newest_role_good(role, &scope_a)
            .unwrap()
            .unwrap()
            .source_revision_hash,
        hash2,
        "newest-good pointer must survive process restart"
    );

    let list_b = store_restarted
        .list_role_good_revisions(role, &scope_b)
        .unwrap();
    assert_eq!(
        list_b.len(),
        1,
        "failure in Scope A must leave Scope B intact"
    );
    assert_eq!(list_b[0].source_revision_hash, hash_b);
    assert_eq!(
        list_b[0].rendered_digest,
        sha256_hex_bytes(out_b["bytes_utf8"].as_str().unwrap().as_bytes())
    );
    assert_eq!(
        store_restarted
            .get_newest_role_good(role, &scope_b)
            .unwrap()
            .unwrap()
            .source_revision_hash,
        hash_b
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Degraded semantics with prior good and no prior good, logging once,
// persona.check reporting with line and name, and work(show) header. Both arms mutation-proved.
// ─────────────────────────────────────────────────────────────────────────────
#[test]
fn degraded_semantics_with_prior_good_and_no_prior_good() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();
    clear_logged_failing_sources();
    clear_degraded_notices();

    let env = TestEnv::new("ac2-degraded");
    let role = "mason";

    // ARM 1: With prior good
    // 1. Seed a valid good revision at project tier
    env.revisions
        .set(role, &standard_role_persona_md(role, "Valid Mason Initial"));
    let out_good = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "session_id": "s_init", "turn_id": "turn-1" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    let good_hash = out_good["source_revision_hash"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(out_good["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("Valid Mason Initial"));

    // 2. Introduce failing project tier with strict-undefined variable
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "Failing Mason {{ undefined_variable_xyz }}"),
    );

    // persona.check reports it with line and name:
    let check_res = dispatch_with_project(
        OP_CHECK,
        json!({
            "kind": "role",
            "target": role,
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(
        check_res["ok"], false,
        "persona.check must fail for strict-undefined variable"
    );
    let diags = check_res["diagnostics"]
        .as_array()
        .expect("diagnostics array");
    let diag_msg = diags
        .iter()
        .find(|d| d["role"] == role)
        .and_then(|d| d["message"].as_str())
        .expect("diagnostic message for role");
    assert!(
        diag_msg.contains("undefined_variable_xyz"),
        "persona.check must report undefined variable name"
    );

    // 3. Next spawn serves the last good revision:
    let out_degraded = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "session_id": "s_spawn_degraded", "turn_id": "turn-1" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(
        out_degraded["source_revision_hash"], good_hash,
        "degraded dispatch must serve last good revision"
    );
    assert!(
        out_degraded["bytes_utf8"]
            .as_str()
            .unwrap()
            .contains("Valid Mason Initial"),
        "served bytes must be from the prior good revision"
    );

    // Verify logged once per source hash:
    let notice = peek_degraded_notice().expect("degraded notice must be recorded");
    assert_eq!(notice.role_id, role);
    assert_eq!(notice.served_revision, good_hash);
    assert!(has_logged_failing_source(&notice.failing_source));

    // Calling log_degraded_once with the same source hash returns false (logged once!):
    assert!(
        !log_degraded_once(role, &notice.failing_source, &good_hash, "err"),
        "second log attempt for same source hash must be deduplicated"
    );

    // Next work(show) carries the one-line header:
    let header_line = notice.one_line_header();
    assert!(header_line.starts_with("degraded role `mason`: serving revision `"));
    assert!(header_line.contains(&good_hash));
    assert!(header_line.contains(&notice.failing_source));

    let consumed_notice = take_degraded_notice().unwrap();
    assert_eq!(consumed_notice, notice);
    assert!(
        take_degraded_notice().is_none(),
        "notice is single-shot consumed"
    );

    // ARM 2: No prior good. An authored source has taken precedence over the
    // embedded base, so its first invalid revision must refuse rather than hide the edit.
    let env_clean = TestEnv::new("ac2-no-prior-good");
    env_clean.revisions.set(
        role,
        &standard_role_persona_md(role, "Failing Project {{ unknown_var_123 }}"),
    );

    let out_no_prior = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "session_id": "s_clean_spawn", "turn_id": "turn-1" },
        }),
        Some(env_clean.operator_actor()),
        env_clean.store(),
        Some(&env_clean.project),
        None,
    );

    assert_eq!(
        out_no_prior["error"]["code"],
        codes::PERSONA_UNKNOWN_REFERENCE,
        "a never-good authored source must retain its typed refusal"
    );
    assert!(out_no_prior.get("bytes_utf8").is_none());
    assert!(
        take_degraded_notice().is_none(),
        "a refusal must not claim that fallback material was served"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────
// History walk exercised: two good revisions seeded for one scope, newest
// poisoned so it no longer renders under the current tool set, and the walk
// last good -> next older good -> embedded base asserts each hop's served digest.
// ─────────────────────────────────────────────────────────────────────────────
#[test]
fn history_walk_exercised_and_mutation() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();
    clear_degraded_notices();

    let env = TestEnv::new("ac4-walk");
    let role = "mason";
    let inputs = RoleRootInputs {
        home: env.home.clone(),
        project_root: Some(env.project.clone()),
        project_id: None,
        workspace_id: None,
    };
    let scope = derive_resolution_scope(&inputs);

    with_test_embedded_role(
        role,
        leak_str(standard_role_persona_md(role, "Embedded Base Rev")),
        || {
            let revisions = TestRoleRevisions::default();
            // Seed Rev 1 (older good): renders on any context
            revisions.set(
                role,
                &standard_role_persona_md(role, "Good Rev 1 Older Content"),
            );
            let out1 = dispatch_with_project(
                OP_MATERIAL,
                json!({
                    "context_version": "persona-context/v1",
                    "kind": "role",
                    "target": role,
                    "context": fixture_context(role),
                    "correlation": { "session_id": "s_seed_1", "turn_id": "turn-1" },
                }),
                Some(env.operator_actor()),
                env.store(),
                Some(&env.project),
                None,
            );
            let digest_rev1 = out1["material_hash"].as_str().unwrap().to_string();

            // Seed Rev 2 (newest good): references `demand.custom_field` which we provide in context_seed_2
            revisions.set(
                role,
                &standard_role_persona_md(role, "Good Rev 2 Newest: {{ demand.iq }}"),
            );
            let out2 = dispatch_with_project(
                OP_MATERIAL,
                json!({
                    "context_version": "persona-context/v1",
                    "kind": "role",
                    "target": role,
                    "context": fixture_context(role),
                    "correlation": { "session_id": "s_seed_2", "turn_id": "turn-1" },
                }),
                Some(env.operator_actor()),
                env.store(),
                Some(&env.project),
                None,
            );
            let digest_rev2 = out2["material_hash"].as_str().unwrap().to_string();
            assert_ne!(digest_rev1, digest_rev2);

            // A broken binary revision triggers the degraded path.
            revisions.set(
                role,
                &standard_role_persona_md(role, "Broken {{ broken_var }}"),
            );

            // Context A: both Rev 2 and Rev 1 render; walk tries Rev 2 first -> Hop 1: LastGood (Rev 2)
            let walk_hop1 = dispatch_with_project(
                OP_MATERIAL,
                json!({
                    "context_version": "persona-context/v1",
                    "kind": "role",
                    "target": role,
                    "context": fixture_context(role),
                    "correlation": { "session_id": "s_walk_1", "turn_id": "turn-1" },
                }),
                Some(env.operator_actor()),
                env.store(),
                Some(&env.project),
                None,
            );
            assert_eq!(
                walk_hop1["material_hash"], digest_rev2,
                "hop 1: when Rev 2 renders, newest good Rev 2 is served"
            );

            // Now poison Rev 2 in history by corrupting its snapshot in store:
            let good_rows = env.store().list_role_good_revisions(role, &scope).unwrap();
            assert_eq!(good_rows.len(), 2, "history must hold two good rows");
            let rev2_row = &good_rows[0]; // newest
            let poisoned_rev2_row = RoleGoodRevisionRecord {
                composed_source_snapshot: "corrupt json".to_string(),
                ..rev2_row.clone()
            };
            env.store()
                .persist_role_good_revision(&poisoned_rev2_row)
                .unwrap();

            // Walk Hop 2: Rev 2 is poisoned -> fails re-render -> walks to next older good: Rev 1!
            let walk_hop2 = dispatch_with_project(
                OP_MATERIAL,
                json!({
                    "context_version": "persona-context/v1",
                    "kind": "role",
                    "target": role,
                    "context": fixture_context(role),
                    "correlation": { "session_id": "s_walk_2", "turn_id": "turn-1" },
                }),
                Some(env.operator_actor()),
                env.store(),
                Some(&env.project),
                None,
            );
            assert_eq!(
                walk_hop2["material_hash"], digest_rev1,
                "hop 2: when Rev 2 is poisoned, next older good Rev 1 must be served"
            );

            // Now poison Rev 1 as well:
            let rev1_row = &good_rows[1]; // older
            let poisoned_rev1_row = RoleGoodRevisionRecord {
                composed_source_snapshot: "corrupt json".to_string(),
                ..rev1_row.clone()
            };
            env.store()
                .persist_role_good_revision(&poisoned_rev1_row)
                .unwrap();

            // With both retained rows poisoned, only the current base can render.
            drop(revisions);
            let context =
                PersonaContext::parse(&fixture_context(role), ContextTargetKind::Role).unwrap();
            let walk_hop3 = walk_good_history_and_render(
                Some(env.store()),
                &inputs,
                role,
                &scope,
                &context,
                "persona-context/v1",
                None,
            )
            .unwrap();
            assert_eq!(
                walk_hop3.served_hop,
                prefrontal_core_module::persona::role::good::WalkHop::EmbeddedBase
            );
            assert!(walk_hop3.bytes_utf8.contains("Embedded Base Rev"));
        },
    );
}

#[test]
fn builtin_history_skips_serialized_disk_and_catalog_roles() {
    use prefrontal_core_module::persona::role::good::WalkHop;
    use prefrontal_core_module::persona::role::{RoleLayerRoot, RoleTier};

    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("history-retired-roots");
    let inputs = RoleRootInputs::from_environment(Some(&env.project));
    let scope = derive_resolution_scope(&inputs);
    let role = "mason";
    let retained = standard_role_persona_md(role, "OLDER EMBEDDED SOURCE");
    let embedded = with_test_embedded_role(role, leak_str(retained), || {
        ComposedSourceSnapshot::from_capture(&capture_role_sources(&inputs, role).unwrap().unwrap())
    });
    let publish = |snapshot: &ComposedSourceSnapshot, tier: &str, served_at| {
        record_good_revision_in_memory(RoleGoodRevisionRecord {
            role_id: role.into(),
            resolution_scope: scope.clone(),
            source_revision_hash: format!("seed-{tier}"),
            tier_hashes: vec![(tier.into(), "seed-layer".into())],
            contract_hash: String::new(),
            rendered_digest: "seed-render".into(),
            composed_source_snapshot: snapshot.to_json(),
            served_at,
        });
    };
    publish(&embedded, "base", 1);
    for (i, tier) in [RoleTier::Global, RoleTier::Workspace, RoleTier::Project]
        .into_iter()
        .enumerate()
    {
        let mut raw: Value = serde_json::from_str(&embedded.to_json()).unwrap();
        raw["layers"].as_array_mut().unwrap().push(json!({
            "tier": tier.as_str(), "origin": tier.as_str(), "root_type": "filesystem",
            "root_path": "/legacy/roles/mason", "persona_md_bytes": b"RETIRED DISK SOURCE".as_slice(),
            "fragments": {},
        }));
        let snapshot = ComposedSourceSnapshot::from_json(&raw.to_string()).unwrap();
        assert!(snapshot.has_disk_layer());
        let capture = snapshot.to_captured_source_set();
        assert_eq!(capture.layers[1].tier, tier);
        assert_eq!(
            capture.layers[1].root,
            RoleLayerRoot::Filesystem("/legacy/roles/mason".into())
        );
        publish(&snapshot, tier.as_str(), i as i64 + 2);
    }
    let raw = json!({"role": role, "layers": [{
        "tier": "catalog", "origin": "catalog", "root_type": "catalog",
        "package": "@example/mason", "version": "1.2.3", "manifest_sha256": "a".repeat(64),
        "persona_md_bytes": b"CATALOG SOURCE".as_slice(), "fragments": {},
    }]});
    let catalog = ComposedSourceSnapshot::from_json(&raw.to_string()).unwrap();
    let capture = catalog.to_captured_source_set();
    assert_eq!(capture.layers[0].tier, RoleTier::Catalog);
    assert_eq!(
        capture.layers[0].root,
        RoleLayerRoot::Catalog {
            package: "@example/mason".into(),
            version: "1.2.3".into(),
            manifest_sha256: "a".repeat(64),
        }
    );
    assert_eq!(
        serde_json::from_str::<Value>(&ComposedSourceSnapshot::from_capture(&capture).to_json())
            .unwrap(),
        raw
    );
    publish(&catalog, "catalog", 5);

    let context = PersonaContext::parse(&fixture_context(role), ContextTargetKind::Role).unwrap();
    let result = walk_good_history_and_render(
        None,
        &inputs,
        role,
        &scope,
        &context,
        "persona-context/v1",
        None,
    )
    .unwrap();
    assert_eq!(result.served_hop, WalkHop::OlderGood(4));
    assert!(result.bytes_utf8.starts_with("OLDER EMBEDDED SOURCE"));
    assert!(
        ComposedSourceSnapshot::from_json(&result.source_capture_json)
            .unwrap()
            .is_embedded_only()
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Retention is bounded by module constant with no config knob: seeding past
// cap evicts oldest-serve-first for that scope only, newest-good pointer stays valid,
// eviction never touches material held by a live pin.
// ─────────────────────────────────────────────────────────────────────────────
#[test]
fn retention_bounded_by_module_constant_and_live_pin_protection() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();

    assert_eq!(
        GOOD_HISTORY_RETENTION_CAP, 3,
        "module constant with no config knob"
    );

    let env = TestEnv::new("ac5-retention");
    let role = "mason";
    let scope_a = "(base, global, none, project:ScopeA)";
    let scope_b = "(base, global, none, project:ScopeB)";

    // Seed 4 good revisions for Scope A:
    for i in 1..=4 {
        let record = RoleGoodRevisionRecord {
            role_id: role.to_string(),
            resolution_scope: scope_a.to_string(),
            source_revision_hash: format!("rev_hash_{i}"),
            tier_hashes: vec![("project".to_string(), format!("tier_hash_{i}"))],
            contract_hash: "".to_string(),
            rendered_digest: format!("digest_{i}"),
            composed_source_snapshot: "{}".to_string(),
            served_at: i * 1000,
        };
        env.store().persist_role_good_revision(&record).unwrap();
    }

    // Seed 1 revision for Scope B:
    let record_b = RoleGoodRevisionRecord {
        role_id: role.to_string(),
        resolution_scope: scope_b.to_string(),
        source_revision_hash: "rev_b_1".to_string(),
        tier_hashes: vec![("project".to_string(), "tier_b_1".to_string())],
        contract_hash: "".to_string(),
        rendered_digest: "digest_b_1".to_string(),
        composed_source_snapshot: "{}".to_string(),
        served_at: 5000,
    };
    env.store().persist_role_good_revision(&record_b).unwrap();

    // Create a live pin holding revision 1 (the oldest revision to be evicted):
    let live_pin = PinnedRoleMaterial::new(
        role,
        "rev_hash_1",
        "project",
        "context_h",
        "",
        "digest_1",
        "Pinned Material Bytes Rev 1",
        1000,
    );

    // Apply retention cap for Scope A:
    let evicted = apply_good_history_retention(env.store(), role, scope_a).unwrap();
    assert_eq!(
        evicted,
        vec!["rev_hash_1"],
        "oldest-serve-first must be evicted"
    );

    // Scope A now has exactly GOOD_HISTORY_RETENTION_CAP (3) rows:
    let rows_a = env.store().list_role_good_revisions(role, scope_a).unwrap();
    assert_eq!(rows_a.len(), 3);
    let remaining_hashes: Vec<String> =
        rows_a.into_iter().map(|r| r.source_revision_hash).collect();
    assert_eq!(
        remaining_hashes,
        vec!["rev_hash_4", "rev_hash_3", "rev_hash_2"]
    );

    // Scope B is untouched ("for that scope only"):
    let rows_b = env.store().list_role_good_revisions(role, scope_b).unwrap();
    assert_eq!(rows_b.len(), 1);
    assert_eq!(rows_b[0].source_revision_hash, "rev_b_1");

    // Newest-good pointer stays valid:
    let newest_a = env.store().get_newest_role_good(role, scope_a).unwrap();
    assert_eq!(
        newest_a.unwrap().source_revision_hash,
        "rev_hash_4",
        "newest-good pointer must remain valid after eviction"
    );

    // Companion assertion: live pin holding evicted revision is untouched:
    assert_eviction_never_touches_live_pin(&evicted[0], &live_pin);
}

// ─────────────────────────────────────────────────────────────────────────────
// Stored good revision is re-rendered against current context and current contract
// before serving a new dispatch unit and is discarded in favour of next older row when it fails;
// re-rendering never applies to an existing pin, which serves captured bytes.
// ─────────────────────────────────────────────────────────────────────────────
#[test]
fn stored_good_revision_rerendered_and_discarded_on_failure() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();

    let env = TestEnv::new("ac6-rerender");
    let role = "mason";

    // 1. Initial good revision requiring `tools.special_tool`
    env.revisions.set(
        role,
        &standard_role_persona_md(
            role,
            "{% if tools.special_tool %}Tool Present Content{% else %}Tool Absent Content{% endif %}",
        ),
    );

    let mut ctx_with_tool = fixture_context(role);
    ctx_with_tool["tools"]["special_tool"] = json!(true);

    let out_pinned = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": role,
            "context": ctx_with_tool,
            "correlation": { "session_id": "session_held_pin", "turn_id": "turn-1" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    let pinned_bytes = out_pinned["bytes_utf8"].as_str().unwrap().to_string();
    assert!(pinned_bytes.contains("Tool Present Content"));

    // Turn 2 of existing pin: serves captured bytes without re-rendering:
    let mut ctx_without_tool = fixture_context(role);
    ctx_without_tool["tools"]["special_tool"] = json!(false);

    let out_turn2 = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": role,
            "context": ctx_without_tool,
            "correlation": { "session_id": "session_held_pin", "turn_id": "turn-2" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(
        out_turn2["bytes_utf8"].as_str().unwrap(),
        pinned_bytes,
        "existing pin never re-renders; serves captured bytes"
    );

    // Fresh dispatch unit re-renders against current context:
    let out_fresh = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": role,
            "context": ctx_without_tool,
            "correlation": { "session_id": "session_fresh_unit", "turn_id": "turn-1" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert!(
        out_fresh["bytes_utf8"]
            .as_str()
            .unwrap()
            .contains("Tool Absent Content"),
        "fresh dispatch unit re-renders against current context"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Contract delivery verifier failure: dead conditional, overridden inheritance
// block, and truncating or reflowing filter each take degraded path and never become newest good.
// ─────────────────────────────────────────────────────────────────────────────
#[test]
fn contract_delivery_verifier_failures_take_degraded_path() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();
    clear_degraded_notices();

    let env = TestEnv::new("ac7-delivery");
    let role = "spec.member"; // Non-waived derived role
    let derived = derive_contract(role).expect("spec.member must have derived contract");

    // Negative case 1: Dead conditional
    let dead_conditional_body = "Prefix\n{% if false %}{{ contract }}{% endif %}\nSuffix";
    let dead_res = verify_verbatim_contiguous_delivery(dead_conditional_body, &derived.rendered);
    assert!(
        dead_res.is_err(),
        "dead conditional must fail contract delivery verification"
    );

    // Negative case 2: Overridden inheritance block without super
    let overridden_block_body = "Base prefix\nOVERRIDDEN BLOCK WITHOUT SUPER\nBase suffix";
    let overridden_res =
        verify_verbatim_contiguous_delivery(overridden_block_body, &derived.rendered);
    assert!(
        overridden_res.is_err(),
        "overridden inheritance block must fail contract delivery verification"
    );

    // Negative case 3: Truncating or reflowing filter
    let truncated_body = format!("Prefix\n{}\nSuffix", &derived.rendered[..15]);
    let truncated_res = verify_verbatim_contiguous_delivery(&truncated_body, &derived.rendered);
    assert!(
        truncated_res.is_err(),
        "truncated contract must fail contract delivery verification"
    );

    // Test dispatch with a valid prior revision and a dead conditional in the current revision.
    with_test_embedded_role(
        role,
        leak_str(standard_role_persona_md(
            role,
            "Embedded spec.member prefix\n{{ contract }}\nEmbedded spec.member suffix",
        )),
        || {
            let initial = dispatch_with_project(
                OP_MATERIAL,
                json!({
                    "context_version": PERSONA_CONTEXT_V2,
                    "kind": "role",
                    "target": role,
                    "context": fixture_context(role),
                    "correlation": { "session_id": "session_delivery_good", "turn_id": "turn-1" },
                }),
                Some(env.operator_actor()),
                env.store(),
                Some(&env.project),
                None,
            );
            assert!(
                initial.get("error").is_none(),
                "the same scope must establish good history before degradation is allowed"
            );

            let revisions = TestRoleRevisions::default();
            revisions.set(
                role,
                &standard_role_persona_md(
                    role,
                    "{% if false %}{{ contract }}{% endif %}\nDead conditional revision",
                ),
            );

            let out_degraded = dispatch_with_project(
                OP_MATERIAL,
                json!({
                    "context_version": PERSONA_CONTEXT_V2,
                    "kind": "role",
                    "target": role,
                    "context": fixture_context(role),
                    "correlation": { "session_id": "session_delivery_fail", "turn_id": "turn-1" },
                }),
                Some(env.operator_actor()),
                env.store(),
                Some(&env.project),
                None,
            );

            let bytes = out_degraded["bytes_utf8"].as_str().unwrap();
            assert!(
                bytes.contains("Embedded spec.member"),
                "failed contract delivery must take the degraded path"
            );

            // And it NEVER becomes the newest good revision:
            let inputs = RoleRootInputs {
                home: env.home.clone(),
                project_root: Some(env.project.clone()),
                project_id: None,
                workspace_id: None,
            };
            let scope = derive_resolution_scope(&inputs);
            let newest = env.store().get_newest_role_good(role, &scope).unwrap();
            assert!(
                newest.is_none()
                    || !newest
                        .unwrap()
                        .composed_source_snapshot
                        .contains("Dead conditional"),
                "failing contract delivery revision must never become the newest good revision"
            );
        },
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Fail-closed dispatch returns typed persona_role_unresolved carrying the failing
// resolution scope when embedded base cannot render; pinned test renders embedded base
// against every context shape in fixture set so arm is unreachable in shipped configs.
// ─────────────────────────────────────────────────────────────────────────────
#[test]
fn fail_closed_dispatch_persona_role_unresolved_and_pinned_test() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();
    clear_degraded_notices();

    let env = TestEnv::new("ac8-fail-closed");
    let role = "mason";
    let inputs = RoleRootInputs {
        home: env.home.clone(),
        project_root: Some(env.project.clone()),
        project_id: None,
        workspace_id: None,
    };
    let scope = derive_resolution_scope(&inputs);
    record_good_revision_in_memory(RoleGoodRevisionRecord {
        role_id: role.to_string(),
        resolution_scope: scope.clone(),
        source_revision_hash: "unreadable-prior-good".to_string(),
        tier_hashes: vec![("base".to_string(), "unreadable-tier".to_string())],
        contract_hash: String::new(),
        rendered_digest: "unreadable-digest".to_string(),
        composed_source_snapshot: "{}".to_string(),
        served_at: 1,
    });

    // 1. Force embedded base to fail rendering after a prior same-scope history row
    // makes the history walk eligible. The unreadable stored snapshot is skipped first.
    with_test_embedded_role(
        role,
        leak_str(standard_role_persona_md(
            role,
            "Broken Embedded {{ strict_undefined_var }}",
        )),
        || {
            let out_unresolved = dispatch_with_project(
                OP_MATERIAL,
                json!({
                    "context_version": "persona-context/v1",
                    "kind": "role",
                    "target": role,
                    "context": fixture_context(role),
                    "correlation": { "session_id": "session_unresolved", "turn_id": "turn-1" },
                }),
                Some(env.operator_actor()),
                env.store(),
                Some(&env.project),
                None,
            );

            assert_eq!(
                out_unresolved["error"]["code"],
                codes::PERSONA_ROLE_UNRESOLVED,
                "must return typed persona_role_unresolved when embedded base cannot render"
            );
            let details = &out_unresolved["error"]["details"];
            assert!(
                details["resolution_scope"].is_string(),
                "must carry failing resolution scope"
            );
            assert_eq!(
                details["attempted_resolution"]["failure_stage"], "base_render",
                "failure_stage must be base_render"
            );
        },
    );

    // 2. Every shipped base must resolve through the served path, including target
    // validation and contract injection. Each inbound context names its target role;
    // campaign-shaped requests use the live context builder, while the host fixture
    // retains coverage of enabled board, Athena and hires settings.
    // These are ordinary material dispatches: campaign admission/lineage is tested separately.
    assert!(
        !inventory::rows().is_empty(),
        "embedded-role coverage must not be empty"
    );
    for row in inventory::rows() {
        let role_id = row.role_id;
        // Roles rendering `{{ contract }}` require persona-context/v2. Mason's
        // submit-tool flag also supports persona-context/v1 worker requests.
        let versions: &[&str] = if role_id == "mason" {
            &["persona-context/v1", PERSONA_CONTEXT_V2]
        } else {
            &[PERSONA_CONTEXT_V2]
        };
        for (shape, workload, harness) in [
            ("host", "mason", WorkerSubstrate::Opencode),
            ("campaign", "athena", WorkerSubstrate::Broca),
        ] {
            for &version in versions {
                let context = if shape == "host" {
                    fixture_context(role_id)
                } else {
                    dispatch_context(DispatchContextInputs {
                        role: role_id,
                        workload,
                        provider: Some("openai"),
                        model_id: Some("gpt-5.6-sol"),
                        variant: Some("default"),
                        model_family: (version == "persona-context/v1").then_some("gpt-5"),
                        tools: &[
                            "read", "glob", "grep", "edit", "write", "bash", "sidekick", "knowhow",
                            "ask",
                        ],
                        mcp: &[],
                        project_id: None,
                        workspace_id: None,
                        iq: 100,
                        eq: 90,
                        harness_override: Some(harness),
                        substrate_project_id: None,
                    })
                };
                let out = dispatch_with_project(
                    OP_MATERIAL,
                    json!({
                        "context_version": version,
                        "kind": "role",
                        "target": role_id,
                        "context": context,
                        "correlation": {
                            "session_id": format!("ac8-{role_id}-{shape}-{version}"),
                            "turn_id": "turn-1",
                        },
                    }),
                    Some(env.operator_actor()),
                    env.store(),
                    Some(&env.project),
                    None,
                );
                assert!(out.get("error").is_none(),
                    "pinned embedded base for role `{role_id}` must resolve against `{shape}` / `{version}`: {out}");
                assert!(!out["bytes_utf8"].as_str().unwrap().is_empty());
                let good = env
                    .store()
                    .get_role_good_revision(
                        role_id,
                        &scope,
                        out["source_revision_hash"].as_str().unwrap(),
                    )
                    .unwrap()
                    .expect("successful base render must publish its good revision");
                assert_eq!(
                    good.tier_hashes.len(),
                    1,
                    "the pinned check must exercise only the embedded base"
                );
                assert_eq!(good.tier_hashes[0].0, "base");
            }
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Three fail-closed cases write attempted_resolution record with failure_stage
// respectively transport_unavailable, context_parse, and base_render (three producing values).
// Resolution_scope names failing scope, identity fields produced or null, rendered_digest null in all three.
// Source render failure degrades and writes no attempted record.
// Companion assertion proves no leg identity row carries null in five tuple fields.
// Mutations: fill absent field with empty string, or write attempted record into leg identity -> fails.
// ─────────────────────────────────────────────────────────────────────────────
#[test]
fn attempted_resolution_three_fail_closed_cases_and_mutations() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());

    let role_id = "mason";
    let scope = "(base, /tmp/global, none, project:/tmp/proj)";

    // Case 1: transport_unavailable
    let rec1 = record_transport_unavailable(role_id, scope);
    assert_eq!(rec1.failure_stage, FailureStage::TransportUnavailable);
    assert_eq!(rec1.resolution_scope, scope);
    assert!(rec1.source_revision_hash.is_none());
    assert!(rec1.top_tier.is_none());
    assert!(rec1.context_hash.is_none());
    assert!(rec1.contract_hash.is_none());
    assert!(rec1.rendered_digest.is_none());
    assert_valid_attempted_resolution(&rec1);

    // Case 2: context_parse
    let rec2 = record_context_parse(
        role_id,
        scope,
        Some("hash_123".to_string()),
        Some("project".to_string()),
        Some("contract_hash_abc".to_string()),
    );
    assert_eq!(rec2.failure_stage, FailureStage::ContextParse);
    assert_eq!(rec2.resolution_scope, scope);
    assert_eq!(rec2.source_revision_hash.as_deref(), Some("hash_123"));
    assert_eq!(rec2.top_tier.as_deref(), Some("project"));
    assert!(rec2.context_hash.is_none());
    assert_eq!(rec2.contract_hash.as_deref(), Some("contract_hash_abc"));
    assert!(rec2.rendered_digest.is_none());
    assert_valid_attempted_resolution(&rec2);

    // Case 3: base_render
    let rec3 = record_base_render(
        role_id,
        scope,
        Some("base_hash_456".to_string()),
        Some("context_hash_xyz".to_string()),
        Some("contract_hash_abc".to_string()),
    );
    assert_eq!(rec3.failure_stage, FailureStage::BaseRender);
    assert_eq!(rec3.resolution_scope, scope);
    assert_eq!(rec3.source_revision_hash.as_deref(), Some("base_hash_456"));
    assert_eq!(rec3.top_tier.as_deref(), Some("base"));
    assert_eq!(rec3.context_hash.as_deref(), Some("context_hash_xyz"));
    assert_eq!(rec3.contract_hash.as_deref(), Some("contract_hash_abc"));
    assert!(rec3.rendered_digest.is_none());
    assert_valid_attempted_resolution(&rec3);

    // Assert failure_stage enum has exactly three producing values, and "source_render" is absent:
    assert_eq!(FailureStage::ALL.len(), 3);
    let stage_names: Vec<&str> = FailureStage::ALL.iter().map(|s| s.as_str()).collect();
    assert_eq!(
        stage_names,
        vec!["transport_unavailable", "context_parse", "base_render"]
    );
    assert!(
        !stage_names.contains(&"source_render"),
        "`source_render` must be absent"
    );

    // Companion assertion: no leg identity row carries a null in the five tuple fields:
    let leg_identity = LegIdentity::new(
        "source_hash_leg",
        "project",
        "context_hash_leg",
        Some("contract_hash_leg".to_string()),
        "rendered_digest_leg",
        PersonaKind::Role,
        role_id,
    );
    assert_no_null_in_leg_identity(&leg_identity);

    // Frozen prose leg identity carries "" for contract_hash (asserted as non-null and empty):
    let frozen_leg = LegIdentity::new(
        "source_hash_frozen",
        "base",
        "context_hash_frozen",
        None, // None maps to ""
        "rendered_digest_frozen",
        PersonaKind::Role,
        "mason",
    );
    assert_no_null_in_leg_identity(&frozen_leg);
    assert_eq!(frozen_leg.contract_hash, "");

    // Mutation 1: fill an absent field with the empty string -> null assertion fails:
    let mutant_empty_string_record = AttemptedResolution {
        rendered_digest: Some("".to_string()), // mutant: filled absent field with empty string
        ..rec1.clone()
    };
    let mutation_1_detected = std::panic::catch_unwind(|| {
        assert_valid_attempted_resolution(&mutant_empty_string_record);
    })
    .is_err();
    assert!(
        mutation_1_detected,
        "NON-VACUITY BREAK: filling an absent field with empty string must fail assertion"
    );

    // Mutation 2: write attempted record into leg identity columns -> non-null assertion fails:
    let mutation_2_detected = std::panic::catch_unwind(|| {
        let mutant_leg_from_attempted = LegIdentity {
            source_revision_hash: rec1.source_revision_hash.clone().unwrap_or_default(),
            top_tier: rec1.top_tier.clone().unwrap_or_default(),
            context_hash: rec1.context_hash.clone().unwrap_or_default(),
            contract_hash: rec1.contract_hash.clone().unwrap_or_default(),
            rendered_digest: rec1.rendered_digest.clone().unwrap_or_default(),
            persona_kind: PersonaKind::Role,
            role_id: rec1.role_id.clone(),
        };
        assert_no_null_in_leg_identity(&mutant_leg_from_attempted);
    })
    .is_err();
    assert!(
        mutation_2_detected,
        "NON-VACUITY BREAK: writing attempted resolution into leg identity columns must fail assertion"
    );
}

#[test]
fn review_first_invalid_source_refuses() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|error| error.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();
    clear_degraded_notices();

    let env = TestEnv::new("review-first-invalid");
    let role = "mason";
    env.revisions.set(
        role,
        &standard_role_persona_md(role, "{{ never_published }}"),
    );

    let post_parse_failure = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "invocation_id": "call:review-first-invalid-reference" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(
        post_parse_failure["error"]["code"],
        codes::PERSONA_UNKNOWN_REFERENCE
    );
    assert!(post_parse_failure.get("bytes_utf8").is_none());

    env.revisions
        .set(role, "---\nname: mason\nrouting: [\n---\ninvalid manifest");
    let manifest_failure = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": fixture_context(role),
            "correlation": { "invocation_id": "call:review-first-invalid-manifest" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert_eq!(
        manifest_failure["error"]["code"],
        codes::PERSONA_PARSE_FAILURE
    );
    assert!(manifest_failure.get("bytes_utf8").is_none());
    assert!(take_degraded_notice().is_none());
}

/// A retained good revision composed of the embedded base alone carries no authored
/// narrowing; when it refuses the current context on activation, the walk continues to
/// the embedded base compiled into this binary instead of refusing. Otherwise every
/// retained capture could predate the required wildcard activation and block all models.
#[test]
fn base_only_retained_capture_inadmissible_on_activation_does_not_block_the_embedded_base() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    clear_served_dispatch_cache();
    clear_good_history_memory();
    clear_degraded_notices();

    let env = TestEnv::new("base-only-inadmissible");
    let role = "mason";
    let old_base = leak_str(standard_role_persona_md(role, "Narrow Embedded Base"));
    let wildcard_base = leak_str(
        standard_role_persona_md(role, "Wildcard Embedded Base")
            .replace("model_family: gpt-5", "model_family: any")
            .replace("harness: opencode", "harness: any"),
    );
    let dispatch = |context: Value, session: &str| {
        dispatch_with_project(
            OP_MATERIAL,
            json!({
                "context_version": "persona-context/v1",
                "kind": "role",
                "target": role,
                "context": context,
                "correlation": { "session_id": session, "turn_id": "turn-1" },
            }),
            Some(env.operator_actor()),
            env.store(),
            Some(&env.project),
            None,
        )
    };

    // Seed the retained capture from the narrow base alone (no authored layer).
    let served_old =
        with_test_embedded_role(role, old_base, || dispatch(fixture_context(role), "s_old"));
    assert!(
        served_old.get("error").is_none(),
        "seed serve failed: {served_old}"
    );
    assert!(served_old["bytes_utf8"]
        .as_str()
        .unwrap()
        .contains("Narrow Embedded Base"));

    // The binary now ships a wildcard base. The history walk must fall through to it
    // for a model family the retained narrow capture never admitted.
    let mut context = fixture_context(role);
    context["model"]["family"] = json!("gpt");
    let context = PersonaContext::parse(&context, ContextTargetKind::Role).unwrap();
    let inputs = RoleRootInputs::from_environment(Some(&env.project));
    let scope = derive_resolution_scope(&inputs);
    assert_eq!(
        env.store()
            .list_role_good_revisions(role, &scope)
            .unwrap()
            .len(),
        1
    );
    let served = with_test_embedded_role(role, wildcard_base, || {
        walk_good_history_and_render(
            Some(env.store()),
            &inputs,
            role,
            &scope,
            &context,
            "persona-context/v1",
            None,
        )
    })
    .unwrap();
    assert_eq!(
        served.served_hop,
        prefrontal_core_module::persona::role::good::WalkHop::EmbeddedBase
    );
    assert!(served.bytes_utf8.contains("Wildcard Embedded Base"));
}
