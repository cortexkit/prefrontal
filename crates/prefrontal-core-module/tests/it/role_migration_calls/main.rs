use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::campaign::CampaignStore;
use prefrontal_core_module::persona::manifest::ToolCatalog;
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::role::contract::derive_contract;
use prefrontal_core_module::persona::role::embedded_base::TestRoleRevisions;
use prefrontal_core_module::persona::role::inventory::{
    self, DispatchUnit, ProducerInputClass, ReplyConsumer,
};
use prefrontal_core_module::persona::wire::{AuthenticatedActor, OP_MATERIAL};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};

const MIGRATED: &[(&str, DispatchUnit, &[u8])] = &[
    (
        "athena.panel_member",
        DispatchUnit::Campaign,
        include_bytes!("fixtures/athena.panel_member.txt"),
    ),
    (
        "athena.synthesizer",
        DispatchUnit::Campaign,
        include_bytes!("fixtures/athena.synthesizer.txt"),
    ),
    (
        "wake.author",
        DispatchUnit::Call,
        include_bytes!("fixtures/wake.author.txt"),
    ),
];

struct TestEnv {
    root: PathBuf,
    project: PathBuf,
    store: AlfonsoCoreStore,
}

impl TestEnv {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let root = prefrontal_test_support::scratch_root().join(format!(
            "role-migration-{label}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let project = root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let store = open_migrated_for_tests(&dev_descriptor(
            label,
            root.join("store.db").to_string_lossy().to_string(),
        ))
        .unwrap();
        Self {
            root,
            project,
            store,
        }
    }

    fn register_campaign_caller(&self, campaign_id: &str) {
        let connection = rusqlite::Connection::open(self.root.join("store.db")).unwrap();
        connection.execute_batch(
            "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('campaign-test-machine','remote','never_paired');
             INSERT OR IGNORE INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
             VALUES ('campaign-owner','Campaign owner','campaign-owner','head','test-project','campaign-test-machine','opencode','{\"server\":\"localhost\",\"session\":\"operator\",\"version\":1}',1,'live',1,1);"
        )
        .unwrap();
        connection
            .execute(
                "INSERT INTO consult (consult_id, consult_kind, consult_role, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, roster_json, selection_mode, available_models_json, exclude_route_keys_json, subscription_keys_json, phase, phase_epoch, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
                 VALUES (?1, 'verdict', 'standalone', 'primary', 'operator', '/project', '{}', '{}', '[]', 'roster', '[]', '[]', '[]', 'classify', 0, -1, 1, 1, '/project', 'test-project', 0, NULL, '{}')",
                [campaign_id],
            )
            .unwrap();
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn role_layer(role: &str, body: &str) -> String {
    format!(
        "---\nname: {role}\nversion: 1\ndisplay_name: Test {role}\nlifecycle: both\nrouting:\n  iq: 30\n  eq: 0\ntools: []\nidentity:\n  source: registry\nactivation:\n  target: role\n  contexts:\n    - model_family: gpt-5\n      harness: opencode\nrelease: 1.0.0\n---\n{body}"
    )
}

fn context(role: &str) -> Value {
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
            "capabilities": { "enqueue_native": false, "steer_native": false },
        },
        "tools": {},
        "mcp": {},
        "demand": { "iq": 30, "eq": 0 },
        "config": {
            "tools": { "mode": "play" },
            "board": { "enabled": false },
            "athena": { "enabled": false },
            "status_line": { "gh": false },
            "substrates": { "default": "opencode", "workloads": {} },
        },
        "env": { "os": "darwin", "timezone": "GMT", "locale": "en-US" },
    })
}

fn resolve(env: &TestEnv, role: &str, correlation: &str) -> Value {
    if let Some(campaign_id) = correlation.strip_prefix("campaign:") {
        // Campaign-unit integration cases use the external route and need an owner
        // consult so the fixture proves the same lineage required of real callers.
        env.register_campaign_caller(campaign_id);
    }
    dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": context(role),
            "correlation": { "invocation_id": correlation },
        }),
        Some(AuthenticatedActor {
            session_id: "operator".to_string(),
        }),
        &env.store,
        Some(&env.project),
        // Campaign pin resume checks the pinned role against the live host catalog;
        // the real callers always carry one, so this producer fixture does too.
        Some(&ToolCatalog::default()),
    )
}

fn correlation(role: &str, unit: DispatchUnit) -> String {
    match unit {
        DispatchUnit::Call => format!("call:identity-{role}"),
        DispatchUnit::Campaign => format!("campaign:identity-{role}"),
        DispatchUnit::Spawn => unreachable!(),
    }
}

#[test]
fn migrated_roles_resolve_through_the_dispatch_path_and_keep_legacy_fixtures_pinned() {
    let env = TestEnv::new("identity");
    for (role, unit, legacy_prefix) in MIGRATED {
        let row =
            inventory::find(role).unwrap_or_else(|| panic!("missing inventory row for {role}"));
        assert_eq!(row.dispatch_unit, *unit);
        assert!((row.migration_source.symbol.resolves)());
        assert!((row.producer_call_site.resolves)());
        let ReplyConsumer::Symbol(reply) = row.reply_consumer else {
            panic!("{role} must name a reply consumer");
        };
        assert!((reply.resolves)());
        assert!(
            !legacy_prefix.is_empty(),
            "{role} legacy fixture must remain pinned"
        );
        assert!(!row.producer_inputs.is_empty());
        assert!(row
            .producer_inputs
            .iter()
            .any(|input| input.class == ProducerInputClass::FixedPrefix));
        assert!(row
            .producer_inputs
            .iter()
            .any(|input| input.class == ProducerInputClass::DynamicMessage));
        assert!(!row
            .producer_inputs
            .iter()
            .any(|input| input.class == ProducerInputClass::PostServeHostAppend));

        let served = resolve(&env, role, &correlation(role, *unit));
        assert!(served.get("error").is_none(), "{role}: {served}");
        assert!(!served["bytes_utf8"].as_str().unwrap().contains('\u{2014}'));
    }
}

fn assert_embedded_base_renders_derived_contract(
    role: &str,
    required_field: &str,
    retired_schema_line: &str,
) {
    let env = TestEnv::new(&format!("contract-{role}"));
    let row = inventory::find(role).unwrap_or_else(|| panic!("missing inventory row for {role}"));
    let served = resolve(&env, role, &correlation(role, row.dispatch_unit));
    assert!(served.get("error").is_none(), "{role}: {served}");

    let rendered = served["bytes_utf8"].as_str().unwrap();
    let derived =
        derive_contract(role).unwrap_or_else(|| panic!("missing derived contract for {role}"));
    assert!(
        rendered.contains(&derived.rendered),
        "{role} rendered bytes must contain the complete derived contract"
    );
    assert!(
        derived.rendered.contains(&format!("\"{required_field}\"")),
        "{role} derived contract must name decoder field {required_field:?}"
    );
    assert!(
        !rendered.contains(retired_schema_line),
        "{role} rendered bytes still contain retired schema prose: {retired_schema_line:?}"
    );
    assert_eq!(served["contract_hash"], derived.contract_hash);
}

#[test]
fn athena_panel_member_base_renders_derived_contract() {
    assert_embedded_base_renders_derived_contract(
        "athena.panel_member",
        "requests",
        "Return exactly one JSON object with these fields:",
    );

    let env = TestEnv::new("athena-panel-member-target-claim");
    let served = resolve(
        &env,
        "athena.panel_member",
        "campaign:athena-panel-member-target-claim",
    );
    assert!(served.get("error").is_none(), "{served}");
    let rendered = served["bytes_utf8"].as_str().unwrap();
    for guidance in [
        "Every claim includes `target_claim_id`",
        "\"target_claim_id\": null",
        "use null for a claim about the subject",
        "another member's claim id only when answering that claim",
        "Any stance may be used either way",
        "no stance requires a target by itself",
    ] {
        assert!(
            rendered.contains(guidance),
            "rendered panel member omitted: {guidance}"
        );
    }
}

#[test]
fn athena_synthesizer_base_renders_derived_contract() {
    assert_embedded_base_renders_derived_contract(
        "athena.synthesizer",
        "recommendation",
        "Write only a JSON object with narrative and recommendation.",
    );
}

#[test]
fn spec_member_contract_modes_match_recorded_fixtures() {
    use prefrontal_core_module::persona::role::contract::spec::{
        derive_spec_member_contract, derive_spec_member_contract_with_submit_tool,
    };

    let text_prefix = include_str!("../../role_migration_spec/fixtures/spec.member.prefix.txt");
    let before_rules = text_prefix
        .split_once("\n\nRules that hold across rounds:")
        .unwrap()
        .0;
    let text_contract = &before_rules[before_rules.find("Finish with exactly one").unwrap()..];
    let submit_contract = include_str!("fixtures/spec.member.submit.contract.txt");
    assert_eq!(derive_spec_member_contract(), text_contract);
    assert_eq!(
        derive_spec_member_contract_with_submit_tool(false),
        text_contract
    );
    assert_eq!(
        derive_spec_member_contract_with_submit_tool(true),
        submit_contract.strip_suffix('\n').unwrap()
    );
}

#[test]
fn wake_author_base_renders_derived_contract() {
    assert_embedded_base_renders_derived_contract(
        "wake.author",
        "schedule",
        "\nOUTPUT\nReturn exactly one JSON object and no other text:",
    );
}

fn prove_retry_revision(role: &str, call_id: &str) {
    let env = TestEnv::new(role);
    let revisions = TestRoleRevisions::default();
    revisions.set(role, &role_layer(role, "revision-one\n{{ contract }}"));
    let first = resolve(&env, role, &format!("call:{call_id}"));
    assert!(first.get("error").is_none(), "{role}: {first}");
    assert!(first["bytes_utf8"]
        .as_str()
        .unwrap()
        .starts_with("revision-one\n"));

    revisions.set(role, &role_layer(role, "revision-two\n{{ contract }}"));
    let retry = resolve(&env, role, &format!("call:{call_id}"));
    assert_eq!(retry["bytes_utf8"], first["bytes_utf8"]);
    assert_eq!(retry["source_revision_hash"], first["source_revision_hash"]);
    assert!(env
        .store
        .get_campaign_role_pin(call_id, role)
        .unwrap()
        .is_none());

    let next_call = resolve(&env, role, &format!("call:{call_id}-next"));
    assert!(next_call["bytes_utf8"]
        .as_str()
        .unwrap()
        .starts_with("revision-two\n"));
    assert_ne!(
        next_call["source_revision_hash"],
        first["source_revision_hash"]
    );
}

#[test]
fn wake_decoder_error_retry_keeps_one_call_revision_without_a_store_pin() {
    prove_retry_revision("wake.author", "wake-decoder-error");
}

#[test]
fn forbidden_em_dash_is_rejected_before_role_material_can_be_served() {
    let env = TestEnv::new("em-dash");
    let revisions = TestRoleRevisions::default();
    revisions.set(
        "wake.author",
        &role_layer("wake.author", "forbidden \u{2014}"),
    );
    let response = resolve(&env, "wake.author", "call:em-dash");
    assert_eq!(response["error"]["code"], "persona_text_forbidden_char");
    assert!(response.get("bytes_utf8").is_none());
}

#[test]
fn fixture_files_are_regular_files_under_the_slice_test_tree() {
    for (role, _, _) in MIGRATED {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/it/role_migration_calls/fixtures")
            .join(format!("{role}.txt"));
        assert!(path.is_file(), "{}", path.display());
    }
}
