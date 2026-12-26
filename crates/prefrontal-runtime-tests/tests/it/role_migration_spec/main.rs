use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::role::clear_served_dispatch_cache;
use prefrontal_core_module::persona::role::contract::{contract_hash, derive_contract};
use prefrontal_core_module::persona::role::inventory::{
    self, ContractKind, DispatchUnit, ReplyConsumer,
};
use prefrontal_core_module::persona::role::waiver::{
    find_contract_frozen_waiver, find_tool_literal_waiver,
};
use prefrontal_core_module::persona::wire::{AuthenticatedActor, OP_MATERIAL};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde_json::{json, Value};

struct TestEnv {
    root: PathBuf,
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
            "role-migration-spec-{name}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        let project = root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let module_id = format!("role-migration-spec-{name}-{nanos}-{seq}");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                module_id.as_str(),
                root.join("store.db").to_string_lossy().to_string(),
            ))
            .unwrap(),
        );
        store
            .seed_board_agent_for_tests(
                "spec-fixture",
                &RoomIdentity::new("opencode", "operator"),
                prefrontal_core_store::agent_registry::AgentRole::Head,
            )
            .unwrap();
        Self {
            root,
            project,
            store,
        }
    }

    fn actor(&self) -> AuthenticatedActor {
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

fn context(role: &str) -> Value {
    let bytes = match role {
        "spec.gather" => include_str!("../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.gather.context.json"),
        "spec.member" => include_str!("../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.member.context.json"),
        "spec.aggregator" => include_str!("../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.aggregator.context.json"),
        _ => panic!("unexpected role {role}"),
    };
    serde_json::from_str(bytes).unwrap()
}

fn expected_prefix(role: &str) -> &'static str {
    match role {
        "spec.gather" => include_str!("../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.gather.prefix.txt"),
        "spec.member" => include_str!("../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.member.prefix.txt"),
        "spec.aggregator" => include_str!("../../../../prefrontal-core-module/tests/role_migration_spec/fixtures/spec.aggregator.prefix.txt"),
        _ => panic!("unexpected role {role}"),
    }
}

fn serve(env: &TestEnv, role: &str, invocation_id: &str, turn_id: &str) -> Value {
    dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v2",
            "kind": "role",
            "target": role,
            "context": context(role),
            "correlation": {
                "invocation_id": format!("{invocation_id}:{turn_id}"),
            },
        }),
        Some(env.actor()),
        &env.store,
        Some(&env.project),
        None,
    )
}

#[test]
fn loader_serves_recorded_prefixes_for_initial_and_retry_shaped_legs() {
    clear_served_dispatch_cache();
    let env = TestEnv::new("byte-identity");
    for role in ["spec.gather", "spec.member", "spec.aggregator"] {
        let first = serve(&env, role, &format!("campaign-{role}"), "round-1");
        let later = serve(&env, role, &format!("campaign-{role}"), "round-4");
        assert!(first.get("error").is_none(), "{role}: {first:?}");
        assert_eq!(first["target"], format!("role:{role}"));
        assert_eq!(
            first["bytes_utf8"],
            expected_prefix(role),
            "{role} first leg"
        );
        assert_eq!(
            later["bytes_utf8"],
            expected_prefix(role),
            "{role} later leg"
        );
    }
}

#[test]
fn served_spec_gather_contract_example_decodes_through_the_shared_reply_decoder() {
    clear_served_dispatch_cache();
    let env = TestEnv::new("gather-contract-example");
    let served = serve(&env, "spec.gather", "campaign-gather-contract", "round-1");
    let prefix = served["bytes_utf8"].as_str().expect("served role bytes");
    let draft = prefrontal_core_module::gather::reply::decode_gather_reply(prefix)
        .expect("served spec.gather contract example must decode");
    assert_eq!(draft.snippets.len(), 1);
    assert_eq!(draft.answers.len(), 1);
}

#[test]
fn spec_member_contract_block_is_contiguous_in_recorded_prefix() {
    clear_served_dispatch_cache();
    let env = TestEnv::new("member-contract");
    let served = serve(&env, "spec.member", "campaign-member-contract", "round-1");
    let served = served["bytes_utf8"].as_str().expect("served role bytes");
    let expected = expected_prefix("spec.member");
    let contract = derive_contract("spec.member").expect("derived member contract");
    // The contract sits between the role's opening prose and its standing rules;
    // both anchors are lines of the reviewed base, so a base edit that moves the
    // contract elsewhere fails here by design.
    let recorded_contract = expected
        .split_once("every finding costs the")
        .and_then(|(_, tail)| tail.split_once("\n\n"))
        .and_then(|(_, tail)| tail.split_once("\n\nRules that hold across rounds:"))
        .map(|(contract, _)| contract)
        .expect("recorded member contract span");
    let prefix_matches = served == expected;
    let generated_contract_matches_recorded_and_is_contiguous = contract.rendered
        == recorded_contract
        && served.match_indices(recorded_contract).count() == 1;
    assert!(
        prefix_matches && generated_contract_matches_recorded_and_is_contiguous,
        "prefix_matches={prefix_matches}; generated_contract_matches_recorded_and_is_contiguous={generated_contract_matches_recorded_and_is_contiguous}"
    );
}

#[test]
fn frozen_contract_spans_and_hashes_name_their_drift_content_slices() {
    clear_served_dispatch_cache();
    let env = TestEnv::new("frozen-contracts");
    for role in ["spec.aggregator"] {
        let waiver = find_contract_frozen_waiver(role).expect("frozen contract waiver");
        let served = serve(&env, role, &format!("frozen-{role}"), "round-1");
        let served = served["bytes_utf8"].as_str().expect("served role bytes");
        assert!(
            served.contains(waiver.frozen_span),
            "{role} frozen span `{}` drifted; update content slice `{}` and its recorded fixture",
            waiver.frozen_span,
            waiver.content_slice,
        );
        assert_eq!(
            contract_hash(role),
            waiver.pinned_contract_hash,
            "{role} decoder contract drifted; update content slice `{}` and its recorded fixture",
            waiver.content_slice,
        );
    }
}

#[test]
fn inventory_rows_resolve_real_campaign_producers_and_reply_consumers() {
    let expected = [
        (
            "spec.gather",
            "crate::spec::gather::spec_gather_role_leg",
            "crate::spec::gather::decode_spec_gather_evidence_ir",
        ),
        (
            "spec.member",
            "crate::spec::campaign::spec_member_role_leg",
            "prefrontal_core::campaign::spec::SpecMemberReply::validate",
        ),
        (
            "spec.aggregator",
            "crate::spec::campaign::spec_aggregator_role_leg",
            "prefrontal_core::campaign::spec::SpecAggregatorReply::validate + crate::spec::emit_section_tool_declaration",
        ),
    ];
    for (role, producer, consumer) in expected {
        let row = inventory::find(role).expect("migrated inventory row");
        assert_eq!(row.producer_call_site.canonical, producer);
        let ReplyConsumer::Symbol(consumer_symbol) = row.reply_consumer else {
            panic!("{role} must name a reply consumer");
        };
        assert_eq!(consumer_symbol.canonical, consumer);
        assert!((row.producer_call_site.resolves)());
        assert!((consumer_symbol.resolves)());
        assert_eq!(row.dispatch_unit, DispatchUnit::Campaign);
        assert_eq!(row.contract, ContractKind::Derived);
    }
}

#[test]
fn gather_tool_literal_waiver_names_only_builtin_tools() {
    let waiver = find_tool_literal_waiver("spec.gather").expect("gather tool waiver");
    assert_eq!(
        waiver.allowed_tools,
        &[
            "read",
            "glob",
            "grep",
            "search",
            "outline",
            "zoom",
            "callgraph"
        ]
    );
}
