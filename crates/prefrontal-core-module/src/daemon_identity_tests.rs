use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

/// A fixed machine id keeps the HELLO_ACK identity assertions deterministic.
const DAEMON_MACHINE_ID: &str = "00000000000000000000000000000101";

fn test_store(label: &str) -> SharedStore {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let root = prefrontal_test_support::scratch_root().join(format!(
        "daemon-identity-{label}-{}-{nanos}-{}",
        std::process::id(),
        NEXT_DB.fetch_add(1, Ordering::Relaxed),
    ));
    std::fs::create_dir_all(&root).expect("test directory exists");
    open_store(&dev_descriptor(
        "daemon-identity",
        root.join("store.db").to_string_lossy(),
    ))
    .expect("test store opens")
}

#[test]
fn hello_ack_machine_id_becomes_the_local_machine_id() {
    let store = test_store("adopt");
    let stored = store.ensure_local_machine_binding().unwrap().machine_id;
    assert_ne!(stored, DAEMON_MACHINE_ID);

    adopt_daemon_machine_id(&store, Some(DAEMON_MACHINE_ID)).unwrap();

    assert_eq!(
        store.ensure_local_machine_binding().unwrap().machine_id,
        DAEMON_MACHINE_ID
    );
}

#[test]
fn hello_ack_without_a_machine_id_keeps_the_stored_id() {
    for acked in [None, Some("not-a-machine-id")] {
        let store = test_store("older-daemon");
        let stored = store.ensure_local_machine_binding().unwrap().machine_id;
        adopt_daemon_machine_id(&store, acked).unwrap();
        assert_eq!(
            store.ensure_local_machine_binding().unwrap().machine_id,
            stored
        );
    }
}

#[test]
fn hello_ack_without_a_machine_id_never_invents_one() {
    let store = test_store("older-daemon-fresh");
    adopt_daemon_machine_id(&store, None).unwrap();
    assert_eq!(
        store
            .ensure_local_machine_binding()
            .map_err(|error| error.code()),
        Err("local_machine_id_unavailable")
    );
}

/// The declaration is compared as the bytes subc-protocol's own types
/// serialize to, so a rename in the protocol vocabulary shows up here.
#[test]
fn manifest_requires_project_identity() {
    let manifest = manifest(
        DEFAULT_MODULE_ID,
        &ProjectsRegistryConfig {
            enabled: true,
            connection: None,
        },
    );
    manifest
        .validate_capability_grammar()
        .expect("the capability block satisfies the protocol grammar");
    let expected = serde_json::to_string(&CapabilityRequirement {
        capability: "project-identity/v1".to_string(),
        need: CapabilityNeed::Required,
    })
    .unwrap();
    assert_eq!(
        expected,
        r#"{"capability":"project-identity/v1","need":"required"}"#
    );
    assert_eq!(
        serde_json::to_string(manifest.capabilities.as_ref().expect("declared")).unwrap(),
        format!(
            r#"{{"provides":["operator-app/v1","bind-no-project/v1","scope-workdir/v1","scope-federated/v1","wake-record-writer/v1","tool-provider/v1","call-keepalive/v1","call-yield/v1","stop-session/v1","system-text-default/v1","call-modes/v1","head-program-tools/v1","flow-scopes/v1","flow-identity-scopes/v1","agent-host/v1","agent-orchestrator/v1","awaited-work-card/v1","flow-digest-replace-key/v1","flow-digest-withdraw/v1","flow-digest-title/v1","plugin-access-requests/v1","persona-authoring/v2","agent-persona-pending/v1","import-knowledge-only/v1","import-old-projects/v1","import-model-service-tier/v1","quick-session-without-project/v1","refusal-causes/v1","persona-release-changes/v1","worker-control/v1","end-account-wait/v1","flow-wait-resolve/v1","flow-room-post/v1","flow-notice/v1","mail-notices/v1","flow-instances-without-end/v1","flow-owner-notice/v1","flow-owner-notice-undecided/v1","flow-owner-cards/v1","artifact-module-maker/v1","artifact-module-reader/v1","doctor/v1","permissions/v1","ask-recipient/v1","person-wrote/v1","user-commands/v1","ck-catalog-consumer-skill/v1","ck-catalog-consumer-persona/v1","ck-catalog-consumer-role/v1","worker-runs/v1","agent-inbox/v1","agent-data/v1","worker-escape/v1","session-description/v1","session-rename/v1","voice-call-delivery/v1","chat-sender-role/v1","chat-revoke/v1","kept-part-drop/v1","tool-views/v1","project-folder-follow/v1"],"requires":[{expected}],"must_never_reach":[]}}"#
        )
    );
    let declared = serde_json::to_value(&manifest).unwrap();
    subc_protocol::manifest::validate_manifest_capability_grammar(&declared)
        .expect("the serialized manifest passes the HELLO grammar check");
}

/// The production-source census independently pins builder and send sites.
/// Retain the site, not just the name: Athena's classifier, synthesizer and
/// spec workers select with distinct consumers.
fn census_routing_sites() -> Vec<String> {
    include_str!("route_consumer_census_tests.rs")
        .lines()
        .filter_map(|line| {
            syn::parse_str::<syn::LitStr>(line.trim().trim_end_matches(','))
                .ok()
                .map(|literal| literal.value())
        })
        .filter(|site| {
            [":input:", ":oneshot:", ":send:", ":consumer:"]
                .iter()
                .any(|marker| site.contains(marker))
        })
        .map(|site| {
            let (path, call) = site
                .split_once(':')
                .expect("routing site has a source path");
            format!(
                "{path}:{}",
                call.replace(prefrontal_core::LEGACY_MODULE_ID, PREFRONTAL_MODULE_ID)
            )
        })
        .collect()
}

mod routing_census_tests;

#[test]
fn core_manifest_routing_defaults_match_worker_roles() {
    let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    let consumers = manifest.role_declarations["routing/v1"]["consumers"]
        .as_array()
        .unwrap();
    let expected = [
            (
                prefrontal_core::module_name!(".mason"),
                json!({"title":"Workers","description":"Coding and other jobs Fonsos hand off","priority":"worker","iq":70,"eq":0,"tools":"required","workload":"code"}),
            ),
            (
                prefrontal_core::module_name!(".sidekick"),
                json!({"title":"Lookups","description":"Quick questions about code and documents","priority":"blocking","eq":0,"tools":"required","workload":"lookup"}),
            ),
            (prefrontal_core::module_name!(".sidekick.explore"), json!({"title":"Lookups: answer a question","iq":50})),
            (prefrontal_core::module_name!(".sidekick.map"), json!({"title":"Lookups: find code for a change","iq":45})),
            (prefrontal_core::module_name!(".sidekick.review"), json!({"title":"Lookups: review comments","iq":35})),
            (
                prefrontal_core::module_name!(".athena"),
                json!({"title":"Athena reviews","description":"Several models judge the same question","priority":"worker","tools":"required","workload":"reason"}),
            ),
            (
                prefrontal_core::module_name!(".athena.classifier"),
                json!({"title":"Athena reviews: sort the question","priority":"blocking","iq":30,"eq":0,"tools":"none"}),
            ),
            (
                prefrontal_core::module_name!(".athena.gather"),
                json!({"title":"Athena reviews: gather evidence","priority":"blocking","iq":30,"eq":0,"workload":"lookup"}),
            ),
            (
                prefrontal_core::module_name!(".athena.synthesizer"),
                json!({"title":"Athena reviews: write the answer","iq":90,"eq":0,"workload":"synthesize"}),
            ),
            (
                prefrontal_core::module_name!(".lab"),
                json!({"title":"Experiments","priority":"background","tools":"required","workload":"reason"}),
            ),
            (
                prefrontal_core::module_name!(".scenario"),
                json!({"title":"Test scenarios","priority":"interactive","iq":30,"eq":0,"tools":"required","placement":{"module":"broca"}}),
            ),
            (
                prefrontal_core::module_name!(".wake"),
                json!({"title":"Wake summaries","priority":"background","iq":30,"eq":0,"tools":"none"}),
            ),
        ]
        .into_iter()
        .collect::<std::collections::BTreeMap<_, _>>();
    let actual = consumers
        .iter()
        .map(|consumer| {
            let mut defaults = consumer.as_object().unwrap().clone();
            let name = defaults
                .remove("name")
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned();
            (name, Value::Object(defaults))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        actual,
        expected
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect()
    );
}

/// Desktop names each routing consumer by its declared title, so every core
/// consumer must carry one, and each must be a title routing accepts. Each
/// consumer is parsed on its own so a refusal names the consumer at fault.
#[test]
fn core_manifest_titles_every_routing_consumer() {
    let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    let consumers = manifest.role_declarations[cortexkit_role_routing::ROLE_DECLARATIONS_KEY]
        ["consumers"]
        .as_array()
        .expect("core declares a consumers list");
    assert_eq!(consumers.len(), CORE_ROUTING_CONSUMERS.len());
    for consumer in consumers {
        let name = consumer["name"].as_str().expect("consumer has a name");
        let title = consumer["title"]
            .as_str()
            .unwrap_or_else(|| panic!("consumer {name} declares no title"));
        assert!(
            cortexkit_role_routing::declarations::is_consumer_title(title),
            "consumer {name} title {title:?} is not a valid routing title"
        );
        let parsed = cortexkit_role_routing::parse_consumer_declarations_serving(
            &json!({"consumers": [consumer]}),
            &[
                cortexkit_role_routing::capabilities::CONSUMER_DECLARATIONS,
                cortexkit_role_routing::capabilities::CONSUMER_PRIORITY,
                cortexkit_role_routing::capabilities::SELECT_WORKLOAD,
                cortexkit_role_routing::capabilities::CONSUMER_TITLES,
            ],
        )
        .unwrap_or_else(|error| panic!("consumer {name} is refused: {error:?}"));
        assert_eq!(parsed.consumers[0].title.as_deref(), Some(title));
    }
}

#[test]
fn core_manifest_routing_priorities_match_consumer_roles() {
    use cortexkit_role_routing::declarations::ConsumerPriority::{
        Background, Blocking, Interactive, Worker,
    };

    let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    let slot = &manifest.role_declarations[cortexkit_role_routing::ROLE_DECLARATIONS_KEY];
    let declarations = cortexkit_role_routing::parse_consumer_declarations_serving(
        &Value::Object(slot.clone()),
        &[
            cortexkit_role_routing::capabilities::CONSUMER_DECLARATIONS,
            cortexkit_role_routing::capabilities::CONSUMER_PRIORITY,
            cortexkit_role_routing::capabilities::SELECT_WORKLOAD,
            cortexkit_role_routing::capabilities::CONSUMER_TITLES,
        ],
    )
    .expect("core routing priorities satisfy the live contract schema");
    let expected = [
        (prefrontal_core::module_name!(".athena"), Worker),
        (
            prefrontal_core::module_name!(".athena.classifier"),
            Blocking,
        ),
        (prefrontal_core::module_name!(".athena.gather"), Blocking),
        (prefrontal_core::module_name!(".athena.synthesizer"), Worker),
        (prefrontal_core::module_name!(".lab"), Background),
        (prefrontal_core::module_name!(".mason"), Worker),
        (prefrontal_core::module_name!(".scenario"), Interactive),
        (prefrontal_core::module_name!(".sidekick"), Blocking),
        (prefrontal_core::module_name!(".sidekick.explore"), Blocking),
        (prefrontal_core::module_name!(".sidekick.map"), Blocking),
        (prefrontal_core::module_name!(".sidekick.review"), Blocking),
        (prefrontal_core::module_name!(".wake"), Background),
    ];
    assert_eq!(declarations.consumers.len(), expected.len());
    for (name, expected_priority) in expected {
        assert!(
            declarations
                .consumers
                .iter()
                .any(|consumer| consumer.name == name),
            "missing declared consumer {name}"
        );
        // Routing resolves dotted ancestors, including undeclared intermediate
        // names such as athena.spec. Require an explicit ancestor class rather
        // than letting the router's worker fallback hide a missing declaration.
        let mut ancestor = name;
        let priority = loop {
            if let Some(priority) = declarations
                .consumers
                .iter()
                .find(|consumer| consumer.name == ancestor)
                .and_then(|consumer| consumer.defaults.priority)
            {
                break Some(priority);
            }
            let Some((parent, _)) = ancestor.rsplit_once('.') else {
                break None;
            };
            ancestor = parent;
        };
        assert_eq!(priority, Some(expected_priority), "priority for {name}");
    }
}

/// Core declares flow-scopes/v1, for the read ops a flow may call, and serves
/// flows as flows through its own allowlist (crate::flow_scope_gate). It also
/// declares flow-identity-scopes/v1: that capability only says core decodes a
/// flow stamp's version, code hash and install id, which the daemon forwards to
/// declaring readers alone. `work.status` needs the version to find the flow's
/// owner, so without it every flow call to it was refused.
#[test]
fn core_manifest_declares_flow_scopes_and_reads_flow_identity() {
    for enabled in [false, true] {
        let manifest = manifest(
            DEFAULT_MODULE_ID,
            &ProjectsRegistryConfig {
                enabled,
                connection: None,
            },
        );
        let provides = manifest
            .capabilities
            .expect("core declares its capabilities")
            .provides;
        assert!(
            provides.iter().any(|cap| cap == "flow-scopes/v1"),
            "flows reach diagnostics.findings through a flow-stamped route"
        );
        assert!(provides.iter().any(|cap| cap == "flow-identity-scopes/v1"));
    }
}

#[test]
fn manifest_advertises_flow_digest_replace_key_for_basal_gating() {
    for enabled in [false, true] {
        let manifest = manifest(
            DEFAULT_MODULE_ID,
            &ProjectsRegistryConfig {
                enabled,
                connection: None,
            },
        );
        assert!(manifest
            .capabilities
            .unwrap()
            .provides
            .iter()
            .any(|capability| capability == "flow-digest-replace-key/v1"));
    }
}

#[test]
fn manifest_advertises_owner_notice_only_with_its_mutating_operation() {
    for enabled in [false, true] {
        let manifest = manifest(
            DEFAULT_MODULE_ID,
            &ProjectsRegistryConfig {
                enabled,
                connection: None,
            },
        );
        assert!(manifest
            .capabilities
            .unwrap()
            .provides
            .iter()
            .any(|capability| capability == "flow-owner-notice/v1"));
    }
    // Owner notices arrive only on the bus; there is no management op for them.
    assert!(!served_operations()
        .iter()
        .any(|operation| operation.name == prefrontal_core_module::flow_owner_notice::OP));
}

#[test]
fn flow_room_post_capability_and_mutation_are_advertised() {
    let advertised = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    assert!(advertised
        .capabilities
        .unwrap()
        .provides
        .iter()
        .any(|tag| tag == "flow-room-post/v1"));
    assert!(served_operations()
        .iter()
        .any(|op| op.name == "sink.room.post"
            && op.kind == subc_protocol::manifest::ManagementOperationKind::Mutate));
}

#[test]
fn flow_notice_capability_mutations_and_manager_registration() {
    let advertised = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    assert!(advertised
        .capabilities
        .unwrap()
        .provides
        .iter()
        .any(|tag| tag == "flow-notice/v1"));
    for method in [
        prefrontal_core_module::flow_notice::SEND,
        prefrontal_core_module::flow_notice::RESOLVE,
    ] {
        assert_eq!(
            served_operations()
                .iter()
                .filter(|op| op.name == method && op.kind == ManagementOperationKind::Mutate)
                .count(),
            1
        );
    }
}

#[test]
fn flow_wait_resolve_capability_is_advertised() {
    let advertised = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    assert!(advertised
        .capabilities
        .unwrap()
        .provides
        .iter()
        .any(|tag| tag == "flow-wait-resolve/v1"));
    assert!(served_operations()
        .iter()
        .any(|op| op.name == "sink.wait_resolve"
            && op.kind == subc_protocol::manifest::ManagementOperationKind::Mutate));
}

#[test]
fn manifest_omits_project_identity_when_registry_disabled() {
    let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    manifest.validate_capability_grammar().unwrap();
    let capabilities = manifest.capabilities.expect("declared");
    assert!(capabilities
        .requires
        .iter()
        .all(|requirement| requirement.capability
            != manifest_capabilities::PROJECT_IDENTITY_CAPABILITY));
    assert_eq!(
        capabilities.provides,
        vec![
            subc_protocol::peer::OPERATOR_APP_CAPABILITY,
            subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY,
            subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY,
            subc_protocol::scope::SCOPE_FEDERATED_CAPABILITY,
            cortexkit_role_tool_display::WAKE_RECORD_WRITER_CAPABILITY,
            "tool-provider/v1",
            "call-keepalive/v1",
            cortexkit_role_tool_provider::CALL_YIELD_V1,
            "stop-session/v1",
            "system-text-default/v1",
            "call-modes/v1",
            prefrontal_core_module::codemode_head::CAPABILITY,
            prefrontal_core_module::scope_owner::FLOW_SCOPES_CAPABILITY,
            prefrontal_core_module::scope_owner::FLOW_IDENTITY_SCOPES_CAPABILITY,
            "agent-host/v1",
            "agent-orchestrator/v1",
            "awaited-work-card/v1",
            "flow-digest-replace-key/v1",
            "flow-digest-withdraw/v1",
            "flow-digest-title/v1",
            "plugin-access-requests/v1",
            "persona-authoring/v2",
            "agent-persona-pending/v1",
            "import-knowledge-only/v1",
            "import-old-projects/v1",
            "import-model-service-tier/v1",
            "quick-session-without-project/v1",
            "refusal-causes/v1",
            "persona-release-changes/v1",
            "worker-control/v1",
            "end-account-wait/v1",
            "flow-wait-resolve/v1",
            "flow-room-post/v1",
            "flow-notice/v1",
            "mail-notices/v1",
            "flow-instances-without-end/v1",
            "flow-owner-notice/v1",
            "flow-owner-notice-undecided/v1",
            "flow-owner-cards/v1",
            "artifact-module-maker/v1",
            "artifact-module-reader/v1",
            "doctor/v1",
            "permissions/v1",
            "ask-recipient/v1",
            "person-wrote/v1",
            cortexkit_role_user_commands::PROVIDES,
            "ck-catalog-consumer-skill/v1",
            "ck-catalog-consumer-persona/v1",
            "ck-catalog-consumer-role/v1",
            "worker-runs/v1",
            "agent-inbox/v1",
            cortexkit_role_agent_data::PROVIDES,
            "worker-escape/v1",
            "session-description/v1",
            "session-rename/v1",
            "voice-call-delivery/v1",
            "chat-sender-role/v1",
            "chat-revoke/v1",
            "kept-part-drop/v1",
            "tool-views/v1"
        ]
    );
}
