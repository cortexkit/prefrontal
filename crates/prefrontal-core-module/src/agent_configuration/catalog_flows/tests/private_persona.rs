use super::*;
use prefrontal_base::persona::catalog::loader::{BASE_HEAD_PERSONA, DEFAULT_HEAD_PERSONA};
use prefrontal_base::persona::revision::SourceRevisionPayload;
use prefrontal_core_store::agent_configuration::{
    AgentConfigurationItem, ApplyAgentConfiguration, ConfigurationActor, ConfigurationItemChange,
};
use prefrontal_core_store::catalog_reconcile::SwitchAgentPersona;
use prefrontal_core_store::local_persona::{LocalPersona, LocalPersonaBytes};

fn pin_with_flow(runtime: &ManagerRuntime, agent: &str, need: Need) {
    let name = "local:persona-flow-fixture";
    let prompt = "Fixture prompt.";
    let source = SourceRevisionPayload {
        schema: "persona-source-revision/v1".into(),
        role: "swe-head".into(),
        layers: Vec::new(),
        manifest: json!({"catalog_flows": [{"package": PACKAGE, "need": need}]}),
        extends: Vec::new(),
        skills: Vec::new(),
        catalog_pin: None,
    };
    let bytes = LocalPersonaBytes::from_package(&LocalPersona {
        name: name.into(),
        title: "Flow fixture".into(),
        summary: "Fixture".into(),
        prompt: prompt.into(),
        body: json!({"extends": BASE_HEAD_PERSONA, "prompt": "prompt.md"}),
        closure: json!({"requires": {}, "source": source, "templates": {
            "entry": "_local_prompt", "sources": {"_local_prompt": prompt},
            "allowed_includes": [], "allowed_extends": [],
        }}),
    })
    .unwrap();
    runtime
        .store
        .import_local_persona_pin_for_test(agent, &bytes)
        .unwrap();
    assert!(runtime
        .store
        .switch_agent_persona(SwitchAgentPersona {
            agent_id: agent,
            expected: &runtime.store.catalog_plan_inputs(agent).unwrap(),
            fallback_persona: DEFAULT_HEAD_PERSONA,
            persona: name,
            incarnation: None,
            local_digest: Some(&bytes.digest),
            builtin_ref: None,
            outgoing_flows: &[],
            incoming_flows: &[ListedFlow {
                package: PACKAGE.into(),
                need
            }],
            projection_version: runtime.store.catalog_projection_version().1,
            now: 1,
        })
        .unwrap());
}

#[tokio::test(start_paused = true)]
async fn follower_ensures_the_required_flow_of_a_configured_private_persona() {
    let root = ScratchDir::new("private-persona-flow-follower");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    pin_with_flow(&runtime, &agent, Need::Mandatory);

    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    basal.reply(Reply::Result(json!({"templates": []})));
    basal.reply(ensured(1));
    let (_selection, selections) = watch::channel(0);
    let mut follower = Box::pin(runtime.follow_catalog_flow_changes(selections, &client));
    assert!(poll!(&mut follower).is_pending());
    let calls = basal.calls.lock().unwrap();
    assert_eq!(calls[0]["method"], "flow.templates");
    assert_eq!(calls[1]["method"], "flow.instance.ensure");
    assert_eq!(calls[1]["params"]["generation"], 1);
    assert_eq!(calls.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn follower_recovers_a_private_persona_flow_removed_by_an_older_sender() {
    let root = ScratchDir::new("private-persona-flow-recovery");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    pin_with_flow(&runtime, &agent, Need::Recommended);
    // The old follower treated the private persona as having no requirements.
    let send = runtime
        .store
        .claim_catalog_flow(
            &FlowSelection {
                agent: &agent,
                inputs: &runtime.store.catalog_plan_inputs(&agent).unwrap(),
                projection: runtime.store.catalog_projection_version().1,
                listed: Some(&[]),
                fallback_persona: DEFAULT_HEAD_PERSONA,
            },
            &BTreeMap::new(),
        )
        .unwrap()
        .unwrap();
    assert!(!send.ensure);
    assert!(runtime
        .store
        .settle_catalog_flow(&send, Answer::Removed(None), 2)
        .unwrap());
    drop(runtime);

    let runtime = open(&root);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    basal.reply(ensured(3));
    let (_selection, selections) = watch::channel(0);
    let mut follower = Box::pin(runtime.follow_catalog_flow_changes(selections, &client));
    assert!(poll!(&mut follower).is_pending());
    basal.expect_calls(&agent, &[("ensure", 3)]);

    let saved = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &agent,
            persona_id: &saved.persona_id,
            persona_incarnation: None,
            expected_revision: saved.revision,
            updated_at_ms: 3,
            updated_by: ConfigurationActor::Person,
            request_key: "switch-flow-off",
            changes: &[ConfigurationItemChange::Set(AgentConfigurationItem {
                kind: ConfigurationItemKind::Flow,
                item_id: PACKAGE.into(),
                checked: false,
                delivery: None,
                served_by: None,
                unticked_tools: None,
                settings: None,
                incarnation: None,
            })],
        })
        .unwrap();
    basal.reply(Reply::Result(
        json!({"flow_id": "copy", "generation": 4, "removed": true}),
    ));
    assert!(poll!(&mut follower).is_pending());
    basal.expect_calls(&agent, &[("ensure", 3), ("remove", 4)]);
}

#[tokio::test(start_paused = true)]
async fn follower_does_not_remove_flows_for_an_unreadable_private_persona() {
    let root = ScratchDir::new("private-persona-flow-unreadable");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    pin_with_flow(&runtime, &agent, Need::Mandatory);
    runtime
        .store
        .with_board_write_for_test(|db| {
            db.execute(
                "UPDATE private_persona SET package_json='{}'
                 WHERE digest=(SELECT digest FROM private_persona_pin WHERE agent_id=?1)",
                [&agent],
            )
        })
        .unwrap();

    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    basal.reply(Reply::Result(
        json!({"flow_id": "copy", "generation": 2, "removed": true}),
    ));
    let (_selection, selections) = watch::channel(0);
    let mut follower = Box::pin(runtime.follow_catalog_flow_changes(selections, &client));
    assert!(poll!(&mut follower).is_pending());
    basal.expect_calls(&agent, &[]);
}
