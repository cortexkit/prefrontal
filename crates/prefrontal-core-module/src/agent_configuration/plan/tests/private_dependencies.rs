use super::*;
use crate::persona_selection_test_support::{
    catalog_fixture, private_parent_flow_pins, private_persona_layer, INHERITED_FLOW,
    PRIVATE_DEP_VERSION, PRIVATE_PARENT,
};
use prefrontal_base::fetch_plan::plan::build_plan;
use prefrontal_core_store::{
    runner_head::{RunnerHeadAdmissionError, RunnerHeadBinding},
    runner_head_typed::RouteProjection,
};

fn binding(agent: &str, root: &Path, marker: &str) -> RunnerHeadBinding {
    let mut spec = PlanSpec::default();
    spec.system_text_items.push(PlanItem::new(
        prefrontal_core::MODULE_ID,
        "head",
        json!({"marker":marker}),
    ));
    let plan = build_plan(&spec).unwrap();
    RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode2".into(),
        native_session: "ses_dependency_test".into(),
        project_root: root.to_string_lossy().into_owned(),
        model: json!({"provider":"anthropic","model":"claude-opus-4-7"}),
        plan: plan.value,
        plan_identity: plan.identity,
        host_started_at_ms: None,
        adopted_at_ms: None,
    }
}

#[tokio::test]
async fn a_private_persona_keeps_getting_plans_when_what_it_names_is_updated_or_removed() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let catalog = catalog_fixture(&runtime, root);
    let [parent, flow] = private_parent_flow_pins(root);
    catalog.publish(3, &[parent.clone(), flow.clone()]).await;
    let installed = catalog.consumer.installed_packages();
    assert!(installed.persona_pin(PRIVATE_PARENT).is_none());
    let bytes = private::compile(
        &private_persona_layer("Private child.\n", Some(PRIVATE_PARENT)),
        &installed,
        &catalog.consumer.cache,
    )
    .unwrap();
    runtime
        .store
        .import_local_persona_pin_for_test(&agent, &bytes)
        .unwrap();
    let capture = || runtime.capture_head_plan_input(&agent, root);
    let lookup = |expected_name| {
        catalog
            .consumer
            .installed_packages()
            .checked_private_persona(&runtime.store, &bytes.digest, expected_name)
    };
    let captured = capture().unwrap().unwrap();
    assert_eq!(
        lookup(Some("local:persona-other")).unwrap_err().code,
        "private_persona_missing"
    );
    assert!(captured.saved.is_none());
    assert!(captured.configured.lists.skills.is_empty());
    let plan = binding(&agent, root, "captured before the flow changed");

    let mut newer = flow.clone();
    newer["version"] = json!("2.0.0");
    catalog.publish(4, &[parent.clone(), newer]).await;
    let admit = |input: &HeadPlanInput| {
        runtime.store.record_rechecked_runner_head_plan_mode(
            &plan,
            false,
            4,
            Some(&input.guard),
            None,
        )
    };
    assert_eq!(
        admit(&captured).unwrap_err(),
        RunnerHeadAdmissionError::ConfigurationChanged
    );
    assert!(runtime.store.runner_head_binding(&agent).unwrap().is_none());
    assert!(admit(&capture().unwrap().unwrap()).is_ok());
    assert_eq!(lookup(None).unwrap().0.bytes.digest, bytes.digest);

    // Removed: nobody can choose the persona any more, but the Fonso that runs
    // it isn't cut off from plan changes.
    catalog.publish(5, std::slice::from_ref(&parent)).await;
    let error = lookup(None).unwrap_err();
    assert_eq!(error.code, "persona_dependency_missing");
    assert_eq!(
        error.detail,
        Some(json!({"package":INHERITED_FLOW,"version":PRIVATE_DEP_VERSION}))
    );
    assert!(admit(&capture().unwrap().unwrap()).is_ok());
    assert_eq!(
        runtime
            .store
            .agent_local_persona(&agent)
            .unwrap()
            .unwrap()
            .digest,
        bytes.digest
    );
}

#[test]
fn private_plan_admission_rechecks_rows_options_and_pin_without_replacing_the_accepted_plan() {
    use prefrontal_core_store::agent_configuration::{
        ApplyAgentConfiguration, ConfigurationItemChange,
    };
    use prefrontal_core_store::agent_registry::{AgentRole, CreateAgentRow};
    use prefrontal_core_store::runner_head_typed::PlanRoutes;

    let runtime = crate::manager_runtime::tests::runtime();
    let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let catalog = catalog_fixture(&runtime, root);
    let compile = |prompt| {
        let mut layer = private_persona_layer(prompt, None);
        layer.body["options"] = json!([{"id":"length","title":"Length","default":"short",
            "values":[{"id":"short","title":"Short"},{"id":"long","title":"Long"}]}]);
        private::compile(
            &layer,
            &InstalledPackages::default(),
            &catalog.consumer.cache,
        )
        .unwrap()
    };
    let a = compile("Version A\n");
    let b = compile("Version B\n");
    let b_owner = runtime
        .store
        .create_agent_row(&CreateAgentRow {
            name: "Private version B owner".into(),
            tag: "version-b-owner".into(),
            role: AgentRole::Head,
            project_id: Some("private-version-b".into()),
            workspace_id: None,
            persona_ref: Some("swe-head".into()),
            residence: runtime
                .store
                .get_agent_row(&agent)
                .unwrap()
                .unwrap()
                .residence
                .unwrap(),
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id;
    let capture = || {
        runtime
            .capture_head_plan_input(&agent, root)
            .unwrap()
            .unwrap()
    };
    let a_plan = binding(&agent, root, "A");
    let b_plan = binding(&agent, root, "B");
    let a_routes = RouteProjection::default();
    let b_routes = RouteProjection {
        head_program_tools: true,
        ..Default::default()
    };
    let admit = |binding: &RunnerHeadBinding, input: &HeadPlanInput, routes: &RouteProjection| {
        runtime.store.record_rechecked_runner_head_plan_mode(
            binding,
            false,
            5,
            Some(&input.guard),
            Some(routes.clone()),
        )
    };
    let stale = |input: &HeadPlanInput| {
        assert_eq!(
            admit(&a_plan, input, &a_routes).unwrap_err(),
            RunnerHeadAdmissionError::ConfigurationChanged
        );
    };
    let save = |input: &HeadPlanInput,
                key: &str,
                changes: &[ConfigurationItemChange],
                options: &PersonaOptionValues| {
        runtime
            .store
            .apply_agent_configuration_with_options(
                ApplyAgentConfiguration {
                    agent_id: &agent,
                    persona_id: &input.configured.persona.id,
                    persona_incarnation: None,
                    expected_revision: input.guard.inputs.revision.unwrap_or(0),
                    updated_at_ms: 2,
                    updated_by: ConfigurationActor::Person,
                    request_key: key,
                    changes,
                },
                options,
                &|| Ok(()),
            )
            .unwrap();
    };
    runtime
        .store
        .import_local_persona_pin_for_test(&agent, &a)
        .unwrap();
    runtime
        .store
        .import_local_persona_pin_for_test(&b_owner, &b)
        .unwrap();
    admit(&a_plan, &capture(), &a_routes).unwrap();
    let input = capture();
    save(
        &input,
        "save-row",
        &[ConfigurationItemChange::Set(choice(
            BROWSER_GROUP,
            false,
            ConfigurationDelivery::Direct,
            BROWSER_PROVIDER,
            &[],
        ))],
        &BTreeMap::new(),
    );
    stale(&input);
    let input = capture();
    save(
        &input,
        "save-option",
        &[],
        &BTreeMap::from([("length".into(), "long".into())]),
    );
    stale(&input);
    let input_a = capture();
    runtime
        .store
        .repoint_local_persona_pin_for_test(&agent, &b.digest)
        .unwrap();
    stale(&input_a);
    let input_b = capture();
    let revision_b = private::revision(&b.checked_package().unwrap()).unwrap();
    assert_eq!(
        input_b.guard.persona.as_ref().unwrap().source_revision_hash,
        revision_b.source_revision_hash
    );
    assert_eq!(input_b.saved_options["length"], "long");
    admit(&b_plan, &input_b, &b_routes).unwrap();
    stale(&input_a);
    assert_eq!(
        runtime
            .store
            .runner_head_binding(&agent)
            .unwrap()
            .unwrap()
            .plan,
        b_plan.plan
    );
    assert_eq!(
        runtime.store.accepted_head_routes(&agent).unwrap(),
        PlanRoutes::Projected(Some(b_routes))
    );
    assert_eq!(
        runtime
            .store
            .active_persona_revision(&format!("agent:{agent}"))
            .unwrap(),
        Some(revision_b.source_revision_hash)
    );
}
