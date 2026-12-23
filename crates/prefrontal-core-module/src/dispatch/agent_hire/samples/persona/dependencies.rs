use super::*;

#[tokio::test]
async fn hire_private_dependency_sample_matches_real_handler() {
    use prefrontal_core_module::persona_selection_test_support::{
        catalog_fixture, private_parent_flow_pins, private_persona_layer, INHERITED_FLOW,
        PRIVATE_DEP_VERSION, PRIVATE_PARENT,
    };

    let f = Fixture::new();
    let persona =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let operator = hire_cases::route("ck-desktop", true, false);
    let seed = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "fixture-owner",
        &operator,
        hire_cases::params(
            "fixture-owner",
            json!({"role":"workspace_head", "workspace_id":WORKSPACE}),
        ),
        RunnerReply::Accept,
    )
    .await;
    let owner = seed["agent_id"].as_str().unwrap();
    drop(persona);
    let catalog = catalog_fixture(f.manager(), &f.root);
    let [parent, flow] = private_parent_flow_pins(&f.root);
    catalog.publish(3, &[parent.clone(), flow.clone()]).await;
    let bytes = prefrontal_base::persona::private::compile(
        &private_persona_layer("Private child.\n", Some(PRIVATE_PARENT)),
        &catalog.consumer.installed_packages(),
        &catalog.consumer.cache,
    )
    .unwrap();
    f.store()
        .import_local_persona_pin_for_test(owner, &bytes)
        .unwrap();
    let mut params = hire_cases::params(
        "local-missing-flow",
        json!({"role":"workspace_head", "workspace_id":WORKSPACE}),
    );
    params["persona"] = json!({"package":"local:persona-private-fixture","version":bytes.digest});
    catalog.publish(4, std::slice::from_ref(&parent)).await;
    let create_before = f.relay.create_calls.lock().unwrap().len();
    let mut samples = Samples::new();
    let refusal = hire_cases::capture(
        &f,
        &mut samples,
        "local-missing-flow",
        &operator,
        params.clone(),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(refusal["state"], "refused");
    assert_eq!(refusal["code"], "persona_dependency_missing");
    assert_eq!(
        refusal["dependency"],
        json!({"package":INHERITED_FLOW,"version":PRIVATE_DEP_VERSION})
    );
    assert_eq!(f.relay.create_calls.lock().unwrap().len(), create_before);
    assert!(f
        .store()
        .hire_request("local-missing-flow")
        .unwrap()
        .is_none());
    let choices = prefrontal_base::agent_persona::choices(
        f.store(),
        &catalog.consumer.cache,
        &catalog.consumer.installed_packages(),
        json!({}),
    )
    .unwrap();
    assert!(choices["choices"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| { row["selector"] == params["persona"] && row["selectable"] == false }));
    let before = f.store().catalog_plan_inputs(owner).unwrap();
    let switch = f
        .manager()
        .agent_set_persona(
            json!({"agent_id":owner,"persona":params["persona"],"apply":"now"}),
            Some("operator"),
        )
        .await
        .unwrap_err();
    assert_eq!(switch.code, "persona_dependency_missing");
    assert_eq!(
        switch.detail,
        Some(json!({"package":INHERITED_FLOW,"version":PRIVATE_DEP_VERSION}))
    );
    assert_eq!(f.store().catalog_plan_inputs(owner).unwrap(), before);
    let sample_bytes = format!(
        "{}\n",
        serde_json::to_string_pretty(&samples["local-missing-flow"]).unwrap()
    );
    let (directory, update) = vector_directory();
    let path = directory.join("private-dependency.json");
    if update {
        std::fs::write(&path, sample_bytes).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(&path).unwrap(), sample_bytes);
    }

    catalog.publish(5, &[parent, flow]).await;
    let hired = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "local-missing-flow",
        &operator,
        params,
        RunnerReply::AcceptWithCatalogPlan,
    )
    .await;
    assert_eq!(hired["state"], "started", "{hired}");
    let hired_id = hired["agent_id"].as_str().unwrap();
    assert_eq!(
        f.store()
            .agent_local_persona(hired_id)
            .unwrap()
            .unwrap()
            .digest,
        bytes.digest
    );
    assert_eq!(
        f.store()
            .get_agent_row(hired_id)
            .unwrap()
            .unwrap()
            .persona_ref
            .as_deref(),
        Some(DEFAULT_HEAD_PERSONA)
    );
}
