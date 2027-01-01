use super::*;
use crate::persona_authoring::{dispatch, READ, SAVE};
use crate::persona_selection_test_support::{catalog_fixture, package_pin};
use prefrontal_base::fetch_plan::head_tool_groups::WORK;
use prefrontal_core_store::agent_configuration::ApplyAgentConfiguration;

const BASE: &str = "@cortexkit/persona-base";
const CHILD: &str = "@fixture/persona-authoring-child";

fn reply_option(default: &str) -> Value {
    json!({"id":"reply","title":"Reply","default":default, "values":[
        {"id":"say","title":"Say","message_tool":"say"},
        {"id":"notify","title":"Notify","message_tool":"notify"}
    ]})
}

fn catalog_layer(name: &str, version: &str, option: Value, requires: Value) -> Value {
    json!({"schema":"ck-package/v1", "name":name, "kind":"persona", "version":version,
        "summary":"Persona authoring fixture", "license":"MIT", "source":"https://example.test/personas",
        "requires":{"capabilities":[], "packages":requires},
        "body":{"prompt":"PROMPT.md", "capabilities":[], "skills":[], "flows":[], "options":[option]}})
}

#[tokio::test]
async fn catalog_forks_keep_legacy_tools_and_routes_and_freeze_own_message_options() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let catalog = catalog_fixture(&runtime, root);
    let base = package_pin(
        root,
        catalog_layer(BASE, "1.3.0", reply_option("say"), json!({})),
        None,
        "Base prompt.\n",
        false,
    );
    let child = package_pin(
        root,
        catalog_layer(
            CHILD,
            "1.0.0",
            reply_option("notify"),
            json!({BASE:"=1.3.0"}),
        ),
        Some(BASE),
        "Child prompt.\n",
        true,
    );
    catalog.publish(3, &[base, child]).await;
    let installed = catalog.consumer.installed_packages();
    assert!(installed.persona_pin(BASE).is_none());
    let call = |method, params| {
        dispatch(
            &runtime.store,
            &installed,
            &catalog.consumer.cache,
            method,
            params,
        )
    };
    let fork = call(SAVE, json!({"request_key":"fork-child", "slug":"fork-child", "from":{"name":CHILD,"version":"1.0.0"}})).unwrap();
    let child_read = call(READ, json!({"digest":fork["digest"]})).unwrap();
    assert_eq!(child_read["title"], CHILD);
    assert_eq!(child_read["requires"], json!({"packages":{BASE:"1.3.0"}}));
    let child_row = runtime
        .store
        .private_persona(fork["digest"].as_str().unwrap())
        .unwrap()
        .unwrap();
    runtime
        .store
        .import_local_persona_pin_for_test(&agent, &child_row.bytes)
        .unwrap();
    let captured = runtime
        .capture_head_plan_input(&agent, root)
        .unwrap()
        .unwrap();
    let groups = captured.head_tool_groups(true).unwrap();
    assert!(!groups.omitted_tools(true).any(|tool| tool == "work"));
    assert!(groups.selected.contains(WORK));
    assert!(
        groups.protected,
        "the accepted plan must keep legacy route admission"
    );
    let revision = captured.guard.persona.as_ref().unwrap();
    let mut options = crate::runner_head_runtime::HeadPersonaOptions::resolve(
        Some(&revision.payload_json),
        &captured.saved_options,
    )
    .unwrap();
    options.select_tool_groups(Some(&captured), false).unwrap();
    use prefrontal_core_store::runner_head_typed::PlanRoutes;
    let route_mode = PlanRoutes::from_projection(Some(options.into_route_projection(false)));
    assert!(matches!(route_mode, PlanRoutes::Protected(_)));
    let modules = [json!({"module_id":prefrontal_core::MODULE_ID,
        "capabilities":{"provides":["call-modes/v1"]},
        "roles":[{"role":"tool_provider","tools":[{"name":"work","modes":["codemode"]}]}]})];
    let route_names = |mode: &PlanRoutes| {
        prefrontal_base::codemode_scope::catalog_with_head_plan(
            &modules,
            None,
            Some(&json!({})),
            mode,
        )
        .unwrap()
        .into_iter()
        .map(|route| route.tool)
        .collect::<Vec<_>>()
    };
    assert_eq!(route_names(&route_mode), ["work"]);
    assert_eq!(route_names(&route_mode), route_names(&PlanRoutes::Legacy));

    let mut body = child_read["body"].clone();
    body["options"][0]["title"] = json!("Message");
    let edit = |key, body| {
        json!({"request_key":key, "digest":fork["digest"], "title": child_read["title"],
        "summary":child_read["summary"], "prompt":child_read["prompt"], "requires":child_read["requires"], "body":body})
    };
    let error = call(SAVE, edit("option-edit", body.clone())).unwrap_err();
    assert_eq!(error.code, "persona_option_changed");
    assert_eq!(error.detail, Some(json!({"option":"reply"})));
    body["options"][0]["title"] = json!("Reply");
    body["options"][0]["default"] = json!("say");
    assert_eq!(call(SAVE, edit("option-edit", body)).unwrap()["version"], 2);

    let fork = call(SAVE, json!({"request_key":"fork-base", "slug":"fork-base", "from":{"name":BASE,"version":"1.3.0"}})).unwrap();
    let mut read = call(READ, json!({"digest":fork["digest"]})).unwrap();
    assert_eq!(read["title"], BASE);
    assert_eq!(read["body"]["options"], json!([reply_option("say")]));
    let without_origin = |method, params| {
        dispatch(
            &runtime.store,
            &Default::default(),
            &catalog.consumer.cache,
            method,
            params,
        )
    };
    let private = without_origin(SAVE, json!({"request_key":"fork-of-fork", "slug":"fork-again", "from":{"digest":fork["digest"]}})).unwrap();
    let again = without_origin(READ, json!({"digest":private["digest"]})).unwrap();
    assert_eq!(
        again["message_tool_snapshot"],
        read["message_tool_snapshot"]
    );
    assert!(again["forked_from"].is_null());
    read["body"]["options"][0]["values"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    let invalid = |body: Value| {
        json!({"request_key":"check-frozen", "digest":fork["digest"], "title":read["title"],
        "summary":read["summary"], "prompt":read["prompt"], "requires":read["requires"], "body":body})
    };
    assert_eq!(
        without_origin(SAVE, invalid(read["body"].clone()))
            .unwrap_err()
            .code,
        "persona_message_tool_option"
    );
    let mut body = again["body"].clone();
    body["options"][0]["title"] = json!("Message");
    assert_eq!(without_origin(SAVE, invalid(body)).unwrap()["version"], 2);
}

#[tokio::test]
async fn unedited_legacy_base_fork_keeps_its_original_coordination_tools() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let catalog = catalog_fixture(&runtime, root);
    let base = package_pin(
        root,
        catalog_layer(BASE, "1.3.0", reply_option("say"), json!({})),
        None,
        "Base prompt.\n",
        true,
    );
    catalog.publish(3, &[base]).await;
    runtime
        .store
        .set_agent_persona_ref(&agent, Some(BASE), 2)
        .unwrap();
    let composed = || async {
        let input = runtime
            .capture_head_plan_input(&agent, root)
            .unwrap()
            .unwrap();
        let revision = input.guard.persona.as_ref().unwrap();
        let mut options = crate::runner_head_runtime::HeadPersonaOptions::resolve(
            Some(&revision.payload_json),
            &input.saved_options,
        )
        .unwrap();
        options.select_tool_groups(Some(&input), false).unwrap();
        let mut spec = PlanSpec::default();
        runtime
            .compose_runner_core_tools(
                &mut spec,
                &[],
                root,
                &agent,
                false,
                false,
                &Value::Null,
                &options,
            )
            .await
            .unwrap();
        spec.tool_items
            .into_iter()
            .flat_map(|item| item.tools.into_iter().map(|tool| tool.name))
            .collect::<BTreeSet<_>>()
    };
    let original = composed().await;
    assert!(original.contains("ask"));
    assert!(!original.contains("meeting"));
    let fork = dispatch(
        &runtime.store, &catalog.consumer.installed_packages(), &catalog.consumer.cache, SAVE,
        json!({"request_key":"fork-base", "slug":"fork-base", "from":{"name":BASE,"version":"1.3.0"}}),
    ).unwrap();
    let row = runtime
        .store
        .private_persona(fork["digest"].as_str().unwrap())
        .unwrap()
        .unwrap();
    runtime
        .store
        .import_local_persona_pin_for_test(&agent, &row.bytes)
        .unwrap();
    assert_eq!(composed().await, original);
}

#[test]
fn edit_keeps_removed_options_stored_but_not_applicable_until_restored() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let cache = prefrontal_base::catalog_blob::BlobCache::for_database(&root.join("store.db"));
    let dispatch = |method, params| {
        dispatch(&runtime.store, &Default::default(), &cache, method, params).unwrap()
    };
    let options = json!([{"id":"length", "title":"Length","default":"short","values":[
        {"id":"short","title":"Short"},{"id":"long","title":"Long"}]}]);
    let a = dispatch(
        SAVE,
        json!({"request_key":"create", "slug":"dormant", "title":"Dormant", "summary":"Fixture",
        "prompt":"Version A.\n", "capabilities":[], "skills":[], "flows":[], "options":options}),
    );
    let bytes = runtime
        .store
        .private_persona(a["digest"].as_str().unwrap())
        .unwrap()
        .unwrap()
        .bytes;
    runtime
        .store
        .import_local_persona_pin_for_test(&agent, &bytes)
        .unwrap();
    let name = a["name"].as_str().unwrap();
    let captured = || {
        runtime
            .capture_head_plan_input(&agent, root)
            .unwrap()
            .unwrap()
    };
    runtime
        .store
        .apply_agent_configuration_with_options(
            ApplyAgentConfiguration {
                agent_id: &agent,
                persona_id: name,
                persona_incarnation: None,
                expected_revision: captured().guard.inputs.revision.unwrap_or(0),
                updated_at_ms: 2,
                updated_by: ConfigurationActor::Person,
                request_key: "save-option",
                changes: &[],
            },
            &BTreeMap::from([("length".into(), "long".into())]),
            &|| Ok(()),
        )
        .unwrap();
    let applicable = |input: HeadPlanInput| {
        private_choices::has_choice(
            &input.configured.lists,
            choices(&input.configured.persona, &input.saved),
            &input.saved_options,
        )
    };
    assert!(applicable(captured()));
    let edit = |key, digest, prompt, options| {
        dispatch(
            SAVE,
            json!({"request_key":key, "digest":digest,
        "title":"Dormant", "summary":"Fixture", "prompt":prompt, "requires":{"packages":{}},
        "body":{"prompt":"prompt.md", "capabilities":[], "skills":[], "flows":[], "options":options}}),
        )
    };
    let no_options = json!([]);
    let b = edit("remove-option", &a["digest"], "Version B.\n", &no_options);
    assert!(!applicable(captured()));
    assert_eq!(
        runtime.store.agent_persona_options(&agent).unwrap()["length"],
        "long"
    );
    edit("restore-option", &b["digest"], "Version C.\n", &options);
    assert!(applicable(captured()));
}

#[tokio::test]
async fn a_copy_without_a_base_uses_the_fonsos_own_abilities_like_its_original() {
    use prefrontal_core_store::agent_configuration::ConfigurationItemChange;

    const LISTED: &str = "code.read/v1";
    const OWN: &str = "web.search/v1";
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let catalog = catalog_fixture(&runtime, root);
    let mut original = catalog_layer(CHILD, "1.0.0", reply_option("say"), json!({}));
    original["body"]["options"] = json!([]);
    original["body"]["capabilities"] =
        json!([{"capability":LISTED,"need":"recommended","delivery":"direct"}]);
    let original = package_pin(root, original, None, "Original.\n", true);
    catalog.publish(3, &[original]).await;
    runtime
        .agent_set_persona(
            json!({"agent_id":agent, "persona":CHILD}),
            Some("operator:test"),
        )
        .await
        .unwrap();
    let choose = |key: &str| {
        let row = runtime.store.agent_configuration(&agent).unwrap().unwrap();
        let changes = [LISTED, OWN].map(|ability| {
            ConfigurationItemChange::Set(choice(
                ability,
                ability == OWN,
                ConfigurationDelivery::Direct,
                "fixture",
                &[],
            ))
        });
        runtime
            .store
            .apply_agent_configuration(ApplyAgentConfiguration {
                agent_id: &agent,
                persona_id: &row.persona_id,
                persona_incarnation: row.persona_incarnation.as_deref(),
                expected_revision: row.revision,
                updated_at_ms: 2,
                updated_by: ConfigurationActor::Person,
                request_key: key,
                changes: &changes,
            })
            .unwrap();
    };
    // The saved abilities that the plan uses, and whether it leaves out every
    // tool that is neither listed nor ticked.
    let used = || {
        let input = runtime
            .capture_head_plan_input(&agent, root)
            .unwrap()
            .unwrap();
        let strict = restricts_default_tools(
            &input.configured,
            has_saved_configuration(
                &input.configured,
                None,
                input.saved.as_ref(),
                &input.saved_options,
            ),
        );
        (input.saved.unwrap().items, strict)
    };
    choose("choose");
    let before = used();
    assert_eq!(before.0.len(), 2);
    assert!(before.1);

    let copy = runtime
        .save_persona_for_agent(
            json!({"request_key":"copy", "agent_id":agent, "slug":"copy",
            "from":{"name":CHILD,"version":"1.0.0"}}),
        )
        .await
        .unwrap();
    assert_eq!(used(), before);
    let edit = |digest: &Value, body: Value| {
        json!({"request_key":format!("edit-{digest}"), "agent_id":agent, "digest":digest,
            "title":"Changed", "summary":"Changed", "prompt":"Changed.\n", "body":body,
            "requires":{"packages":{}}})
    };
    let mut body = json!({"prompt":"prompt.md", "skills":[], "flows":[], "options":[],
        "capabilities":[{"capability":LISTED,"need":"recommended","delivery":"direct"}]});
    runtime
        .save_persona_for_agent(edit(&copy["digest"], body.clone()))
        .await
        .unwrap();
    assert_eq!(used(), before);

    // A persona from scratch has no original whose abilities it could offer.
    let scratch = runtime
        .save_persona_for_agent(json!({"request_key":"scratch", "agent_id":agent,
            "slug":"scratch", "title":"Scratch", "summary":"Scratch", "prompt":"Scratch.\n",
            "capabilities":body["capabilities"], "skills":[], "flows":[], "options":[]}))
        .await
        .unwrap();
    choose("choose-again");
    body["options"] = json!([]);
    runtime
        .save_persona_for_agent(edit(&scratch["digest"], body))
        .await
        .unwrap();
    let left = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(
        left.items
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        [LISTED]
    );
}
