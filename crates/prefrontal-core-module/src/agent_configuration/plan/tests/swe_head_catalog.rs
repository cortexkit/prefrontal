use super::*;
use crate::persona_selection_test_support::{package_pin_from_bytes, publish_catalog};
use prefrontal_base::fetch_plan::plan::{build_plan, head_persona_item, FetchPlan, PlanModel};
use prefrontal_base::{codemode_head, codemode_scope, forwarding_provider};
use prefrontal_core_store::agent_configuration::ApplyAgentConfiguration;

mod flows;
mod rollout;

const HEAD: &str = "@cortexkit/persona-swe-head";
const HEAD_MANIFEST: &[u8] =
    include_bytes!("fixtures/personas-1216-release/persona-swe-head/ck.json");

mod snapshots;

fn published_pins(root: &Path) -> Vec<Value> {
    let mut pins = vec![
        package_pin_from_bytes(
            root,
            include_bytes!("fixtures/personas-1216-release/persona-base/ck.json"),
            include_bytes!("fixtures/personas-1216-release/persona-base/PROMPT.md"),
            false,
        ),
        package_pin_from_bytes(
            root,
            HEAD_MANIFEST,
            include_bytes!("fixtures/personas-1216-release/persona-swe-head/PROMPT.md"),
            true,
        ),
    ];
    let manifest: Value = serde_json::from_slice(HEAD_MANIFEST).unwrap();
    // Include the published skill pins in the fixture's install response without
    // fetching their files. Search-delivered skills supply neither text nor tools.
    for skill in manifest["body"]["skills"].as_array().unwrap() {
        let name = skill["skill"].as_str().unwrap();
        let (repository, folder) = name
            .strip_prefix("github:")
            .unwrap()
            .split_once('#')
            .unwrap();
        pins.push(json!({
            "name": name, "kind": "skill", "version": skill["commit"], "source": "github",
            "repository": repository, "skill": folder, "content_sha256": skill["content_sha256"],
        }));
    }
    pins
}

fn answer(pairs: &[(&str, &[&str])]) -> Value {
    let schema = json!({"type":"object"});
    let tools: Vec<_> = pairs
        .iter()
        .map(|(name, tags)| {
            CatalogTool::new(
                *name,
                catalog::schema_digest(&schema).unwrap(),
                1,
                schema.clone(),
            )
            .with_capabilities(tags.iter().map(|tag| (*tag).into()).collect())
            .with_modes(vec![CallMode::Classic, CallMode::Codemode])
        })
        .collect();
    json!({"tools": tools})
}

fn aft_catalog() -> Value {
    let mut catalog: Value = serde_json::from_str(include_str!(
        "../../../../../../test-vectors/aft-catalog-tp2-batch24/head-gpt.catalog.json"
    ))
    .unwrap();
    let tools = catalog["tools"].as_array_mut().unwrap();
    // The historical capture predates AFT's regrouping of its edit tools.
    tools.retain(|tool| tool["name"] != "aft_import");
    let safety = tools
        .iter_mut()
        .find(|tool| tool["name"] == "aft_safety")
        .unwrap();
    safety["name"] = json!("safety");
    safety["capabilities"] = json!(["code.edit/v1"]);
    catalog
}

fn provider_answers() -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("aft".into(), aft_catalog()),
        (
            "magic-context".into(),
            answer(&[
                ("ctx_search", &["magic-context:archive.search/v1"]),
                ("ctx_reduce", &["magic-context:context.reduce/v1"]),
                ("ctx_expand", &["magic-context:history.expand/v1"]),
                ("remember", &["magic-context:memory.write/v1"]),
                ("ctx_note", &["magic-context:notes/v1"]),
            ]),
        ),
        (
            "basal".into(),
            answer(&[("codemode", &["basal:codemode/v1"])]),
        ),
        ("cerebellum".into(), json!({"tools": tools("cerebellum")})),
        ("plexus".into(), json!({"tools": tools("plexus")})),
        (MEDIA_PROVIDER.into(), media_catalog(json!(media_tools()))),
    ])
}

/// The modules as the service lists them: a tool's tags and call modes stand
/// only in its provider's own catalog.
fn service_entries(modules: &[Value]) -> Vec<Value> {
    let mut entries = modules.to_vec();
    for entry in &mut entries {
        for role in entry["roles"].as_array_mut().into_iter().flatten() {
            for tool in role["tools"].as_array_mut().into_iter().flatten() {
                let tool = tool.as_object_mut().unwrap();
                tool.remove("capabilities");
                tool.remove("modes");
            }
        }
    }
    entries
}

async fn compose(
    runtime: &ManagerRuntime,
    agent: &str,
    input: HeadPlanInput,
) -> (String, FetchPlan, Vec<codemode_scope::CatalogTool>) {
    use crate::forwarding_provider::system_text::TextModel;
    use crate::manager_runtime::head_persona_identity::head_persona_context_inputs;
    use prefrontal_base::persona::context::{dispatch_context, HeadPersonaAgent};
    use prefrontal_core_store::{agent_registry::AgentRole, session_scope::ScopeHarness};

    let answers = provider_answers();
    let model = PlanModel {
        provider: "openai".into(),
        id: "gpt-5.6-sol".into(),
        variant: None,
    };
    let mut spec = PlanSpec::default();
    for (provider, catalog) in &answers {
        if matches!(provider.as_str(), MEDIA_PROVIDER | "cerebellum" | "plexus") {
            continue;
        }
        let manifest = manifest_from_answer(provider, catalog).unwrap();
        let item = PlanItem::new(provider, "head", json!({}));
        spec.tool_items.push(ToolItem {
            item,
            tools: manifest.tools,
        });
        tool_definitions::add(
            &mut spec.tool_definitions,
            provider,
            &manifest.catalog_tools,
        );
    }
    spec.system_text_items.push(head_persona_item(&model));
    let served = forwarding_provider::ServedTools::from_catalog_modules(&[])
        .with_runner_head_config(json!({"board":{"enabled":true}}));
    let persona_options = crate::runner_head_runtime::HeadPersonaOptions::resolve(
        input
            .guard
            .persona
            .as_ref()
            .map(|persona| persona.payload_json.as_str()),
        &input.saved_options,
    )
    .unwrap();
    crate::runner_head_tools::use_runner_head_tools_cached_omitting(
        &mut spec,
        &[],
        &served,
        false,
        Some(persona_options.message_tool.as_str()),
        None,
        &[],
    )
    .unwrap();
    let mut modules: Vec<_> = answers
        .iter()
        .map(|(module, answer)| json!({
            "module_id":module,"capabilities":{"provides":["tool-provider/v1", "call-modes/v1"]},
            "roles":[{"role":"tool_provider","tools":answer["tools"]}]
        }))
        .collect();
    let mut core_program_tools =
        forwarding_provider::answer_catalog(&json!({"params":{}}), &served).unwrap()["tools"]
            .take();
    codemode_head::declare_run_modes(&mut core_program_tools);
    modules.push(json!({
        "module_id": prefrontal_core::MODULE_ID,
        "capabilities":{"provides":["call-modes/v1", codemode_head::CAPABILITY]},
        "roles":[{"role":"tool_provider","tools":core_program_tools}]
    }));
    let service = service_entries(&modules);
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        ProviderPort {
            media_selection: true,
            fixture_catalogs: answers,
            ..Default::default()
        },
        "test",
    );
    let root = runtime.data_dir().unwrap();
    crate::fetch_plan::production::add_cerebellum_head_tools(
        &preflighter,
        &mut spec,
        &service,
        root,
        &["browser_use".into(), "computer_use".into()],
    )
    .await;
    crate::fetch_plan::production::add_plexus_head_tools(
        &preflighter,
        &mut spec,
        &service,
        root,
        &["web_search".into(), "code_search".into()],
    )
    .await;
    runtime
        .configure_head_plan_from(&input, &mut spec, &preflighter, &service, root)
        .await
        .unwrap();
    let plan = build_plan(&spec).unwrap();
    let tools: Vec<_> = plan.tool_names.iter().map(String::as_str).collect();
    let model = TextModel {
        provider: model.provider,
        id: model.id,
        variant: model.variant,
    };
    let mut context = dispatch_context(head_persona_context_inputs(
        "swe-head",
        &model,
        &tools,
        None,
        None,
        ScopeHarness::OpenCode2,
    ));
    context["agent"]["agent_id"] = json!(agent);
    context["agent"]["name"] = json!(runtime.store.get_agent_row(agent).unwrap().unwrap().name);
    let params = json!({
        "context_version": prefrontal_base::persona::context::v2::PERSONA_CONTEXT_V2,
        "kind":"agent", "target":{"kind":"agent","role":"swe-head","agent_id":agent},
        "context": context, "correlation":{"invocation_id":"swe-head-catalog-parity"},
    });
    let material = prefrontal_base::persona::ops::render_candidate_head_material(
        &params,
        &runtime.store,
        None,
        HeadPersonaAgent {
            role: AgentRole::Head,
            workspace_name: None,
            purpose: None,
            supervisor_name: None,
        },
        input.guard.persona.as_ref().unwrap(),
        Some(&input.saved_options),
    )
    .unwrap();
    let mut text = material["bytes_utf8"].as_str().unwrap().to_owned();
    let selection = HeadSelection::from_plan(&plan.value).unwrap();
    if let Some(selection) = &selection {
        selection.append_pins(&mut text);
    }
    let programs = codemode_scope::catalog_with_head_plan(
        &modules,
        selection.as_ref(),
        Some(&plan.value),
        &prefrontal_core_store::runner_head_typed::PlanRoutes::Protected(None),
    )
    .unwrap();
    (text, plan, programs)
}

#[tokio::test]
async fn saving_catalog_swe_head_defaults_keeps_media_searchable() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let capture = || {
        runtime
            .capture_head_plan_input(&agent, root)
            .unwrap()
            .unwrap()
    };
    let consumer = publish_catalog(&runtime, root, &published_pins(root)).await;
    let installed = consumer.installed_packages();
    assert!(
        installed
            .persona_pin(HEAD)
            .and_then(|pin| pin.incarnation.as_ref())
            .is_some(),
        "fixture must serve an incarnated pin: {:?}",
        consumer.install_publications().borrow(),
    );
    let (client, _) = rollout::basal(&runtime, &agent, false);
    runtime.rollout_swe_head_catalog(&consumer, &client).await;
    let (row, options) = runtime
        .store
        .agent_configuration_with_options(&agent)
        .unwrap();
    let row = row.unwrap();
    assert_eq!(row.persona_id, HEAD);
    assert_eq!(row.updated_by, ConfigurationActor::System);
    assert!(row.items.is_empty() && options.is_empty());
    let (_, untouched, programs) = compose(&runtime, &agent, capture()).await;
    let defaults = HeadSelection::from_plan(&untouched.value).unwrap().unwrap();
    let searchable = defaults
        .capabilities
        .get(MEDIA)
        .expect("catalog media before first save");
    assert_eq!(searchable.delivery, ConfigurationDelivery::Search);
    assert_eq!(searchable.provider.as_deref(), Some(MEDIA_PROVIDER));
    for name in MEDIA_TOOLS {
        assert!(searchable.tools.contains(name), "missing guide tool {name}");
        assert!(programs
            .iter()
            .any(|route| route.tool == name && route.module == MEDIA_PROVIDER));
        assert!(!untouched.tool_names.iter().any(|tool| tool == name));
    }
    assert!(programs.iter().any(|route| route.tool == "board"));
    runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &agent,
            persona_id: HEAD,
            persona_incarnation: row.persona_incarnation.as_deref(),
            expected_revision: row.revision,
            updated_at_ms: row.updated_at_ms + 1,
            updated_by: ConfigurationActor::Person,
            request_key: "save-catalog-defaults",
            changes: &[],
        })
        .unwrap();
    let (_, saved, saved_programs) = compose(&runtime, &agent, capture()).await;
    let selection = HeadSelection::from_plan(&saved.value).unwrap().unwrap();
    let media = &selection.capabilities[MEDIA];
    assert_eq!(media.delivery, ConfigurationDelivery::Search);
    assert_eq!(
        media.tools,
        MEDIA_TOOLS.into_iter().map(str::to_owned).collect()
    );
    assert!(saved_programs.iter().any(|route| route.tool == "board"));
}

/// A built-in SWE head held on this computer, with no saved configuration.
fn unsaved_builtin_head(runtime: &ManagerRuntime) -> String {
    unsaved_builtin_head_at(runtime, 1)
}

fn unsaved_builtin_head_at(runtime: &ManagerRuntime, created_at_ms: i64) -> String {
    let agent = crate::runner_head_runtime::persona_option_test_head_at(runtime, created_at_ms);
    runtime
        .store
        .set_agent_persona_ref(&agent, Some("swe-head"), 2)
        .unwrap();
    runtime.store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms) VALUES (?1,'held_here',1,1)",
        [&agent],
    )).unwrap();
    agent
}
