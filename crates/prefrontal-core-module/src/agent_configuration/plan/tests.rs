use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};

use cortexkit_role_tool_provider::{catalog::CatalogTool, CallMode};
use prefrontal_base::fetch_plan::{
    plan::ComposedTool,
    preflight::{ManifestCache, PreflightError},
};
use prefrontal_core_store::agent_configuration::{AgentConfigurationItem, ConfigurationItemKind};

use super::*;
use crate::agent_configuration::{
    inventory::add_catalogue,
    tests::{
        media_catalog, media_tools, IMAGE_GENERATE, IMAGE_TOOLS, MEDIA, MEDIA_PROVIDER, MEDIA_TOOLS,
    },
    PersonaLists,
};

mod ability;
mod model_tools;
mod private_authoring;
mod private_dependencies;
mod skill_pins;
mod swe_head_catalog;
mod tools;

#[tokio::test]
async fn no_persona_reference_requires_the_installed_default() {
    use crate::persona_selection_test_support::{default_persona_pin, publish_catalog};
    use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;

    let runtime = crate::manager_runtime::tests::runtime();
    let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
    let root = runtime.data_dir().unwrap();
    let missing = runtime.capture_head_plan_input(&agent, root).err().unwrap();
    assert_eq!(missing.code, "persona_not_ready");
    let refused = runtime
        .agent_set_persona(json!({"agent_id":agent,"persona":null}), Some("operator"))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "persona_not_ready");
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    publish_catalog(&runtime, root, &[default_persona_pin(root)]).await;
    let input = runtime
        .capture_head_plan_input(&agent, root)
        .unwrap()
        .unwrap();
    assert_eq!(input.guard.signature.persona, DEFAULT_HEAD_PERSONA);
    let revision = input.guard.persona.unwrap();
    assert_eq!(revision.role, "cortexkit.persona-swe-head");
    assert!(runtime
        .store
        .active_persona_revision(&format!("agent:{agent}"))
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_stored_legacy_head_reference_uses_the_installed_catalog_plan() {
    use crate::persona_selection_test_support::{default_persona_pin, publish_catalog};
    use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;

    let runtime = crate::manager_runtime::tests::runtime();
    let agent = crate::runner_head_runtime::persona_option_test_head(&runtime);
    let root = runtime.data_dir().unwrap();
    publish_catalog(&runtime, root, &[default_persona_pin(root)]).await;
    for reference in ["alfonso", "alfonso-say", "swe-head"] {
        runtime
            .store
            .set_agent_persona_ref(&agent, Some(reference), 2)
            .unwrap();
        let input = runtime
            .capture_head_plan_input(&agent, root)
            .unwrap()
            .unwrap();
        assert_eq!(input.guard.inputs.persona_ref.as_deref(), Some(reference));
        assert_eq!(input.guard.signature.persona, DEFAULT_HEAD_PERSONA);
        assert_eq!(
            input.guard.persona.unwrap().role,
            "cortexkit.persona-swe-head"
        );
    }
}

const BROWSER_GROUP: &str = "browser.use/v1";
const BROWSER_ALIAS: &str = "cerebellum:browser.use/v1";
const BROWSER_PROVIDER: &str = "browser-fixture";
/// A provider whose `role.describe` accepts `params.tools_missing: "omit"`.
const OMITTING_PROVIDER: &str = "omitting";

#[derive(Default)]
struct ProviderPort {
    requests: Arc<Mutex<Vec<(String, Value)>>>,
    media_selection: bool,
    fixture_catalogs: BTreeMap<String, Value>,
}

impl PreflightPort for ProviderPort {
    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            let mut capabilities = match module {
                "legacy" | "plexus" => vec![],
                MEDIA_PROVIDER => vec!["tool-views/v1", "image-generate/v1"],
                _ => vec![CATALOG_TOOLS, CATALOG_DIRECT],
            };
            if module == MEDIA_PROVIDER && self.media_selection {
                capabilities.extend([CATALOG_TOOLS, CATALOG_DIRECT]);
            }
            if module == OMITTING_PROVIDER {
                capabilities.push(cortexkit_role_tool_provider::CATALOG_TOOLS_OMIT);
            }
            Ok(
                json!({"implementation_version":"test","majors":[{"version":"tool-provider/v1","stability":"alpha","ops":["role.describe","tool.catalog"]}],"capabilities":capabilities}),
            )
        })
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            let params = request["params"].as_object().unwrap();
            // Only a provider that advertises the omit capability may see
            // `tools_missing`; any other provider would refuse the whole
            // request. The advertising one gets it beside every `tools` list.
            assert_eq!(
                params.contains_key("tools_missing"),
                module == OMITTING_PROVIDER && params.contains_key("tools"),
                "{module}: {request}"
            );
            self.requests
                .lock()
                .unwrap()
                .push((module.into(), request.clone()));
            if let Some(answer) = self.fixture_catalogs.get(module) {
                let mut answer = answer.clone();
                answer["tools"].as_array_mut().unwrap().retain(|tool| {
                    ["tools", "direct"].into_iter().all(|key| {
                        params
                            .get(key)
                            .is_none_or(|names| names.as_array().unwrap().contains(&tool["name"]))
                    })
                });
                return Ok(answer);
            }
            let tools = tools(module);
            let direct = if module == "plexus" {
                assert!(!params.contains_key("direct"));
                json!(catalog::select_tools(params, &tools).unwrap())
            } else if module != MEDIA_PROVIDER || self.media_selection {
                // `select_tools_omitting` behaves exactly as `select_tools`
                // for a request without `tools_missing`.
                let selection = catalog::select_tools_omitting(params, &tools).unwrap();
                let direct = catalog::select_direct(params, &selection.tools).unwrap();
                if let Some(omitted) = selection.omitted {
                    return Ok(json!({"tools":direct, "omitted":omitted}));
                }
                json!(direct)
            } else {
                json!(tools)
            };
            if module == MEDIA_PROVIDER {
                return Ok(media_catalog(direct));
            }
            Ok(json!({"tools":direct}))
        })
    }
}

fn tools(module: &str) -> Vec<CatalogTool> {
    if module == MEDIA_PROVIDER {
        return media_tools();
    }
    let pairs: &[(&str, &str, bool)] = match module {
        "magic-context" => &[
            ("ctx_note", "magic-context:notes/v1", true),
            ("ctx_search", "magic-context:history/v1", true),
            ("ctx_expand", "magic-context:history/v1", true),
        ],
        "legacy" => &[("legacy_tool", "legacy:tools/v1", true)],
        "aft" => &[("read", "code.read/v1", true)],
        "basal" => &[("flow", "flow/v1", true)],
        "plexus" => &[
            ("web_search", "web.search/v1", true),
            ("code_search", "code.search.public/v1", true),
        ],
        "cerebellum" => &[
            ("browser_use", BROWSER_GROUP, true),
            ("computer_use", "computer.use/v1", true),
            ("ability_use", "cerebellum:ability.use/v1", true),
        ],
        BROWSER_PROVIDER => &[("browser_use", BROWSER_GROUP, true)],
        _ => &[
            ("read", "code.read/v1", true),
            ("outline", "code.read/v1", true),
            ("browser_use", "browser.use/v1", true),
            ("search", "code.search/v1", true),
            ("shell", "shell.exec/v1", false),
        ],
    };
    pairs
        .iter()
        .map(|(name, tag, codemode)| {
            let schema = json!({"type":"object"});
            let mut capabilities = vec![(*tag).into()];
            if module == BROWSER_PROVIDER {
                capabilities.push(BROWSER_ALIAS.into());
            }
            let tool = CatalogTool::new(*name, catalog::schema_digest(&schema).unwrap(), 1, schema)
                .with_capabilities(capabilities);
            if *codemode {
                tool.with_modes(vec![CallMode::Classic, CallMode::Codemode])
            } else {
                tool
            }
        })
        .collect()
}

fn provider(module: &str, negotiated: bool) -> Provider {
    Provider {
        item: PlanItem::new(module, "head", json!({})),
        manifest: manifest_from_answer(module, &json!({"tools": tools(module)})).unwrap(),
        tools_param: negotiated,
        direct_param: negotiated,
        omit_param: negotiated && module == OMITTING_PROVIDER,
        retained: false,
    }
}

fn choice(
    tag: &str,
    checked: bool,
    delivery: ConfigurationDelivery,
    module: &str,
    unticked: &[&str],
) -> AgentConfigurationItem {
    AgentConfigurationItem {
        kind: ConfigurationItemKind::Capability,
        item_id: tag.into(),
        incarnation: None,
        checked,
        delivery: Some(delivery),
        served_by: Some(module.into()),
        unticked_tools: Some(unticked.iter().map(|name| (*name).into()).collect()),
        settings: None,
    }
}

#[tokio::test]
async fn direct_browser_pin_keeps_cerebellum_and_the_knowhow_pointer() {
    use prefrontal_base::fetch_plan::head_selection::capability_text;

    let tag = "browser.use/v1";
    let module = "cerebellum";
    let item = PlanItem::new(module, "head", json!({}));
    let manifest = manifest_from_answer(
        module,
        &json!({"tools":[{
            "name":"browser_use",
            "capabilities":[tag,"cerebellum:browser.use/v1"],
            "input_schema":{"type":"object"}
        }], "capability_guides":{(tag):{
            "title":"Cerebellum browser",
            "guide":"Full browser guide belongs in knowhow."
        }}}),
    )
    .unwrap();
    let mut spec = PlanSpec::default();
    let title = capability_text(tag, manifest.capability_guides.get(tag))
        .0
        .to_owned();
    spec.tool_items.push(ToolItem {
        item: item.clone(),
        tools: manifest.tools.clone(),
    });
    spec.system_text_items
        .push(PlanItem::new(prefrontal_core::MODULE_ID, "head", json!({})));
    let providers = BTreeMap::from([(
        module.into(),
        Provider {
            item,
            manifest,
            tools_param: false,
            direct_param: false,
            omit_param: false,
            retained: false,
        },
    )]);
    let mut selection = HeadSelection::default();
    selection.capabilities.insert(
        tag.into(),
        SelectedCapability {
            provider: Some(module.into()),
            delivery: ConfigurationDelivery::Pinned,
            state: CapabilityState::Served,
            tools: BTreeSet::from(["browser_use".into()]),
            title: Some(title),
        },
    );
    let port = ProviderPort::default();
    let calls = port.requests.clone();
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
    apply_selection(
        &mut spec,
        &preflighter,
        Path::new("/"),
        providers,
        &BTreeSet::from([tag]),
        &mut selection,
        false,
    )
    .await
    .unwrap();
    assert!(
        calls.lock().unwrap().is_empty(),
        "the pin uses the direct owner's catalog already in the plan"
    );
    let applied = HeadSelection::parse(spec.system_text_items[0].params.get(PARAM))
        .unwrap()
        .unwrap();
    assert_eq!(applied.capabilities[tag].provider.as_deref(), Some(module));
    assert_eq!(spec.tool_items[0].item.provider, module);
    let mut text = "Persona text.\n".to_owned();
    applied.append_pins(&mut text);
    assert_eq!(text, "Persona text.\n- Browser Use: read knowhow(id=\"tool-browser-use-v1\") before using it, then call its tools from a codemode program.\n");
}

#[tokio::test]
async fn agent_configuration_head_plan_fetches_only_selected_direct_tools() {
    use ConfigurationDelivery::{Direct, Pinned, Search};

    let lists = PersonaLists::default();
    let modules = ["modern", "legacy", "magic-context"]
        .map(|module| json!({"module_id":module,"capabilities":{"provides":["tool-provider/v1"]}}));
    let mut spec = PlanSpec::default();
    for module in ["modern", "legacy", "magic-context"] {
        let provider = provider(module, false);
        spec.tool_items.push(ToolItem {
            item: provider.item,
            tools: provider.manifest.tools,
        });
    }
    let port = ProviderPort::default();
    let requests = port.requests.clone();
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
    let providers = provider_catalogs(&spec, &preflighter, &modules, Path::new("/"), None).await;
    assert_eq!(providers.len(), 3);
    let mut inventory = Inventory::default();
    for (module, provider) in &providers {
        add_catalogue(
            &mut inventory,
            module,
            &provider.manifest,
            State::Served,
            provider.direct_param,
        );
    }
    inventory
        .skills
        .insert("example-skill".into(), Some("Example skill".into()));
    assert_eq!(
        providers["legacy"]
            .request(
                &BTreeSet::from(["legacy_tool".into()]),
                &BTreeSet::from(["legacy_tool".into()])
            )
            .unwrap(),
        providers["legacy"].item
    );
    let stored = [
        choice("code.read/v1", true, Direct, "modern", &["outline"]),
        choice("browser.use/v1", true, Pinned, "modern", &[]),
        choice("code.search/v1", true, Search, "modern", &[]),
        choice(
            "magic-context:notes/v1",
            false,
            Pinned,
            "magic-context",
            &["ctx_note"],
        ),
        AgentConfigurationItem {
            kind: ConfigurationItemKind::Skill,
            item_id: "example-skill".into(),
            incarnation: None,
            checked: true,
            delivery: Some(Pinned),
            served_by: None,
            unticked_tools: None,
            settings: None,
        },
    ];
    for tag in ["shell.exec/v1", "legacy:tools/v1"] {
        let change: crate::agent_configuration::RequestedChange = serde_json::from_value(
            json!({"kind":"capability","id":tag,"checked":true,"delivery":"pinned"}),
        )
        .unwrap();
        let refusal = inventory.validate(&lists, &[], &[change]).unwrap_err();
        assert_eq!(refusal.code, "delivery_not_allowed");
    }
    let shown = inventory.read(&lists, &stored);
    let notes = shown["other"]["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["tag"] == "magic-context:notes/v1")
        .unwrap();
    assert_eq!(notes["locked"], true);
    assert_eq!(notes["locked_reason"], "magic_context_system_text");
    assert_eq!(notes["delivery"], "direct");
    assert_eq!(notes["tools"][0]["unticked"], false);

    let mut selection = inventory.head_selection(&lists, &stored).unwrap();
    apply_selection(
        &mut spec,
        &preflighter,
        Path::new("/"),
        providers,
        &configured_capabilities(&lists, &stored),
        &mut selection,
        false,
    )
    .await
    .unwrap();
    let plan = prefrontal_base::fetch_plan::plan::build_plan(&spec).unwrap();
    assert_eq!(
        plan.tool_names,
        [
            "ctx_expand",
            "ctx_note",
            "ctx_search",
            "legacy_tool",
            "read"
        ]
    );
    assert_eq!(
        selection.render_capabilities()["browser.use/v1"],
        json!({"state":"served","delivery":"pinned","tools":["browser_use"]})
    );
    let requests = requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|(module, _)| module == "legacy")
            .map(|(_, request)| request.clone())
            .collect::<Vec<_>>(),
        [json!({"preset":"head","params":{}})]
    );
    let (_, modern) = requests
        .iter()
        .rfind(|(module, _)| module == "modern")
        .unwrap();
    assert_eq!(
        modern,
        &json!({"preset":"head","params":{"tools":["browser_use","read","search"],"direct":["read"]}})
    );
    assert!(selection.contains_tool("modern", "read"));
    assert!(selection.contains_tool("modern", "browser_use"));
    assert!(selection.contains_tool("modern", "search"));
    assert!(!selection.contains_tool("modern", "outline"));
    for deferred in ["browser_use", "search"] {
        assert_eq!(plan.tool_definitions[deferred]["module"], "modern");
        assert_eq!(
            tool_definitions::input_schema(&plan.tool_definitions[deferred]),
            Some(&json!({"type":"object"}))
        );
    }
    assert!(!plan.tool_definitions.contains_key("outline"));
    let mut text = "Persona text.\n".to_owned();
    selection.append_pins(&mut text);
    assert!(
        text.contains("- Browser Use: read knowhow(id=\"tool-browser-use-v1\") before using it,")
    );
    assert!(text.contains(
        "- Example skill: read knowhow(id=\"example-skill\") when the task calls for it."
    ));
    assert!(!text.contains("tool-code-search-v1"));
    assert!(spec
        .tool_items
        .iter()
        .any(|item| item.item.provider == "legacy"
            && item.item.params.is_empty()
            && item.tools == [ComposedTool::new("legacy_tool", &["legacy:tools/v1"])]));
}

#[tokio::test]
async fn agent_configuration_head_plan_resolves_mandatory_capability_after_provider_rename() {
    use prefrontal_base::persona::manifest::{CapabilityDelivery, PersonaCapability, PersonaNeed};

    let tag = "browser.use/v1";
    let lists = PersonaLists {
        capabilities: vec![PersonaCapability {
            capability: tag.into(),
            need: PersonaNeed::Mandatory,
            default_delivery: CapabilityDelivery::Direct,
        }],
        ..Default::default()
    };
    for module in ["persona-provider", "renamed-persona-provider"] {
        let modules =
            [json!({"module_id":module,"capabilities":{"provides":["tool-provider/v1"]}})];
        let mut spec = PlanSpec::default();
        let port = ProviderPort::default();
        let requests = port.requests.clone();
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
        let root = Path::new("/");
        let providers = provider_catalogs(&spec, &preflighter, &modules, root, None).await;
        let provider = &providers[module];
        let mut inventory = Inventory::default();
        add_catalogue(
            &mut inventory,
            module,
            &provider.manifest,
            State::Served,
            provider.direct_param,
        );
        let mut selection = inventory.head_selection(&lists, &[]).unwrap();
        apply_selection(
            &mut spec,
            &preflighter,
            root,
            providers,
            &configured_capabilities(&lists, &[]),
            &mut selection,
            false,
        )
        .await
        .unwrap();

        let item = &spec.tool_items[0];
        assert_eq!(spec.tool_items.len(), 1);
        assert_eq!(item.item.provider, module);
        assert_eq!(item.tools, [ComposedTool::new("browser_use", &[tag])]);
        let requests = requests.lock().unwrap();
        let (target, request) = requests.last().unwrap();
        assert_eq!(target, module);
        assert_eq!(
            request["params"],
            json!({"tools":["browser_use"],"direct":["browser_use"]})
        );
    }
}

/// A saved selection can name a tool the provider has since renamed or
/// removed. A provider that accepts `tools_missing: "omit"` is asked to leave
/// that name out, and the plan keeps the tools it still serves.
#[tokio::test]
async fn agent_configuration_head_plan_keeps_served_tools_when_a_saved_name_is_omitted() {
    let tag = "code.read/v1";
    let lists = PersonaLists::default();
    let modules = [OMITTING_PROVIDER, "modern"]
        .map(|module| json!({"module_id":module,"capabilities":{"provides":["tool-provider/v1"]}}));
    let mut spec = PlanSpec::default();
    let port = ProviderPort::default();
    let requests = port.requests.clone();
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
    let root = Path::new("/");
    let providers = provider_catalogs(&spec, &preflighter, &modules, root, None).await;
    assert!(providers[OMITTING_PROVIDER].omit_param);
    assert!(!providers["modern"].omit_param);
    let mut inventory = Inventory::default();
    for (module, provider) in &providers {
        add_catalogue(
            &mut inventory,
            module,
            &provider.manifest,
            State::Served,
            provider.direct_param,
        );
    }
    let stored = [
        choice(
            tag,
            true,
            ConfigurationDelivery::Direct,
            OMITTING_PROVIDER,
            &[],
        ),
        choice(
            "code.search/v1",
            true,
            ConfigurationDelivery::Direct,
            "modern",
            &[],
        ),
    ];
    let mut selection = inventory.head_selection(&lists, &stored).unwrap();
    // The selection was saved while the provider still served this name.
    selection
        .capabilities
        .get_mut(tag)
        .unwrap()
        .tools
        .insert("retired_read".into());
    apply_selection(
        &mut spec,
        &preflighter,
        root,
        providers,
        &configured_capabilities(&lists, &stored),
        &mut selection,
        false,
    )
    .await
    .unwrap();

    let item = spec
        .tool_items
        .iter()
        .find(|item| item.item.provider == OMITTING_PROVIDER)
        .unwrap();
    assert_eq!(
        Value::Object(item.item.params.clone()),
        json!({
            "tools":["outline","read","retired_read"],
            "tools_missing":"omit",
            "direct":["outline","read","retired_read"]
        })
    );
    assert_eq!(
        item.tools,
        [
            ComposedTool::new("read", &[tag]),
            ComposedTool::new("outline", &[tag]),
        ]
    );
    let plan = prefrontal_base::fetch_plan::plan::build_plan(&spec).unwrap();
    assert!(!plan.tool_names.iter().any(|name| name == "retired_read"));
    let requests = requests.lock().unwrap();
    let (_, last) = requests
        .iter()
        .rfind(|(module, _)| module == OMITTING_PROVIDER)
        .unwrap();
    assert_eq!(last["params"], Value::Object(item.item.params.clone()));
    // A provider without the capability gets exactly the request it got
    // before `tools_missing` existed.
    let (_, modern) = requests
        .iter()
        .rfind(|(module, _)| module == "modern")
        .unwrap();
    assert_eq!(
        modern["params"],
        json!({"tools":["search"],"direct":["search"]})
    );
}

fn default_head_spec() -> (PlanSpec, BTreeMap<String, Provider>) {
    let mut spec = PlanSpec::default();
    let mut providers = BTreeMap::new();
    for module in ["aft", "basal"] {
        let provider = provider(module, true);
        spec.tool_items.push(ToolItem {
            item: provider.item.clone(),
            tools: provider.manifest.tools.clone(),
        });
        spec.system_text_items.push(provider.item.clone());
        providers.insert(module.to_owned(), provider);
    }
    spec.system_text_items
        .push(PlanItem::new(prefrontal_core::MODULE_ID, "head", json!({})));
    (spec, providers)
}

async fn apply_saved_choices(
    spec: &mut PlanSpec,
    providers: BTreeMap<String, Provider>,
    stored: &[AgentConfigurationItem],
) {
    let lists = PersonaLists::default();
    let mut inventory = Inventory::default();
    for (module, provider) in &providers {
        add_catalogue(
            &mut inventory,
            module,
            &provider.manifest,
            State::Served,
            true,
        );
    }
    let mut selection = inventory.head_selection(&lists, stored).unwrap();
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        ProviderPort::default(),
        "test",
    );
    apply_selection(
        spec,
        &preflighter,
        Path::new("/"),
        providers,
        &configured_capabilities(&lists, stored),
        &mut selection,
        false,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn agent_configuration_head_plan_keeps_default_grants_after_catalog_skill_install() {
    use prefrontal_base::fetch_plan::plan::build_plan;

    let (mut spec, providers) = default_head_spec();
    let before = build_plan(&spec).unwrap();
    let stored = [AgentConfigurationItem {
        kind: ConfigurationItemKind::Skill,
        item_id: "@example/search-skill".into(),
        incarnation: None,
        checked: true,
        delivery: Some(ConfigurationDelivery::Search),
        served_by: None,
        unticked_tools: None,
        settings: None,
    }];
    apply_saved_choices(&mut spec, providers, &stored).await;
    assert_eq!(build_plan(&spec).unwrap().value, before.value);
}

#[tokio::test]
async fn agent_configuration_head_plan_drops_only_the_deselected_providers_text_and_tools() {
    use prefrontal_base::fetch_plan::plan::build_plan;

    let (mut spec, providers) = default_head_spec();
    let before = build_plan(&spec).unwrap();
    let stored = [choice(
        "code.read/v1",
        false,
        ConfigurationDelivery::Direct,
        "aft",
        &[],
    )];
    apply_saved_choices(&mut spec, providers, &stored).await;
    let after = build_plan(&spec).unwrap();
    assert_eq!(after.tool_names, ["flow"]);
    assert_eq!(
        after.value["tool_items"],
        json!([before.value["tool_items"][1]])
    );
    let text = after.value["system_text_items"].as_array().unwrap();
    assert!(text.iter().all(|item| item["provider"] != "aft"));
    assert!(text.contains(&before.value["system_text_items"][1]));
    assert!(text
        .iter()
        .any(|item| item["provider"] == prefrontal_core::MODULE_ID));
}

#[test]
fn agent_configuration_groups_use_shared_titles_and_provider_guides() {
    let mut inventory = Inventory::default();
    let manifest = manifest_from_answer("provider", &json!({
        "tools":[
            {"name":"read", "capabilities":["code.read/v1", "provider:read/v1", "tool.view/v1", "call.yield/v1"]},
            {"name":"extra", "capabilities":["provider:extra/v1", "tool.view/v1"]},
        ],
        "capability_guides": {
            "provider:extra/v1":{"title":"Extra", "summary":"Extra summary", "guide":"Extra guide"}
        }
    })).unwrap();
    let lists = PersonaLists::default();
    add_catalogue(&mut inventory, "provider", &manifest, State::Served, false);
    assert_eq!(
        inventory
            .capabilities
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["code.read/v1", "provider:extra/v1"]
    );
    let reply = inventory.read(&lists, &[]);
    let rows = reply["other"]["capabilities"].as_array().unwrap();
    assert_eq!(
        rows[0]["title"],
        cortexkit_role_tool_provider::capability::info("code.read/v1")
            .unwrap()
            .title
    );
    assert_eq!(
        rows[0]["summary"],
        cortexkit_role_tool_provider::capability::info("code.read/v1")
            .unwrap()
            .summary
    );
    assert_eq!(rows[1]["title"], "Extra");
    assert_eq!(rows[1]["summary"], "Extra summary");
}
