use super::*;
use prefrontal_base::fetch_plan::plan::build_plan;
use prefrontal_base::persona::manifest::{CapabilityDelivery, PersonaCapability, PersonaNeed};

fn input(runtime: &ManagerRuntime) -> HeadPlanInput {
    let capabilities = [
        (
            "browser.use/v1",
            PersonaNeed::Recommended,
            CapabilityDelivery::Pinned,
        ),
        (
            "computer.use/v1",
            PersonaNeed::Recommended,
            CapabilityDelivery::Pinned,
        ),
        (
            "web.search/v1",
            PersonaNeed::Recommended,
            CapabilityDelivery::Direct,
        ),
        (
            "code.search.public/v1",
            PersonaNeed::Recommended,
            CapabilityDelivery::Direct,
        ),
        (
            "colliculus:image.generate/v1",
            PersonaNeed::Optional,
            CapabilityDelivery::Direct,
        ),
        (
            "colliculus:media/v1",
            PersonaNeed::Optional,
            CapabilityDelivery::Direct,
        ),
        (
            "ability.use/v1",
            PersonaNeed::Recommended,
            CapabilityDelivery::Search,
        ),
    ]
    .into_iter()
    .map(|(capability, need, default_delivery)| PersonaCapability {
        capability: capability.into(),
        need,
        default_delivery,
    })
    .collect();
    HeadPlanInput {
        grandfathered_tools: false,
        resolved_skills: None,
        plan_pins: Default::default(),
        plugins_listed_at: None,
        configured: persona::Configured {
            persona: super::super::super::PersonaId {
                id: "local:persona-fixture".into(),
                version: Some("fixture".into()),
            },
            lists: super::super::super::PersonaLists {
                capabilities,
                ..Default::default()
            },
            source: persona::Source::Local,
        },
        protected_head_tools: false,
        saved: None,
        installed: runtime.installed_packages(),
        saved_options: Default::default(),
        guard: Guard {
            inputs: prefrontal_core_store::catalog_plan::Inputs {
                revision: None,
                persona_ref: None,
                local_digest: None,
                applied_revision: None,
            },
            projection: None,
            persona: None,
            signature: Signature::default(),
        },
    }
}

async fn media_plan(
    media_installed: bool,
    media_selection: bool,
    saved: Option<Vec<AgentConfigurationItem>>,
) -> (prefrontal_base::fetch_plan::plan::FetchPlan, Vec<Value>) {
    let runtime = crate::manager_runtime::tests::runtime();
    let mut input = input(&runtime);
    input.saved = saved.map(|items| AgentConfiguration {
        persona_id: input.configured.persona.id.clone(),
        persona_incarnation: None,
        autonomy_level: None,
        autonomy_only: false,
        revision: 1,
        updated_at_ms: 0,
        updated_by: prefrontal_core_store::agent_configuration::ConfigurationActor::Person,
        tools_chosen: None,
        items,
    });
    let (mut spec, _) = default_head_spec();
    let modules: Vec<_> = ["aft", "basal"]
        .into_iter()
        .chain(media_installed.then_some(MEDIA_PROVIDER))
        .map(|module| json!({"module_id":module,"capabilities":{"provides":["tool-provider/v1"]}}))
        .collect();
    let port = ProviderPort {
        media_selection,
        ..Default::default()
    };
    let requests = port.requests.clone();
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
    runtime
        .configure_head_plan_from(
            &input,
            &mut spec,
            &preflighter,
            &modules,
            runtime.data_dir().unwrap(),
        )
        .await
        .unwrap();
    let requests = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, _)| module == MEDIA_PROVIDER)
        .map(|(_, request)| request.clone())
        .collect();
    (build_plan(&spec).unwrap(), requests)
}

#[tokio::test]
async fn configured_media_plan_requests_only_the_checked_group_at_its_delivery() {
    use ConfigurationDelivery::{Direct, Pinned, Search};

    for (tag, expected, delivery) in [
        (IMAGE_GENERATE, &IMAGE_TOOLS[..], Direct),
        (IMAGE_GENERATE, &IMAGE_TOOLS[..], Pinned),
        (IMAGE_GENERATE, &IMAGE_TOOLS[..], Search),
        (MEDIA, &MEDIA_TOOLS[..], Search),
    ] {
        let rows = if tag == MEDIA {
            vec![
                choice(IMAGE_GENERATE, false, Search, MEDIA_PROVIDER, &[]),
                choice(MEDIA, true, delivery, MEDIA_PROVIDER, &[]),
            ]
        } else {
            vec![choice(IMAGE_GENERATE, true, delivery, MEDIA_PROVIDER, &[])]
        };
        let (plan, requests) = media_plan(true, true, Some(rows)).await;
        let tools: BTreeSet<_> = expected.iter().copied().collect();
        let direct = if delivery == Direct {
            json!(tools)
        } else {
            json!([])
        };
        let params = json!({"tools":tools,"direct":direct});
        assert_eq!(requests, [json!({"params":{}}), json!({"params":params})]);
        let media = plan.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == MEDIA_PROVIDER)
            .expect("a checked capability adds its provider to the plan");
        assert_eq!(media["params"], params);
        for name in MEDIA_TOOLS {
            let selected = tools.contains(name);
            assert_eq!(
                plan.tool_names.iter().any(|tool| tool == name),
                selected && delivery == Direct
            );
            if selected {
                assert_eq!(plan.tool_definitions[name]["module"], MEDIA_PROVIDER);
                assert_eq!(
                    plan.tool_definitions[name]["modes"],
                    json!(["classic", "codemode"])
                );
            } else {
                assert!(
                    !plan.tool_definitions.contains_key(name),
                    "unexpected definition for {name}"
                );
            }
        }
        let selection = HeadSelection::from_plan(&plan.value).unwrap().unwrap();
        assert_eq!(
            selection.capabilities[tag]
                .tools
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            tools
        );
        assert_eq!(selection.capabilities[tag].delivery, delivery);
        let mut pins = String::new();
        selection.append_pins(&mut pins);
        assert_eq!(
            pins.contains("knowhow(id=\"tool-colliculus-image-generate-v1\")"),
            delivery == Pinned
        );
    }
}

#[tokio::test]
async fn configured_media_plan_uses_the_most_visible_delivery_per_shared_tool() {
    use ConfigurationDelivery::{Direct, Pinned, Search};

    let all = BTreeSet::from(MEDIA_TOOLS);
    let image = BTreeSet::from(IMAGE_TOOLS);
    let media_only: BTreeSet<_> = all.difference(&image).copied().collect();
    let none = BTreeSet::new();
    for (image_delivery, media_delivery, image_wins, direct) in [
        (Direct, Pinned, true, &image),
        (Pinned, Direct, false, &all),
        (Search, Pinned, false, &none),
        (Pinned, Search, true, &none),
        (Pinned, Pinned, true, &none),
    ] {
        let rows = vec![
            choice(IMAGE_GENERATE, true, image_delivery, MEDIA_PROVIDER, &[]),
            choice(MEDIA, true, media_delivery, MEDIA_PROVIDER, &[]),
        ];
        let (plan, requests) = media_plan(true, true, Some(rows)).await;
        let selection = HeadSelection::from_plan(&plan.value).unwrap().unwrap();
        let owner_tools = |tag: &str| -> BTreeSet<&str> {
            selection
                .capabilities
                .get(tag)
                .into_iter()
                .flat_map(|row| row.tools.iter().map(String::as_str))
                .collect()
        };
        assert_eq!(
            &owner_tools(IMAGE_GENERATE),
            if image_wins { &image } else { &none }
        );
        assert_eq!(
            &owner_tools(MEDIA),
            if image_wins { &media_only } else { &all }
        );
        assert_eq!(
            requests.last().unwrap()["params"],
            json!({"tools":all,"direct":direct})
        );
        let definitions: BTreeSet<_> = plan
            .tool_definitions
            .iter()
            .filter_map(|(name, tool)| (tool["module"] == MEDIA_PROVIDER).then_some(name.as_str()))
            .collect();
        assert_eq!(definitions, all);
    }
}

#[tokio::test]
async fn configured_media_plan_is_byte_identical_without_a_checked_media_row() {
    let rows = vec![choice(
        IMAGE_GENERATE,
        false,
        ConfigurationDelivery::Pinned,
        MEDIA_PROVIDER,
        &[],
    )];
    for saved in [None, Some(rows)] {
        let (without, _) = media_plan(false, true, saved.clone()).await;
        let (with, requests) = media_plan(true, true, saved).await;
        assert_eq!(
            serde_json::to_vec(&with.value).unwrap(),
            serde_json::to_vec(&without.value).unwrap()
        );
        assert!(requests
            .iter()
            .all(|request| request["params"] == json!({})));
        assert!(!with.tool_definitions.contains_key("generate_image"));
    }
}

#[tokio::test]
async fn configured_media_plan_skips_a_provider_without_catalog_selection() {
    let rows = vec![choice(
        IMAGE_GENERATE,
        true,
        ConfigurationDelivery::Pinned,
        MEDIA_PROVIDER,
        &[],
    )];
    let (plan, requests) = media_plan(true, false, Some(rows)).await;
    assert!(plan.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["provider"] != MEDIA_PROVIDER));
    assert!(!plan.tool_definitions.contains_key("generate_image"));
    let selection = HeadSelection::from_plan(&plan.value).unwrap().unwrap();
    assert!(!selection.contains_tool(MEDIA_PROVIDER, "generate_image"));
    assert_eq!(requests, [json!({"params":{}})]);
}

#[tokio::test]
async fn broca_head_with_web_search_delivery_search_uses_the_program_path() {
    use crate::fetch_plan::plan::check_broca_head_forwarding;
    use crate::runner_head_tools::{admitted_plexus_head_search, PLEXUS_HEAD_PROVIDER, PRESET};
    use ConfigurationDelivery::Search;

    let runtime = crate::manager_runtime::tests::runtime();
    let mut input = input(&runtime);
    input.saved = Some(AgentConfiguration {
        persona_id: input.configured.persona.id.clone(),
        persona_incarnation: None,
        autonomy_level: None,
        autonomy_only: false,
        revision: 1,
        updated_at_ms: 0,
        updated_by: prefrontal_core_store::agent_configuration::ConfigurationActor::Person,
        tools_chosen: None,
        items: vec![choice(
            "plexus:web.search/v1",
            true,
            Search,
            PLEXUS_HEAD_PROVIDER,
            &[],
        )],
    });
    let mut spec = PlanSpec::default();
    spec.tool_items.push(ToolItem {
        item: PlanItem::new(
            prefrontal_core::MODULE_ID,
            PRESET,
            json!({"exclude":["web_search"]}),
        ),
        tools: Vec::new(),
    });
    spec.system_text_items
        .push(PlanItem::new(prefrontal_core::MODULE_ID, "head", json!({})));
    let preflighter = Preflighter::new(
        Arc::new(ManifestCache::new()),
        ProviderPort::default(),
        "test",
    );
    let modules = [
        json!({"module_id":PLEXUS_HEAD_PROVIDER,"capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}}),
    ];
    let root = runtime.data_dir().unwrap();
    let mut admitted = admitted_plexus_head_search(&[]);
    admitted.retain(|name| input.allows_runner_served_head_tool(name));
    crate::fetch_plan::production::add_plexus_head_tools(
        &preflighter,
        &mut spec,
        &modules,
        root,
        &admitted,
    )
    .await;
    runtime
        .configure_head_plan_from(&input, &mut spec, &preflighter, &modules, root)
        .await
        .unwrap();
    check_broca_head_forwarding(&spec).unwrap();
    let plan = build_plan(&spec).unwrap();
    assert!(!plan.tool_names.iter().any(|name| name == "web_search"));
    let selection = HeadSelection::from_plan(&plan.value).unwrap().unwrap();
    assert!(selection.contains_tool(PLEXUS_HEAD_PROVIDER, "web_search"));
    assert_eq!(selection.capabilities["web.search/v1"].delivery, Search);
    assert_eq!(
        plan.tool_definitions["web_search"]["module"],
        PLEXUS_HEAD_PROVIDER
    );
    assert_eq!(
        selection.providers[PLEXUS_HEAD_PROVIDER].params["tools"],
        json!(["code_search", "web_search"])
    );
}

#[tokio::test]
async fn runner_served_head_tools_follow_persona_and_saved_deliveries() {
    use ConfigurationDelivery::{Direct, Pinned, Search};

    let runtime = crate::manager_runtime::tests::runtime();
    let mut input = input(&runtime);
    let providers = ["cerebellum", "plexus"];
    let modules = providers.map(|module| {
        json!({"module_id":module,"capabilities":{"provides":["tool-provider/v1","call-modes/v1"]}})
    });
    for saved in [false, true] {
        input.saved = saved.then(|| AgentConfiguration {
            persona_id: input.configured.persona.id.clone(),
            persona_incarnation: None,
            autonomy_level: None,
            autonomy_only: false,
            revision: 1,
            updated_at_ms: 0,
            updated_by: prefrontal_core_store::agent_configuration::ConfigurationActor::Person,
            tools_chosen: None,
            items: vec![
                choice(BROWSER_ALIAS, true, Search, prefrontal_core::MODULE_ID, &[]),
                choice("computer.use/v1", true, Direct, "cerebellum", &[]),
                choice("web.search/v1", true, Pinned, "plexus", &[]),
                choice("code.search.public/v1", true, Direct, "plexus", &[]),
            ],
        });
        let mut spec = PlanSpec::default();
        spec.tool_items.push(ToolItem {
            item: PlanItem::new(
                prefrontal_core::MODULE_ID,
                crate::runner_head_tools::PRESET,
                json!({}),
            ),
            tools: Vec::new(),
        });
        spec.system_text_items
            .push(PlanItem::new(prefrontal_core::MODULE_ID, "head", json!({})));
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            ProviderPort::default(),
            "test",
        );
        let root = runtime.data_dir().unwrap();
        crate::fetch_plan::production::add_cerebellum_head_tools(
            &preflighter,
            &mut spec,
            &modules,
            root,
            &["browser_use".into(), "computer_use".into()],
        )
        .await;
        crate::fetch_plan::production::add_plexus_head_tools(
            &preflighter,
            &mut spec,
            &modules,
            root,
            &["web_search".into(), "code_search".into()],
        )
        .await;
        runtime
            .configure_head_plan_from(&input, &mut spec, &preflighter, &modules, root)
            .await
            .unwrap();
        let plan = build_plan(&spec).unwrap();
        assert!(
            !plan.tool_names.iter().any(|name| name == "browser_use"),
            "browser_use is never Direct in these plans"
        );
        assert_eq!(
            plan.tool_names.iter().any(|name| name == "computer_use"),
            saved
        );
        assert_eq!(
            plan.tool_names.iter().any(|name| name == "web_search"),
            !saved
        );
        assert!(plan.tool_names.iter().any(|name| name == "code_search"));
        let selection = HeadSelection::from_plan(&plan.value)
            .unwrap()
            .expect("the plan records deferred tools");
        let (tag, module, name) = if saved {
            ("web.search/v1", "plexus", "web_search")
        } else {
            (BROWSER_GROUP, "cerebellum", "browser_use")
        };
        assert_eq!(selection.capabilities[tag].delivery, Pinned);
        assert!(selection.contains_tool(module, name));
        assert_eq!(plan.tool_definitions[name]["module"], module);
        assert!(selection.providers.contains_key(module));
        let mut text = String::new();
        selection.append_pins(&mut text);
        assert_eq!(
            text.matches(&format!(
                "knowhow(id=\"tool-{}\")",
                tag.replace(['.', '/'], "-")
            ))
            .count(),
            1
        );
        if saved {
            assert_eq!(selection.capabilities[BROWSER_GROUP].delivery, Search);
            assert!(selection.contains_tool("cerebellum", "browser_use"));
            assert!(!text.contains("tool-browser-use-v1"));
            let plexus = spec
                .tool_items
                .iter()
                .find(|item| item.item.provider == "plexus")
                .unwrap();
            assert_eq!(plexus.item.params["tools"], json!(["code_search"]));
            assert!(plexus.item.params.get("direct").is_none());
            assert_eq!(
                selection.providers["plexus"].params["tools"],
                json!(["code_search", "web_search"])
            );
        } else {
            assert!(spec
                .tool_items
                .iter()
                .all(|item| item.item.provider != "cerebellum"));
            assert_eq!(
                selection.providers["cerebellum"].params["direct"],
                json!(["browser_use", "computer_use"])
            );
        }
    }
}

#[test]
fn saved_ability_use_choice_overrides_program_only_default() {
    use prefrontal_base::runner_head_tools::{
        ABILITY_CAPABILITY, ABILITY_USE, CEREBELLUM_HEAD_PROVIDER,
    };
    use ConfigurationDelivery::{Direct, Search};

    let runtime = crate::manager_runtime::tests::runtime();
    let mut input = input(&runtime);
    assert_eq!(input.ability_use_delivery(), Some(Search));

    input.saved = Some(AgentConfiguration {
        persona_id: input.configured.persona.id.clone(),
        persona_incarnation: None,
        autonomy_level: None,
        autonomy_only: false,
        revision: 1,
        updated_at_ms: 0,
        updated_by: prefrontal_core_store::agent_configuration::ConfigurationActor::Person,
        tools_chosen: None,
        items: vec![choice(
            ABILITY_CAPABILITY,
            true,
            Direct,
            CEREBELLUM_HEAD_PROVIDER,
            &[],
        )],
    });
    assert_eq!(input.ability_use_delivery(), Some(Direct));
    input.saved.as_mut().unwrap().items[0].unticked_tools = Some(vec![ABILITY_USE.into()]);
    assert_eq!(input.ability_use_delivery(), None);
}
