use super::*;
use futures_util::future::BoxFuture;
use prefrontal_base::fetch_plan::preflight::{ManifestCache, PreflightError};
use prefrontal_base::persona::manifest::{CapabilityDelivery, PersonaCapability, PersonaNeed};
use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::agent_configuration::tests::{
    media_catalog, media_tools, seed_head, IMAGE_GENERATE, IMAGE_TOOLS, MEDIA, MEDIA_PROVIDER,
    MEDIA_TOOLS,
};
use crate::manager_runtime::tests::runtime;

const AFT: &str =
    include_str!("../../../../../test-vectors/aft-catalog-tp2-batch24/head-gpt.catalog.json");
const PLEXUS: &str =
    include_str!("../../../../../test-vectors/live-presets-1124/plexus/head.reply.json");

#[test]
fn plexus_call_key_catalog_projects_configuration_rows_for_the_selected_tools() {
    let reply: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/plexus-tool-catalog-call-key-v1/tool-catalog-selection/head-tools.reply.json"
    )).unwrap();
    let manifest = manifest_from_answer("plexus", &reply).unwrap();
    let expected = [
        ("code.search.public/v1", "code_search"),
        ("web.search/v1", "web_search"),
    ];
    let lists = PersonaLists {
        capabilities: expected
            .iter()
            .map(|(tag, _)| PersonaCapability {
                capability: (*tag).into(),
                need: PersonaNeed::Recommended,
                default_delivery: CapabilityDelivery::Direct,
            })
            .collect(),
        ..Default::default()
    };
    let mut inventory = Inventory::default();
    add_catalogue(&mut inventory, "plexus", &manifest, State::Served, false);
    let page = inventory.read(&lists, &[]);
    let rows = page["capabilities"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for (tag, tool) in expected {
        let row = rows.iter().find(|row| row["tag"] == tag).unwrap();
        assert_eq!(row["tools"][0]["name"], tool);
    }
}

#[test]
fn configuration_inventory_lists_tools_only_under_their_groups() {
    let rows = [
        ("browser.use/v1", Some("browser_use")),
        ("cerebellum:browser.use/v1", None),
        ("computer.use/v1", Some("computer_use")),
        ("cerebellum:computer.use/v1", None),
        ("shell.exec/v1", Some("bash")),
        ("call.yield/v1", None),
        ("tool.view/v1", None),
        ("prefrontal:inbox/v1", Some("inbox")),
    ];
    let lists = PersonaLists {
        capabilities: rows
            .iter()
            .map(|(tag, _)| PersonaCapability {
                capability: (*tag).into(),
                need: PersonaNeed::Recommended,
                default_delivery: CapabilityDelivery::Direct,
            })
            .collect(),
        ..Default::default()
    };
    let module = prefrontal_core::MODULE_ID;
    let manifest = manifest_from_answer(module, &json!({"tools":[
        {"name":"browser_use","capabilities":["cerebellum:browser.use/v1","browser.use/v1","tool.view/v1"]},
        {"name":"computer_use","capabilities":["cerebellum:computer.use/v1","computer.use/v1","tool.view/v1"]},
        {"name":"bash","capabilities":["shell.exec/v1","call.yield/v1"]},
        {"name":"inbox","capabilities":["prefrontal:inbox/v1"]}
    ]})).unwrap();
    let mut inventory = Inventory::default();
    add_catalogue(&mut inventory, module, &manifest, State::Served, false);

    let page = inventory.read(&lists, &[]);
    let rows_by_tag = page["capabilities"].as_array().unwrap();
    for (tag, expected_tool) in rows {
        if matches!(
            tag,
            "cerebellum:browser.use/v1" | "cerebellum:computer.use/v1"
        ) {
            assert!(!rows_by_tag.iter().any(|row| row["tag"] == tag), "{tag}");
            continue;
        }
        let row = rows_by_tag.iter().find(|row| row["tag"] == tag).unwrap();
        let names: Vec<_> = row["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            expected_tool.into_iter().collect::<Vec<_>>(),
            "{tag}"
        );
    }
}

#[test]
fn configuration_projects_direct_head_tools_from_the_applied_plan_only() {
    let browser = json!({"name":"browser_use","capabilities":["browser.use/v1"]});
    let computer = json!({"name":"computer_use","capabilities":["computer.use/v1"]});
    let web = json!({"name":"web_search","capabilities":["web.search/v1"]});
    let code = json!({"name":"code_search","capabilities":["code.search.public/v1"]});
    let plan = json!({"composition":{"providers":[
        {"provider":"cerebellum","tools":[browser]},
        {"provider":"plexus","tools":[code]},
    ]}});
    let mut inventory = Inventory::default();
    for (module, tools) in [
        ("prefrontal", json!([browser, computer, web, code])),
        (
            "plexus",
            json!([web, {"name":"read","capabilities":["code.read/v1"]}]),
        ),
    ] {
        let manifest = manifest_from_answer(module, &json!({"tools":tools})).unwrap();
        add_catalogue(&mut inventory, module, &manifest, State::Served, false);
    }
    let mut choices = serde_json::from_value::<Vec<AgentConfigurationItem>>(json!([
        {"kind":"capability","item_id":"browser.use/v1","checked":true,"served_by":"prefrontal"}
    ]))
    .unwrap();
    project_applied_head_tools(&mut inventory, &plan, &mut choices, ToolInventory::Standard);

    let page = inventory.read(&PersonaLists::default(), &choices);
    let rows = page["other"]["capabilities"].as_array().unwrap();
    let tools: BTreeMap<_, _> = rows
        .iter()
        .flat_map(|row| {
            row["tools"].as_array().unwrap().iter().map(move |tool| {
                (
                    tool["name"].as_str().unwrap(),
                    row["served_by"].as_str().unwrap(),
                )
            })
        })
        .collect();
    assert_eq!(
        tools,
        BTreeMap::from([
            ("browser_use", "cerebellum"),
            ("code_search", "plexus"),
            ("read", "plexus"),
        ])
    );
}

#[test]
fn configuration_inventory_runner_served_deliveries_follow_catalog_modes() {
    let mut browser: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-fb45c179/served-browser_use.json"
    )).unwrap();
    let mut computer: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-fb45c179/served-computer_use.json"
    )).unwrap();
    browser["modes"] = json!(["classic", "codemode", "flow"]);
    computer["modes"] = json!(["classic"]);
    let mut inventory = Inventory::default();
    let mut providers = Vec::new();
    for (provider, catalog) in [
        ("cerebellum", json!({"tools":[browser, computer]})),
        ("plexus", serde_json::from_str(PLEXUS).unwrap()),
    ] {
        let manifest = manifest_from_answer(provider, &catalog).unwrap();
        add_catalogue(&mut inventory, provider, &manifest, State::Served, false);
        // Applied plans retain the admitted names and tags, not their modes.
        let tools: Vec<_> = manifest
            .tools
            .iter()
            .map(|tool| {
                let tags: Vec<_> = tool
                    .capabilities
                    .iter()
                    .filter(|tag| tag.as_str() != "browser.use/v1")
                    .collect();
                json!({"name": tool.name, "capabilities": tags})
            })
            .collect();
        providers.push(json!({"provider": provider, "tools": tools}));
    }
    let plan = json!({"composition":{"providers": providers}});
    let lists = PersonaLists::default();
    let advertised = inventory.read(&lists, &[]);
    record_applied_capabilities(&mut inventory, &plan, &lists);
    // Older plans kept only the provider tag for browser_use.
    assert!(
        inventory.applied_capabilities.as_ref().unwrap()["browser.use/v1"]["cerebellum"]
            .contains("browser_use")
    );
    project_applied_head_tools(&mut inventory, &plan, &mut [], ToolInventory::Standard);
    let applied = inventory.read(&lists, &[]);
    for (tag, tool, can_defer) in [
        ("browser.use/v1", "browser_use", true),
        ("computer.use/v1", "computer_use", false),
        ("code.search.public/v1", "code_search", true),
        ("web.search/v1", "web_search", true),
    ] {
        let deliveries = |page: &Value| {
            let row = page["other"]["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["tag"] == tag)
                .unwrap();
            assert_eq!(row["tools"][0]["name"], tool);
            row["deliveries"].clone()
        };
        let expected = if can_defer {
            json!(["direct", "pinned", "search"])
        } else {
            json!(["direct"])
        };
        assert_eq!(deliveries(&advertised), expected, "{tool}");
        assert_eq!(deliveries(&applied), expected, "{tool}");
    }

    let mut deferred = plan;
    deferred["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap()
        .retain(|tool| tool["name"] != "browser_use");
    deferred["system_text_items"] = json!([{"provider": prefrontal_core::MODULE_ID, "params":{
        "head_selection": {"version":1,"capabilities":{"browser.use/v1":{
            "delivery":"pinned","provider":"cerebellum","tools":["browser_use"]
        }}}
    }}]);
    let lists = PersonaLists {
        capabilities: vec![PersonaCapability {
            capability: "browser.use/v1".into(),
            need: PersonaNeed::Recommended,
            default_delivery: CapabilityDelivery::Pinned,
        }],
        embedded_capability_defaults: BTreeSet::from(["browser.use/v1".into()]),
        ..Default::default()
    };
    inventory.codemode = true;
    record_applied_capabilities(&mut inventory, &deferred, &lists);
    project_applied_head_tools(&mut inventory, &deferred, &mut [], ToolInventory::Standard);
    let page = inventory.read(&lists, &[]);
    let browser = &page["capabilities"][0];
    assert_eq!(browser["delivery"], "pinned");
    assert_eq!(browser["checked"], true);
    assert_eq!(browser["deliveries"], json!(["direct", "pinned", "search"]));
    assert_eq!(
        browser["tools"],
        json!([{"name":"browser_use","unticked":false}])
    );
}

#[test]
fn configuration_inventory_maps_legacy_plexus_choice_and_clears_it_on_common_edit() {
    use prefrontal_core_store::agent_configuration::{
        ApplyAgentConfiguration, ConfigurationActor, ConfigurationItemChange,
    };

    let reply: Value = serde_json::from_str(PLEXUS).unwrap();
    let manifest = manifest_from_answer("plexus", &reply).unwrap();
    let mut inventory = Inventory::default();
    add_catalogue(&mut inventory, "plexus", &manifest, State::Served, false);
    let lists = PersonaLists {
        capabilities: vec![PersonaCapability {
            capability: LEGACY_WEB_SEARCH.into(),
            need: PersonaNeed::Recommended,
            default_delivery: CapabilityDelivery::Direct,
        }],
        ..Default::default()
    };
    let runtime = runtime();
    let agent_id = seed_head(&runtime);
    let save = |revision, key: &str, changes: &[ConfigurationItemChange]| {
        runtime
            .store
            .apply_agent_configuration(ApplyAgentConfiguration {
                agent_id: &agent_id,
                persona_id: "swe-head",
                persona_incarnation: None,
                expected_revision: revision,
                updated_at_ms: 1,
                updated_by: ConfigurationActor::Person,
                request_key: key,
                changes,
            })
            .unwrap();
    };
    let saved: AgentConfigurationItem = serde_json::from_value(json!({
        "kind":"capability", "item_id":LEGACY_WEB_SEARCH, "served_by":"plexus",
        "checked":true, "delivery":"direct", "unticked_tools":["web_search"]
    }))
    .unwrap();
    save(
        0,
        "seed-old-choice",
        &[ConfigurationItemChange::Set(saved.clone())],
    );

    let mut choices = runtime
        .store
        .agent_configuration(&agent_id)
        .unwrap()
        .unwrap()
        .items;
    let legacy_plan = json!({"composition":{"providers":[{"provider":"plexus","tools":[
        {"name":"web_search","capabilities":[LEGACY_WEB_SEARCH]}
    ]}]}});
    project_applied_head_tools(
        &mut inventory,
        &legacy_plan,
        &mut choices,
        ToolInventory::Standard,
    );
    let page = inventory.read(&lists, &choices);
    let listed = page["capabilities"].as_array().unwrap();
    let other = page["other"]["capabilities"].as_array().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["tag"], WEB_SEARCH);
    assert_eq!(listed[0]["checked"], true);
    assert_eq!(
        listed[0]["tools"],
        json!([{"name":"web_search","unticked":true}])
    );
    assert!(other
        .iter()
        .all(|row| row["tag"] != LEGACY_WEB_SEARCH && row["tag"] != WEB_SEARCH));
    assert_eq!(
        runtime
            .store
            .agent_configuration(&agent_id)
            .unwrap()
            .unwrap()
            .items[0]
            .item_id,
        LEGACY_WEB_SEARCH
    );

    // Both rows could be saved by older clients. The explicit common choice
    // wins on the page, but until the next edit composition still honors both.
    let mut enabled = saved.clone();
    enabled.unticked_tools = None;
    let mut common = enabled.clone();
    common.item_id = WEB_SEARCH.into();
    common.checked = false;
    save(
        1,
        "seed-both-choices",
        &[
            ConfigurationItemChange::Set(enabled),
            ConfigurationItemChange::Set(common),
        ],
    );
    let stored = runtime
        .store
        .agent_configuration(&agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        inventory.read(&lists, &stored.items)["capabilities"][0]["checked"],
        false
    );
    let compose = |items: &[AgentConfigurationItem]| {
        let legacy = items.iter().map(|item| item.item_id.as_str()).collect();
        let mut composition = Inventory::default();
        add_catalogue_with_legacy_rows(
            &mut composition,
            "plexus",
            &manifest,
            State::Served,
            false,
            &legacy,
        );
        composition.head_selection(&lists, items).unwrap()
    };
    assert!(compose(&stored.items).contains_tool("plexus", "web_search"));

    let requested =
        serde_json::from_value(json!({"kind":"capability","id":WEB_SEARCH,"checked":false}))
            .unwrap();
    let changes = inventory
        .validate(&lists, &stored.items, &[requested])
        .unwrap();
    save(stored.revision, "turn-off-web-search", &changes);
    let edited = runtime
        .store
        .agent_configuration(&agent_id)
        .unwrap()
        .unwrap();
    assert_eq!(edited.items.len(), 1);
    assert_eq!(edited.items[0].item_id, WEB_SEARCH);
    assert!(!compose(&edited.items).contains_tool("plexus", "web_search"));
}

type CatalogCall = (&'static str, String, PathBuf, Value);

#[derive(Default)]
struct HeadCatalog {
    available: bool,
    recorded: BTreeMap<String, (Value, Value)>,
    preset_only: BTreeSet<String>,
    /// Modules whose catalog can't be asked for single tools.
    all_or_nothing: BTreeSet<String>,
    calls: Mutex<Vec<CatalogCall>>,
}

impl PreflightPort for HeadCatalog {
    fn describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
    ) -> BoxFuture<'a, Result<Value, PreflightError>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push((
                "role.describe",
                module.into(),
                root.to_owned(),
                Value::Null,
            ));
            let tool_capabilities: BTreeSet<String> = self
                .recorded
                .get(module)
                .into_iter()
                .flat_map(|(unfiltered, filtered)| [unfiltered, filtered])
                .flat_map(|answer| answer["tools"].as_array().into_iter().flatten())
                .flat_map(|tool| tool["capabilities"].as_array().into_iter().flatten())
                .filter_map(|tag| tag.as_str().map(str::to_owned))
                .collect();
            Ok(json!({"implementation_version":"test","majors":[{
                "version":"tool-provider/v1","stability":"alpha","ops":["role.describe","tool.catalog"]
            }],"capabilities":if self.all_or_nothing.contains(module) {
                json!([])
            } else {
                json!([CATALOG_TOOLS, CATALOG_DIRECT])
            },"tool_capabilities":tool_capabilities}))
        })
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
    ) -> BoxFuture<'a, Result<Value, PreflightError>> {
        Box::pin(async move {
            let selected = request["params"]["tools"].is_array();
            let preset_only = self.preset_only.contains(module) && request["preset"] == "head";
            let default = request.get("preset").is_none();
            self.calls.lock().unwrap().push((
                "tool.catalog",
                module.into(),
                root.to_owned(),
                request,
            ));
            if self.available {
                Ok(self.recorded.get(module).map_or_else(
                    || serde_json::from_str(AFT).unwrap(),
                    |(unfiltered, filtered)| {
                        if selected || preset_only {
                            filtered.clone()
                        } else if default && module == "basal" {
                            json!({"presets":["head", "worker"], "tools":[]})
                        } else {
                            unfiltered.clone()
                        }
                    },
                ))
            } else {
                Err(PreflightError::Refused {
                    module: module.to_owned(),
                    code: "fixture_unavailable".into(),
                    message: "The provider is unavailable".into(),
                    temporary: None,
                })
            }
        })
    }
}

#[tokio::test]
async fn configuration_inventory_reads_display_guides_without_priming_plan_cache() {
    let rows = [
        (
            "aft",
            "ast_grep_search",
            "aft:code.ast_grep/v1",
            "AST search",
            "Find syntax matches",
        ),
        (
            "basal",
            "flow",
            "basal:flow.manage/v1",
            "Manage flows",
            "Set up automations",
        ),
        (
            "entorhinal",
            "hire",
            "entorhinal:agents.create/v1",
            "Hire agents",
            "Create an agent",
        ),
        (
            "magic-context",
            "ctx_search",
            "magic-context:archive.search/v1",
            "Search archive",
            "Find prior context",
        ),
    ];
    let cache = Arc::new(ManifestCache::new());
    let port = Arc::new(HeadCatalog {
        available: true,
        recorded: rows
            .iter()
            .map(|(module, tool, tag, title, summary)| {
                let mut answer = json!({
                    "generation":"fixture-generation", "tools":[{
                        "name":tool, "capabilities":[tag], "modes":["classic","codemode"]
                    }]
                });
                let guides = json!({(*tag): {"title":title,"summary":summary}});
                if *module == "magic-context" {
                    answer["capability_guides"] = guides.clone();
                }
                let mut selected = answer.clone();
                selected["capability_guides"] = guides;
                ((*module).into(), (answer, selected))
            })
            .collect(),
        ..Default::default()
    });
    let preflighter = Preflighter::new(cache.clone(), port.clone(), "test");
    let runtime = runtime();
    let lists = PersonaLists {
        capabilities: rows
            .iter()
            .map(|(_, _, tag, _, _)| PersonaCapability {
                capability: (*tag).into(),
                need: PersonaNeed::Recommended,
                default_delivery: CapabilityDelivery::Direct,
            })
            .collect(),
        ..Default::default()
    };
    let modules = rows.map(|(module, _, _, _, _)| {
        json!({"module_id":module, "capabilities":{"provides":["tool-provider/v1"]}})
    });
    let installed = InstalledPackages::default();
    let read = |root| {
        runtime.configuration_inventory_from_catalog(
            None,
            None,
            root,
            &lists,
            &installed,
            ToolInventory::Standard,
            InventoryProviders::<_, HeadCatalog> {
                modules: Some(&modules),
                shared: &preflighter,
                scoped_head: None,
            },
        )
    };
    let live = read(Some("/repo")).await.unwrap().read(&lists, &[]);
    for (module, tool, _, _, _) in rows {
        let preset = if module == "basal" { "head" } else { "" };
        assert!(
            port.calls
                .lock()
                .unwrap()
                .iter()
                .any(|(op, provider, _, request)| {
                    *op == "tool.catalog"
                        && provider == module
                        && request["params"]["tools"] == json!([tool])
                        && request["preset"].as_str().unwrap_or_default() == preset
                }),
            "no guide request for {module}"
        );
        let params = json!({"tools":[tool]});
        assert!(cache
            .fresh(&preflighter.key(
                module,
                Path::new("/repo"),
                preset,
                params.as_object().unwrap()
            ))
            .is_none());
    }
    let call_count = port.calls.lock().unwrap().len();
    cache.invalidate_all();
    let folderless = read(None).await.unwrap().read(&lists, &[]);
    assert!(port.calls.lock().unwrap().len() > call_count);
    for (_, tool, tag, title, summary) in rows {
        for page in [&live, &folderless] {
            let row = page["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["tag"] == tag)
                .unwrap();
            assert_eq!(row["title"], title, "{tag}");
            assert_eq!(row["summary"], summary, "{tag}");
            assert_eq!(row["tools"][0]["name"], tool, "{tag}");
        }
    }
}

#[tokio::test]
async fn configuration_inventory_without_a_folder_skips_preflight_and_keeps_fallback_rows() {
    let runtime = runtime();
    let agent_id = seed_head(&runtime);
    let agent = runtime.store.get_agent_row(&agent_id).unwrap().unwrap();
    let port = Arc::new(HeadCatalog::default());
    let cache = Arc::new(ManifestCache::new());
    let preflighter = Preflighter::new(cache.clone(), port.clone(), "test");
    let cached = manifest_from_answer(
        AFT_PROVIDER,
        &json!({"tools":[{"name":"read","capabilities":["code.read/v1"]}]}),
    )
    .unwrap();
    cache.store(
        preflighter.key(AFT_PROVIDER, Path::new("/"), "", &Map::new()),
        cached,
    );
    cache.invalidate_module(AFT_PROVIDER);
    let uncached = "fixture-shell";
    cache.mark_verified(uncached, serde_json::from_value(json!({
        "implementation_version":"test",
        "majors":[{"version":"tool-provider/v1","stability":"alpha","ops":["role.describe","tool.catalog"]}],
        "tool_capabilities":["shell.exec/v1"]
    })).unwrap());
    let lists = PersonaLists {
        capabilities: vec![PersonaCapability {
            capability: "shell.exec/v1".into(),
            need: PersonaNeed::Recommended,
            default_delivery: CapabilityDelivery::Direct,
        }],
        ..Default::default()
    };
    let modules = [AFT_PROVIDER, uncached]
        .map(|module| json!({"module_id":module,"capabilities":{"provides":["tool-provider/v1"]}}));

    let inventory = runtime
        .configuration_inventory_from_catalog(
            Some(&agent),
            None,
            None,
            &lists,
            &InstalledPackages::default(),
            ToolInventory::Standard,
            InventoryProviders::<_, HeadCatalog> {
                modules: Some(&modules),
                shared: &preflighter,
                scoped_head: None,
            },
        )
        .await
        .unwrap();

    let calls = port.calls.lock().unwrap();
    assert!(calls.is_empty(), "unexpected preflight calls: {calls:?}");
    let row = &inventory.capabilities["code.read/v1"][AFT_PROVIDER];
    assert_eq!(row.state, State::CatalogUnavailable);
    assert_eq!(row.tools[0].name, "read");
    let row = &inventory.capabilities["shell.exec/v1"][uncached];
    assert_eq!(row.state, State::CatalogUnavailable);
    assert!(row.tools.is_empty());
}

#[tokio::test]
async fn configuration_inventory_preflights_in_the_rootless_heads_private_folder() {
    let runtime = runtime();
    let agent_id = seed_head(&runtime);
    let agent = runtime.store.get_agent_row(&agent_id).unwrap().unwrap();
    runtime
        .store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "test".into(),
            last_success_ms: 1,
            lag_ms: 0,
            projects: vec![Placement {
                project_id: agent.project_id.clone().unwrap(),
                workspace_id: None,
                roots: vec![],
                rootless: true,
            }],
        })
        .unwrap();
    let expected = runtime
        .store
        .module_data_dir()
        .unwrap()
        .unwrap()
        .join("agents")
        .join(agent_id)
        .join("workspace");
    let port = Arc::new(HeadCatalog {
        available: true,
        ..Default::default()
    });
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "test");
    let modules =
        [json!({"module_id":AFT_PROVIDER,"capabilities":{"provides":["tool-provider/v1"]}})];

    let inventory = runtime
        .configuration_inventory_from_catalog(
            Some(&agent),
            None,
            None,
            &PersonaLists::default(),
            &InstalledPackages::default(),
            ToolInventory::Standard,
            InventoryProviders::<_, HeadCatalog> {
                modules: Some(&modules),
                shared: &preflighter,
                scoped_head: None,
            },
        )
        .await
        .unwrap();

    let calls = port.calls.lock().unwrap();
    assert!(calls.iter().any(|(op, _, _, _)| *op == "role.describe"));
    assert!(calls.iter().any(|(op, _, _, _)| *op == "tool.catalog"));
    assert!(
        calls.iter().all(|(_, _, root, _)| root == &expected),
        "{calls:?}"
    );
    assert!(expected.is_dir());
    let row = &inventory.capabilities["code.read/v1"][AFT_PROVIDER];
    assert_eq!(row.state, State::Served);
}

#[tokio::test]
async fn configuration_inventory_uses_the_applied_aft_preset_and_retains_its_rows() {
    let modules =
        [json!({"module_id":AFT_PROVIDER,"capabilities":{"provides":["tool-provider/v1"]}})];
    let item = json!({"provider": AFT_PROVIDER, "preset":"head", "params":{
        "behavior":"interactive","scope":"all","tool_descs":"full",
        "model":{"provider":"openai","model":"gpt-5.6-sol"},"tools":["read"],"direct":["read"]
    }});
    let raw: Value = serde_json::from_str(AFT).unwrap();
    let applied = json!({"composition":{"providers":[{"provider":AFT_PROVIDER,"tools":[
        {"name":"read","capabilities":["code.read/v1"]}
    ]}]}});
    for available in [true, false] {
        let port = Arc::new(HeadCatalog {
            available,
            ..Default::default()
        });
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "test");
        let (live, state, can_defer) = scoped_aft_catalogue(
            &preflighter,
            &modules,
            Some(Path::new("/repo")),
            &item,
            true,
        )
        .await;
        let calls = port.calls.lock().unwrap();
        assert_eq!(
            calls[..2],
            [
                (
                    "role.describe",
                    AFT_PROVIDER.into(),
                    "/repo".into(),
                    Value::Null
                ),
                (
                    "tool.catalog",
                    AFT_PROVIDER.into(),
                    "/repo".into(),
                    json!({"preset":"head","params":{
                        "behavior":"interactive","scope":"all","tool_descs":"full",
                        "model":{"provider":"openai","model":"gpt-5.6-sol"}
                    }})
                ),
            ]
        );
        assert_eq!(calls.len(), if available { 3 } else { 2 });
        if available {
            let mut selected = calls[1].clone();
            let tool_names: BTreeSet<_> = raw["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap())
                .collect();
            selected.3["params"]["tools"] = json!(tool_names);
            assert_eq!(calls[2], selected);
        }
        assert_eq!(live.is_some(), available);
        assert_eq!(can_defer, available);
        let manifest = live
            .or_else(|| last_applied_catalogue(AFT_PROVIDER, state, &applied))
            .unwrap();
        assert_eq!(
            manifest.tools.len(),
            if available {
                raw["tools"].as_array().unwrap().len()
            } else {
                1
            }
        );
        let mut inventory = Inventory::default();
        add_catalogue(&mut inventory, AFT_PROVIDER, &manifest, state, can_defer);
        let row = &inventory.capabilities["code.read/v1"][AFT_PROVIDER];
        assert_eq!(
            row.state,
            if available {
                State::Served
            } else {
                State::CatalogUnavailable
            }
        );
        assert_eq!(row.tools[0].name, "read");
    }
    assert!(last_applied_catalogue(AFT_PROVIDER, State::ProviderMissing, &applied).is_none());
}

fn capabilities(tags: &[&str]) -> PersonaLists {
    PersonaLists {
        capabilities: tags
            .iter()
            .map(|tag| PersonaCapability {
                capability: (*tag).into(),
                need: PersonaNeed::Recommended,
                default_delivery: CapabilityDelivery::Direct,
            })
            .collect(),
        ..Default::default()
    }
}

fn sidekick_inventory() -> Inventory {
    let mut inventory = Inventory::default();
    let core = prefrontal_core::MODULE_ID;
    let manifest = manifest_from_answer(
        core,
        &json!({"tools":[{
            "name":"sidekick","capabilities":[prefrontal_base::worker_tools::SIDEKICK_CAPABILITY]
        }]}),
    )
    .unwrap();
    add_catalogue(&mut inventory, core, &manifest, State::Served, false);
    inventory
}

#[test]
fn configuration_hides_undeclared_core_head_tools_without_embedded_defaults() {
    let inventory = sidekick_inventory();
    let tag = prefrontal_base::worker_tools::SIDEKICK_CAPABILITY;
    let lists = capabilities(&["code.read/v1"]);
    assert!(inventory.capabilities.contains_key(tag));
    assert!(lists.embedded_capability_defaults.is_empty());

    // A catalog persona preview has no saved rows. A hired head may still have
    // a choice stored by an older version that offered sidekick as optional.
    let saved = serde_json::from_value::<Vec<AgentConfigurationItem>>(json!([
        {"kind":"capability","item_id":tag,"checked":false}
    ]))
    .unwrap();
    for choices in [&[][..], saved.as_slice()] {
        let page = inventory.read(&lists, choices);
        assert_eq!(page["other"]["capabilities"], json!([]));
    }
}

#[test]
fn configuration_titles_a_declared_core_head_tool_without_a_guide() {
    let inventory = sidekick_inventory();
    let tag = prefrontal_base::worker_tools::SIDEKICK_CAPABILITY;
    let page = inventory.read(&capabilities(&[tag]), &[]);
    let row = &page["capabilities"][0];
    assert_eq!(row["tag"], tag);
    assert_eq!(row["title"], "Research helper");
    assert_eq!(
        row["summary"],
        "Sends quick read-only research to a sidekick: code, documentation and the web."
    );
}

#[test]
fn configuration_projects_a_covered_capability_choice_onto_the_persona_row() {
    use super::super::RequestedChange;
    use prefrontal_core_store::agent_configuration::{
        ConfigurationDelivery, ConfigurationItemChange,
    };

    let mut inventory = Inventory {
        codemode: true,
        ..Inventory::default()
    };
    let manifest =
        manifest_from_answer(MEDIA_PROVIDER, &media_catalog(json!(media_tools()))).unwrap();
    add_catalogue(
        &mut inventory,
        MEDIA_PROVIDER,
        &manifest,
        State::Served,
        true,
    );
    let lists = capabilities(&[MEDIA]);
    let saved = serde_json::from_value::<Vec<AgentConfigurationItem>>(json!([
        {"kind":"capability","item_id":IMAGE_GENERATE,"checked":false,
            "delivery":"pinned","served_by":MEDIA_PROVIDER,"unticked_tools":["generate_image"]}
    ]))
    .unwrap();

    assert_eq!(
        inventory.read(&lists, &[])["other"]["capabilities"],
        json!([])
    );
    let page = inventory.read(&lists, &saved);
    assert_eq!(page["other"]["capabilities"], json!([]));
    let media = &page["capabilities"][0];
    assert_eq!(media["tag"], MEDIA);
    assert_eq!(media["checked"], false);
    assert_eq!(media["delivery"], "pinned");
    assert_eq!(media["served_by"], MEDIA_PROVIDER);
    assert_eq!(media["tools"].as_array().unwrap().len(), MEDIA_TOOLS.len());
    assert!(media["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| { tool["name"] == "generate_image" && tool["unticked"] == true }));

    let change = serde_json::from_value::<RequestedChange>(json!({
        "kind":"capability","id":MEDIA,"checked":true
    }))
    .unwrap();
    let changes = inventory.validate(&lists, &saved, &[change]).unwrap();
    assert!(
        matches!(&changes[..], [ConfigurationItemChange::Set(row), ConfigurationItemChange::Remove { item_id, .. }]
        if row.item_id == MEDIA && row.checked
            && row.delivery == Some(ConfigurationDelivery::Pinned)
            && row.unticked_tools == saved[0].unticked_tools
            && item_id == IMAGE_GENERATE)
    );

    // Matching names from a different provider are not the same tools.
    add_catalogue(
        &mut inventory,
        "another-provider",
        &manifest_from_answer(
            "another-provider",
            &json!({"tools":[{
                "name":"generate_image","capabilities":[IMAGE_GENERATE]
            }]}),
        )
        .unwrap(),
        State::Served,
        true,
    );
    let page = inventory.read(&lists, &[]);
    assert_eq!(page["other"]["capabilities"][0]["tag"], IMAGE_GENERATE);
}

#[tokio::test]
async fn configuration_inventory_lists_both_media_groups_for_an_unsaved_head() {
    let runtime = runtime();
    let agent_id = seed_head(&runtime);
    let agent = runtime.store.get_agent_row(&agent_id).unwrap().unwrap();
    let root = runtime.data_dir().unwrap();
    let lists = capabilities(&[IMAGE_GENERATE]);
    let binding = RunnerHeadBinding {
        agent_id,
        runner_module: "broca".into(),
        harness: "opencode".into(),
        native_session: "ses_configured".into(),
        project_root: root.display().to_string(),
        model: json!({}),
        plan: json!({"tool_items":[], "composition":{"providers":[]}}),
        plan_identity: "applied-plan".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    let catalog = media_catalog(json!(media_tools()));
    let port = HeadCatalog {
        available: true,
        recorded: BTreeMap::from([(MEDIA_PROVIDER.into(), (catalog.clone(), catalog))]),
        ..Default::default()
    };
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), Arc::new(port), "test");
    let modules = [
        json!({"module_id":MEDIA_PROVIDER,"ready":true,"capabilities":{"provides":["tool-provider/v1"]}}),
    ];
    let mut inventory = runtime
        .configuration_inventory_from_catalog(
            Some(&agent),
            Some(&binding),
            None,
            &lists,
            &InstalledPackages::default(),
            ToolInventory::AppliedDefaults,
            InventoryProviders::<_, HeadCatalog> {
                modules: Some(&modules),
                shared: &preflighter,
                scoped_head: None,
            },
        )
        .await
        .unwrap();
    project_applied_head_tools(
        &mut inventory,
        &binding.plan,
        &mut [],
        ToolInventory::AppliedDefaults,
    );
    let page = inventory.read(&lists, &[]);
    for (rows, tag, need, names) in [
        (
            &page["capabilities"],
            IMAGE_GENERATE,
            "recommended",
            &IMAGE_TOOLS[..],
        ),
        (
            &page["other"]["capabilities"],
            MEDIA,
            "optional",
            &MEDIA_TOOLS[..],
        ),
    ] {
        let row = rows
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["tag"] == tag)
            .unwrap();
        assert_eq!(row["need"], need);
        assert_eq!(row["served_by"], MEDIA_PROVIDER);
        assert_eq!(row["checked"], tag == IMAGE_GENERATE);
        let tools = row["tools"].as_array().unwrap();
        let listed: Vec<_> = tools
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(listed, names, "{tag}");
        if tag == IMAGE_GENERATE {
            assert!(tools.iter().all(|tool| tool["unticked"] == false));
        }
    }
}

/// A tool that only code programs can call is Pinned or Search, never Direct.
/// When its module can only hand out all its tools at once, a plan leaves the
/// tool out, so the page doesn't offer it.
#[tokio::test]
async fn a_program_only_tool_is_pinned_or_searched_and_offered_only_when_a_plan_can_carry_it() {
    const TAG: &str = "llm.classify/v1";
    let runtime = runtime();
    let agent_id = seed_head(&runtime);
    let agent = runtime.store.get_agent_row(&agent_id).unwrap().unwrap();
    let root = runtime.data_dir().unwrap();
    let mut binding = RunnerHeadBinding {
        agent_id,
        runner_module: "broca".into(),
        harness: "opencode".into(),
        native_session: "ses_configured".into(),
        project_root: root.display().to_string(),
        model: json!({}),
        plan: json!({"tool_items":[], "composition":{"providers":[]}}),
        plan_identity: "applied-plan".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    let modules = [
        json!({"module_id":"broca","ready":true,"capabilities":{"provides":["tool-provider/v1"]}}),
    ];
    let lists = capabilities(&["code.read/v1"]);
    let catalog = json!({"tools":[{
        "name":"llm_classify","capabilities":[TAG],"modes":["codemode","flow"]
    }]});
    for (all_or_nothing, in_plan, offered) in [
        (false, false, true),
        (true, false, false),
        (true, true, true),
    ] {
        binding.plan["tool_items"] = if in_plan {
            json!([{"provider":"broca","params":{}}])
        } else {
            json!([])
        };
        let port = HeadCatalog {
            available: true,
            recorded: BTreeMap::from([("broca".into(), (catalog.clone(), catalog.clone()))]),
            all_or_nothing: all_or_nothing
                .then(|| "broca".to_owned())
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), Arc::new(port), "test");
        let mut inventory = runtime
            .configuration_inventory_from_catalog(
                Some(&agent),
                Some(&binding),
                None,
                &lists,
                &InstalledPackages::default(),
                ToolInventory::Standard,
                InventoryProviders::<_, HeadCatalog> {
                    modules: Some(&modules),
                    shared: &preflighter,
                    scoped_head: None,
                },
            )
            .await
            .unwrap();
        inventory.codemode = true;
        let page = inventory.read(&lists, &[]);
        let row = page["other"]["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["tag"] == TAG);
        assert_eq!(row.is_some(), offered, "{all_or_nothing}/{in_plan}: {page}");
        if all_or_nothing {
            continue;
        }
        let row = row.unwrap();
        assert_eq!(row["deliveries"], json!(["pinned", "search"]));
        // Until Direct was withdrawn, a tick without a choice meant Direct,
        // and Direct could be saved.
        for (saved, delivery) in [
            (json!(null), "pinned"),
            (json!("direct"), "pinned"),
            (json!("search"), "search"),
        ] {
            let stored = serde_json::from_value::<Vec<AgentConfigurationItem>>(json!([
                {"kind":"capability","item_id":TAG,"checked":true,"delivery":saved}
            ]))
            .unwrap();
            let page = inventory.read(&lists, &stored);
            let row = &page["other"]["capabilities"][0];
            assert_eq!(row["checked"], true);
            assert_eq!(row["delivery"], delivery, "{saved}");
            let selection = inventory.head_selection(&lists, &stored).unwrap();
            let selected = &selection.capabilities[TAG];
            assert_eq!(json!(selected.delivery), delivery, "{saved}");
            assert_eq!(selected.tools, BTreeSet::from(["llm_classify".to_owned()]));
        }
    }
}

#[tokio::test]
async fn persona_preview_lists_preset_only_and_selection_only_provider_tools() {
    let runtime = runtime();
    let code = json!({"name":"code_search","capabilities":[
        "code.search.public/v1", "plexus:code.search/v1"
    ]});
    let browser = json!({"name":"browser_use","capabilities":["browser.use/v1"]});
    let port = Arc::new(HeadCatalog {
        available: true,
        recorded: BTreeMap::from([
            (
                "plexus".into(),
                (
                    json!({"presets":["head"],"tools":[]}),
                    json!({"tools":[code]}),
                ),
            ),
            (
                "cerebellum".into(),
                (json!({"tools":[]}), json!({"tools":[browser]})),
            ),
        ]),
        preset_only: BTreeSet::from(["plexus".into()]),
        ..Default::default()
    });
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "test");
    let modules = [
        json!({"module_id":"plexus","ready":true,"capabilities":{"provides":["tool-provider/v1"]}}),
        json!({"module_id":"cerebellum","ready":true,"capabilities":{"provides":["tool-provider/v1"]},
            "roles":[{"role":"tool_provider","tools":[{"name":"browser_use"}]}]}),
    ];
    let lists = capabilities(&["code.search.public/v1", "browser.use/v1"]);

    let inventory = runtime
        .configuration_inventory_from_catalog(
            None,
            None,
            None,
            &lists,
            &InstalledPackages::default(),
            ToolInventory::Standard,
            InventoryProviders::<_, HeadCatalog> {
                modules: Some(&modules),
                shared: &preflighter,
                scoped_head: None,
            },
        )
        .await
        .unwrap();

    for (tag, module, tool) in [
        ("code.search.public/v1", "plexus", "code_search"),
        ("browser.use/v1", "cerebellum", "browser_use"),
    ] {
        let candidate = &inventory.capabilities[tag][module];
        assert_eq!(candidate.state, State::Served, "{tag}");
        assert_eq!(candidate.tools[0].name, tool, "{tag}");
        let page = inventory.read(&lists, &[]);
        let row = page["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["tag"] == tag)
            .unwrap();
        assert_eq!(row["state"], "served");
        assert_eq!(row["checked"], true);
        assert_eq!(row["served_by"], module);
    }
    let expected_root = runtime
        .store
        .module_data_dir()
        .unwrap()
        .unwrap()
        .join("persona-preview")
        .join("workspace");
    let calls = port.calls.lock().unwrap();
    assert!(calls.iter().all(|(_, _, root, _)| root == &expected_root));
    assert!(calls.iter().any(|(op, module, _, request)| {
        *op == "tool.catalog"
            && module == "plexus"
            && *request == json!({"preset":"head","params":{}})
    }));
    assert!(calls.iter().any(|(op, module, _, request)| {
        *op == "tool.catalog"
            && module == "cerebellum"
            && *request
                == json!({"params":{
                    "tools":["browser_use"], "direct":["browser_use"]
                }})
    }));
}

#[tokio::test]
async fn configured_runner_inventory_offers_the_unchecked_sibling_when_the_provider_goes_down() {
    let runtime = runtime();
    let browser = json!({"name":"browser_use","capabilities":["browser.use/v1"]});
    let computer = json!({"name":"computer_use","capabilities":["computer.use/v1"]});
    let plan = json!({
        "tool_items":[{"provider":"cerebellum","params":{
            "tools":["browser_use","computer_use","ability_use"],"direct":["browser_use"]
        }}],
        "composition":{"providers":[{"provider":"cerebellum","tools":[browser]}]}
    });
    let binding = RunnerHeadBinding {
        agent_id: seed_head(&runtime),
        runner_module: "broca".into(),
        harness: "opencode".into(),
        native_session: "ses_configured".into(),
        project_root: runtime.data_dir().unwrap().display().to_string(),
        model: json!({}),
        plan,
        plan_identity: "applied-plan".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    let port = Arc::new(HeadCatalog {
        available: true,
        recorded: BTreeMap::from([(
            "cerebellum".into(),
            (json!({"tools":[]}), json!({"tools":[browser, computer]})),
        )]),
        ..Default::default()
    });
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "test");
    let mode = ToolInventory::Configured;

    for (ready, state) in [(true, "served"), (false, "provider_down")] {
        let modules = [json!({"module_id":"cerebellum","ready":ready,
            "capabilities":{"provides":["tool-provider/v1"]}})];
        let mut inventory = runtime
            .configuration_inventory_from_catalog(
                None,
                Some(&binding),
                None,
                &PersonaLists::default(),
                &InstalledPackages::default(),
                mode,
                InventoryProviders {
                    modules: Some(&modules),
                    shared: &preflighter,
                    scoped_head: Some(&preflighter),
                },
            )
            .await
            .unwrap();
        project_applied_head_tools(&mut inventory, &binding.plan, &mut [], mode);
        let page = inventory.read(&PersonaLists::default(), &[]);
        let row = page["other"]["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["tag"] == "computer.use/v1")
            .unwrap_or_else(|| panic!("{state}: {page}"));
        assert_eq!(row["checked"], false);
        assert_eq!(row["state"], state);
    }
    let calls = port.calls.lock().unwrap();
    let catalog_calls: Vec<_> = calls
        .iter()
        .filter(|(op, ..)| *op == "tool.catalog")
        .collect();
    assert_eq!(catalog_calls.len(), 1, "{calls:?}");
    assert_eq!(
        catalog_calls[0].3["params"]["direct"],
        json!(["browser_use", "computer_use"])
    );
}

#[tokio::test]
async fn running_provider_with_a_refused_catalog_read_is_not_provider_down() {
    let runtime = runtime();
    let port = Arc::new(HeadCatalog {
        available: false,
        recorded: BTreeMap::from([(
            "plexus".into(),
            (
                json!({"presets":["head"],"tools":[]}),
                json!({"tools":[{"name":"code_search","capabilities":["code.search.public/v1"]}]}),
            ),
        )]),
        ..Default::default()
    });
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
    let modules = [json!({"module_id":"plexus","ready":true,
        "capabilities":{"provides":["tool-provider/v1"]}})];
    let lists = capabilities(&["code.search.public/v1"]);

    let inventory = runtime
        .configuration_inventory_from_catalog(
            None,
            None,
            Some("/repo"),
            &lists,
            &InstalledPackages::default(),
            ToolInventory::Standard,
            InventoryProviders::<_, HeadCatalog> {
                modules: Some(&modules),
                shared: &preflighter,
                scoped_head: None,
            },
        )
        .await
        .unwrap();

    let candidate = &inventory.capabilities["code.search.public/v1"]["plexus"];
    assert_eq!(candidate.state, State::CatalogUnavailable);
    assert!(candidate.tools.is_empty());
    let page = inventory.read(&lists, &[]);
    assert_eq!(page["capabilities"][0]["state"], "catalog_unavailable");
    assert_eq!(page["capabilities"][0]["served_by"], "plexus");
}

#[tokio::test]
async fn running_provider_with_an_empty_catalog_is_catalog_unavailable() {
    let runtime = runtime();
    let port = Arc::new(HeadCatalog {
        available: true,
        recorded: BTreeMap::from([(
            "plexus".into(),
            (
                json!({"tools":[]}),
                json!({"tools":[{"name":"code_search","capabilities":["code.search.public/v1"]}]}),
            ),
        )]),
        ..Default::default()
    });
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
    let modules = [json!({"module_id":"plexus","ready":true,
        "capabilities":{"provides":["tool-provider/v1"]}})];
    let lists = capabilities(&["code.search.public/v1"]);

    let inventory = runtime
        .configuration_inventory_from_catalog(
            None,
            None,
            Some("/repo"),
            &lists,
            &InstalledPackages::default(),
            ToolInventory::Standard,
            InventoryProviders::<_, HeadCatalog> {
                modules: Some(&modules),
                shared: &preflighter,
                scoped_head: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(
        inventory.capabilities["code.search.public/v1"]["plexus"].state,
        State::CatalogUnavailable
    );
}

#[test]
fn provider_down_requires_daemon_absence_or_unreadiness() {
    assert_eq!(
        unavailable_state(Some(Discovery::Confirmed), true, false),
        State::ProviderDown
    );
    assert_eq!(
        unavailable_state(Some(Discovery::Confirmed), false, false),
        State::CatalogUnavailable
    );
    assert_eq!(
        unavailable_state(
            Some(Discovery::MissingClaim(MissingToolProviderClaim::Unready)),
            false,
            false,
        ),
        State::ProviderDown
    );
    assert_eq!(
        unavailable_state(
            Some(Discovery::MissingClaim(MissingToolProviderClaim::Absent)),
            false,
            true,
        ),
        State::ProviderDown
    );
}

/// Core's own catalog refuses a Fonso's preset to everyone but its runner.
#[tokio::test]
async fn the_page_reads_cores_own_tools_without_asking_for_them() {
    let port = Arc::new(HeadCatalog::default());
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port.clone(), "test");
    let planned = json!({"provider":"prefrontal", "preset":"runner_head", "params":{}});
    let manifest = planned_manifest(
        &preflighter,
        &[],
        prefrontal_core::MODULE_ID,
        Path::new("/repo"),
        &planned,
    )
    .await
    .unwrap();
    assert!(manifest.tools.iter().any(|tool| tool.name == "board"));
    assert!(port.calls.lock().unwrap().is_empty());
}

/// The page of a persona that no Fonso uses yet has no plan to take the request from.
#[tokio::test]
async fn the_page_asks_the_context_provider_for_the_tools_of_a_compacted_session() {
    struct Context;
    impl PreflightPort for Context {
        fn describe<'a>(
            &'a self,
            _: &'a str,
            _: &'a Path,
        ) -> BoxFuture<'a, Result<Value, PreflightError>> {
            Box::pin(async {
                Ok(json!({"implementation_version":"test","majors":[{
                    "version":"tool-provider/v1","stability":"alpha","ops":["role.describe","tool.catalog"]
                }],"capabilities":[CATALOG_TOOLS, CATALOG_DIRECT],
                "tool_capabilities":["magic-context:context.reduce/v1","magic-context:memory.search/v1"]}))
            })
        }

        fn catalog<'a>(
            &'a self,
            _: &'a str,
            _: &'a Path,
            request: Value,
        ) -> BoxFuture<'a, Result<Value, PreflightError>> {
            Box::pin(async move {
                let tool = |name: &str, tag: &str| json!({"name":name, "capabilities":[tag]});
                let mut tools = vec![tool("ctx_search", "magic-context:memory.search/v1")];
                let mut guides = json!({"magic-context:memory.search/v1":{
                    "title":"Search history", "summary":"Finds earlier work."}});
                if request["params"]["compacting"] == true {
                    tools.push(tool("ctx_reduce", "magic-context:context.reduce/v1"));
                    guides["magic-context:context.reduce/v1"] = json!({
                        "title":"Free up context", "summary":"Clears what is no longer needed."});
                }
                let mut answer = json!({"tools":tools, "capability_guides":guides});
                if request["preset"].is_null() {
                    answer["presets"] = json!(["head", "worker"]);
                }
                Ok(answer)
            })
        }
    }

    let runtime = runtime();
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), Arc::new(Context), "test");
    let modules = [
        json!({"module_id":"magic-context","ready":true,"capabilities":{"provides":[
        "tool-provider/v1", cortexkit_role_compaction::COMPACTION_PROVIDES]}}),
    ];
    let lists = capabilities(&[
        "magic-context:context.reduce/v1",
        "magic-context:memory.search/v1",
    ]);
    let inventory = runtime
        .configuration_inventory_from_catalog(
            None,
            None,
            Some("/repo"),
            &lists,
            &InstalledPackages::default(),
            ToolInventory::Standard,
            InventoryProviders::<_, Context> {
                modules: Some(&modules),
                shared: &preflighter,
                scoped_head: None,
            },
        )
        .await
        .unwrap();

    let page = inventory.read(&lists, &[]);
    for (tag, title) in [
        ("magic-context:context.reduce/v1", "Free up context"),
        ("magic-context:memory.search/v1", "Search history"),
    ] {
        let row = page["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["tag"] == tag)
            .unwrap();
        assert_eq!(row["title"], title);
        assert_eq!(row["state"], "served", "{tag}");
    }
}
#[path = "mail_page.rs"]
mod mail_page;
