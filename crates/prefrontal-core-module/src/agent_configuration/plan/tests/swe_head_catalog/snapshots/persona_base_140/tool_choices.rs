use super::*;
use crate::agent_configuration::grandfathered_tools::{self, TOOL_CHOICE_CUTOFF_MS};
use crate::agent_configuration::inventory::{project_applied_head_tools, ToolInventory};
use prefrontal_base::runner_head_refresh::{AcceptedHead, RefreshAction};

const SHELL: &str = "shell.exec/v1";
const READ: &str = "code.read/v1";
const NEW_TOOL: &[(&str, &[&str])] = &[("new_aft_tool", &["aft:new/v1"])];
const HISTORICAL_CATALOG: &[(&str, &[&str])] = &[("status", &[]), NEW_TOOL[0]];
const COMMANDS: &[&str] = &[
    "bash",
    "bash_kill",
    "bash_status",
    "bash_watch",
    "bash_write",
];
const RUNNER_TOOLS: [(&str, &str, &str); 4] = [
    ("browser.use/v1", "browser_use", "cerebellum"),
    ("computer.use/v1", "computer_use", "cerebellum"),
    ("web.search/v1", "web_search", "plexus"),
    ("code.search.public/v1", "code_search", "plexus"),
];

fn catalog_hire_choice(head: &Head, scenario: Scenario) {
    let persona = scenario.persona();
    let installed = head.runtime.installed_packages();
    head.runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &head.agent,
            persona_id: persona,
            persona_incarnation: installed
                .persona_pin(persona)
                .unwrap()
                .incarnation
                .as_deref(),
            expected_revision: 0,
            updated_at_ms: 20,
            updated_by: ConfigurationActor::Person,
            request_key: "hire:catalog-tool-choices",
            changes: &[],
        })
        .unwrap();
}

#[tokio::test]
async fn renumbering_catalog_install_preserves_composed_tools() {
    use prefrontal_core_store::catalog_reconcile::Selections;

    let head = Head::new_at("swe-head", TOOL_CHOICE_CUTOFF_MS);
    let catalog = catalog_fixture(&head.runtime, head.root());
    let mut pins = release_pins(head.root(), BASE_140, Scenario::Base);
    publish_release(&catalog, &pins).await;
    catalog_hire_choice(&head, Scenario::Base);

    let before = head
        .compose_with(&head.capture(), false, Services::default())
        .await
        .1;
    assert!(before.tool_names.iter().any(|name| name == "web_search"));
    assert!(!before.tool_names.iter().any(|name| name == "code_search"));
    pins[0]["incarnation"] = json!("43".repeat(16));
    catalog.publish(4, &pins).await;
    head.runtime
        .store
        .reconcile_catalog_selections(
            Selections {
                generation: 4,
                locked: [(BASE.into(), "43".repeat(16))].into(),
                persona_versions: [(BASE.into(), "1.4.0".into())].into(),
                ..Default::default()
            },
            22,
        )
        .unwrap();
    let input = head.capture();
    assert_eq!(
        input.saved.as_ref().unwrap().persona_incarnation.as_deref(),
        pins[0]["incarnation"].as_str()
    );
    let after = head
        .compose_with(&input, false, Services::default())
        .await
        .1;
    assert_eq!(after.tool_names, before.tool_names);
    assert_eq!(input.saved.unwrap().updated_by, ConfigurationActor::Person);
}

#[tokio::test]
async fn resetting_only_skill_preserves_imported_heads_composed_tools() {
    use crate::agent_configuration::plan::tests::skill_pins::sandbox_home;
    use crate::agent_configuration::{ChangeRequest, ReadRequest};

    let head = Head::new_at(BASE, TOOL_CHOICE_CUTOFF_MS);
    let home = prefrontal_test_support::ScratchDir::new("tool-choices-home");
    let _home = sandbox_home(home.path());
    let folder = home.path().join(".agents/skills/notes");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join("SKILL.md"),
        "---\nname: notes\ntitle: Notes\ndescription: Notes\n---\n",
    )
    .unwrap();
    let catalog = catalog_fixture(&head.runtime, head.root());
    publish_release(
        &catalog,
        &release_pins(head.root(), BASE_140, Scenario::Base),
    )
    .await;

    let compose = || async {
        head.compose_with(&head.capture(), false, Services::default())
            .await
            .1
            .tool_names
    };
    let before = compose().await;
    assert!(before.iter().any(|name| name == "code_search"));
    for delivery in ["off", "default"] {
        let page = head
            .runtime
            .read_agent_configuration(ReadRequest {
                agent_id: head.agent.clone(),
            })
            .await
            .unwrap();
        let row = page["skillInventory"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["title"] == "Notes")
            .unwrap();
        let request: ChangeRequest = serde_json::from_value(json!({
            "agentId": head.agent, "expectedRevision": page["revision"],
            "requestKey": delivery, "skillInventoryRevision": page["skillInventory"]["revision"],
            "changes": [{"kind":"skill","id":row["id"],"delivery":delivery}],
        }))
        .unwrap();
        head.runtime.configure_agent(request).await.unwrap();
        assert_eq!(compose().await, before, "skill delivery: {delivery}");
    }
}

fn private_hire_choice(
    head: &Head,
    catalog: &crate::persona_selection_test_support::CatalogFixture,
) {
    let version = prefrontal_base::persona::private::compile(
        &prefrontal_base::persona::private::AuthoredLayer {
            slug: "tool-choices".into(),
            title: "Tool Choices".into(),
            summary: "Fixture".into(),
            prompt: "Fixture.\n".into(),
            body: json!({"prompt":"prompt.md", "extends":BASE, "capabilities":[],
                          "skills":[], "flows":[], "options":[]}),
            requires: None,
        },
        &catalog.consumer.installed_packages(),
        &catalog.consumer.cache,
    )
    .unwrap();
    commit_private_hire(head, version);
}

fn tool_page(input: &HeadPlanInput, plan: &Value, modules: &[Value]) -> Value {
    let (inventory, stored) = tool_inventory(input, plan, modules, ToolInventory::Configured);
    inventory.read_without_skills(&input.configured.lists, &stored)
}

fn tool_inventory(
    input: &HeadPlanInput,
    plan: &Value,
    modules: &[Value],
    mode: ToolInventory,
) -> (Inventory, Vec<AgentConfigurationItem>) {
    let mut inventory = Inventory::default();
    for module in modules {
        let id = module["module_id"].as_str().unwrap();
        if matches!(id, "aft" | "cerebellum" | "plexus") {
            let manifest = manifest_from_answer(id, &module["roles"][0]).unwrap();
            add_catalogue(&mut inventory, id, &manifest, State::Served, true);
        }
    }
    let mut stored = choices(&input.configured.persona, &input.saved).to_vec();
    project_applied_head_tools(&mut inventory, plan, &mut stored, mode);
    (inventory, stored)
}

fn page_capability<'a>(page: &'a Value, tag: &str) -> &'a Value {
    listed_capability(page, tag)
        .or_else(|| {
            page["other"]["capabilities"]
                .as_array()?
                .iter()
                .find(|row| row["tag"] == tag)
        })
        .unwrap_or_else(|| panic!("{tag} not offered: {page}"))
}

async fn observe(
    head: &Head,
    shell: bool,
    file_read: bool,
    extra_aft_tools: &'static [(&'static str, &'static [&'static str])],
) -> (BTreeSet<String>, BTreeSet<String>) {
    let input = head.capture();
    let (spec, plan, modules, _) = head
        .compose_with(
            &input,
            false,
            Services {
                extra_aft_tools,
                ..Services::default()
            },
        )
        .await;
    let page = tool_page(&input, &plan.value, &modules);
    assert_eq!(page_capability(&page, SHELL)["checked"], shell);
    assert_eq!(page_capability(&page, READ)["checked"], file_read);
    if !shell && !file_read && extra_aft_tools == NEW_TOOL {
        assert!(spec
            .tool_items
            .iter()
            .all(|item| item.item.provider != "aft"));
    }

    tool_sets(&plan, &modules)
}

fn tool_sets(plan: &FetchPlan, modules: &[Value]) -> (BTreeSet<String>, BTreeSet<String>) {
    let selection = HeadSelection::from_plan(&plan.value).unwrap();
    let program = codemode_scope::catalog_with_head_plan(
        modules,
        selection.as_ref(),
        Some(&plan.value),
        &prefrontal_core_store::runner_head_typed::PlanRoutes::Protected(None),
    )
    .unwrap();
    let chat = plan.tool_names.iter().cloned().collect();
    (chat, program.into_iter().map(|route| route.tool).collect())
}

fn base_without_runner_tools() -> Value {
    let mut base: Value = serde_json::from_str(BASE_140).unwrap();
    base["body"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|row| {
            !RUNNER_TOOLS
                .iter()
                .any(|(tag, _, _)| row["capability"] == *tag)
        });

    base
}

#[tokio::test]
async fn hired_personas_only_grant_named_or_checked_runner_tools() {
    let base = base_without_runner_tools();
    for private in [false, true] {
        let head = Head::new_at("swe-head", TOOL_CHOICE_CUTOFF_MS);
        let catalog = catalog_fixture(&head.runtime, head.root());
        publish_release(
            &catalog,
            &release_pins(head.root(), &base.to_string(), Scenario::Base),
        )
        .await;
        if private {
            private_hire_choice(&head, &catalog);
        } else {
            catalog_hire_choice(&head, Scenario::Base);
        }

        let (initial, before) = observe_runner_tools(&head, &[], None).await;
        let binding = head.adopt(&initial, true);
        let accepted = || AcceptedHead::load(&head.runtime.store, &binding, 2).unwrap();
        for (tag, name, provider) in RUNNER_TOOLS {
            assert!(
                !before.0.contains(name),
                "private={private}: {name} is off in chat"
            );
            assert!(
                !before.1.contains(name),
                "private={private}: {name} is off in programs"
            );
            head.save(
                &format!("tick-{name}"),
                &[capability(tag, true, provider, &[])],
            );
            let (_, after) = observe_runner_tools(&head, &[tag], Some(accepted())).await;
            let mut expected = before.clone();
            expected.0.insert(name.into());
            expected.1.insert(name.into());
            assert_eq!(after, expected, "private={private}: tick {name}");
            head.save(
                &format!("untick-{name}"),
                &[capability(tag, false, provider, &[])],
            );
            let (_, after) = observe_runner_tools(&head, &[], Some(accepted())).await;
            assert_eq!(after, before, "private={private}: untick {name}");
        }
    }
}

#[tokio::test]
async fn a_running_head_keeps_the_runner_tools_named_by_its_persona() {
    let head = Head::new_at("swe-head", TOOL_CHOICE_CUTOFF_MS);
    let catalog = catalog_fixture(&head.runtime, head.root());
    let mut base: Value = serde_json::from_str(BASE_140).unwrap();
    for (tag, _, _) in RUNNER_TOOLS {
        let capabilities = base["body"]["capabilities"].as_array_mut().unwrap();
        capabilities.retain(|row| row["capability"] != tag);
        capabilities.push(json!({"capability":tag,"need":"recommended","delivery":"direct"}));
    }
    publish_release(
        &catalog,
        &release_pins(head.root(), &base.to_string(), Scenario::Base),
    )
    .await;
    catalog_hire_choice(&head, Scenario::Base);
    let tags = RUNNER_TOOLS.map(|(tag, _, _)| tag);
    let (initial, _) = observe_runner_tools(&head, &tags, None).await;
    let binding = head.adopt(&initial, true);
    let accepted = AcceptedHead::load(&head.runtime.store, &binding, 2).unwrap();
    let (_, (chat, program)) = observe_runner_tools(&head, &tags, Some(accepted)).await;
    for (_, name, _) in RUNNER_TOOLS {
        assert!(chat.contains(name), "{name} in chat");
        assert!(program.contains(name), "{name} in programs");
    }
}

async fn observe_runner_tools(
    head: &Head,
    checked: &[&str],
    accepted: Option<AcceptedHead>,
) -> (FetchPlan, (BTreeSet<String>, BTreeSet<String>)) {
    let input = head.capture();
    let (_, plan, modules, _) = head
        .compose_with(
            &input,
            false,
            Services {
                accepted,
                ..Services::default()
            },
        )
        .await;
    let page = tool_page(&input, &plan.value, &modules);
    for (tag, name, provider) in RUNNER_TOOLS {
        let row = page_capability(&page, tag);
        assert_eq!(row["checked"], checked.contains(&tag), "{name}");
        assert_eq!(row["served_by"], provider, "{name}");
        assert_eq!(
            row["tools"],
            json!([{"name":name,"unticked":false}]),
            "{name}"
        );
    }
    let tools = tool_sets(&plan, &modules);
    (plan, tools)
}

#[tokio::test]
async fn the_first_tool_edit_keeps_other_grandfathered_tools() {
    let head = Head::new_at("swe-head", TOOL_CHOICE_CUTOFF_MS - 1);
    let catalog = catalog_fixture(&head.runtime, head.root());
    let base = base_without_runner_tools();
    publish_release(
        &catalog,
        &release_pins(head.root(), &base.to_string(), Scenario::Base),
    )
    .await;
    catalog_hire_choice(&head, Scenario::Base);

    let input = head.capture();
    let (_, plan, modules, _) = head.compose_with(&input, false, Services::default()).await;
    let before = tool_sets(&plan, &modules);
    for (_, name, _) in RUNNER_TOOLS {
        assert!(
            before.0.contains(name) && before.1.contains(name),
            "{name} stays on"
        );
    }
    assert!(COMMANDS.iter().all(|name| before.0.contains(*name)));
    assert!(before.0.contains("read") && before.1.contains("read"));

    let binding = head.adopt(&plan, true);
    assert_eq!(
        head.refresh(&binding, 2, Services::default()).await,
        (RefreshAction::Unchanged, vec![])
    );
    let mode = ToolInventory::Grandfathered {
        applied_defaults: false,
    };
    let (inventory, stored) = tool_inventory(&input, &plan.value, &modules, mode);
    let lists = &input.configured.lists;
    let mut visible = stored.clone();
    visible.extend(grandfathered_tools::inherited_choices(&inventory, lists));
    let page = inventory.read_without_skills(lists, &visible);
    for tag in [SHELL, READ]
        .into_iter()
        .chain(RUNNER_TOOLS.map(|(tag, _, _)| tag))
    {
        assert_eq!(page_capability(&page, tag)["checked"], true, "{tag}");
    }

    let skill = serde_json::from_value(json!({
        "kind":"skill","item_id":"fixture-skill","checked":true,"delivery":"search"
    }))
    .unwrap();
    head.save("enable-skill", &[ConfigurationItemChange::Set(skill)]);
    assert_eq!(
        head.refresh(&binding, 3, Services::default()).await,
        (RefreshAction::Unchanged, vec![])
    );

    let edit =
        serde_json::from_value(json!({"kind":"capability","id":SHELL,"checked":false})).unwrap();
    let changes =
        grandfathered_tools::validate_first_edit(&inventory, lists, &stored, &[edit]).unwrap();
    head.save("untick-shell", &changes);
    let input = head.capture();
    assert!(!input.grandfathered_tools);
    assert!(input
        .saved
        .as_ref()
        .unwrap()
        .items
        .iter()
        .any(|row| row.kind == ConfigurationItemKind::Skill));
    let (_, plan, modules, _) = head.compose_with(&input, false, Services::default()).await;
    let mut expected = before.clone();
    for name in COMMANDS {
        expected.0.remove(*name);
        expected.1.remove(*name);
    }
    assert_eq!(tool_sets(&plan, &modules), expected);
    let page = tool_page(&input, &plan.value, &modules);
    assert_eq!(page_capability(&page, SHELL)["checked"], false);
    for tag in [READ]
        .into_iter()
        .chain(RUNNER_TOOLS.map(|(tag, _, _)| tag))
    {
        assert_eq!(page_capability(&page, tag)["checked"], true, "{tag}");
    }
    head.save("retick-shell", &[capability(SHELL, true, "aft", &[])]);
    let (_, plan, modules, _) = head
        .compose_with(&head.capture(), false, Services::default())
        .await;
    assert_eq!(tool_sets(&plan, &modules), before);
}

#[tokio::test]
async fn a_persona_update_that_names_files_limits_a_grandfathered_repository_provider() {
    let head = Head::new_at("swe-head", TOOL_CHOICE_CUTOFF_MS - 1);
    let catalog = catalog_fixture(&head.runtime, head.root());
    let mut base = base_without_runner_tools();
    publish_release(
        &catalog,
        &release_pins(head.root(), &base.to_string(), Scenario::Base),
    )
    .await;
    catalog_hire_choice(&head, Scenario::Base);
    let (_, plan, _, _) = head
        .compose_with(&head.capture(), false, Services::default())
        .await;
    assert!(plan.tool_names.iter().any(|tool| tool == "bash"));

    base["version"] = json!("1.4.1");
    base["body"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "capability":READ,"need":"recommended","delivery":"direct"
        }));
    catalog
        .publish(
            4,
            &release_pins(head.root(), &base.to_string(), Scenario::Base),
        )
        .await;
    let input = head.capture();
    assert!(input.grandfathered_tools);
    let (_, plan, modules, _) = head.compose_with(&input, false, Services::default()).await;
    let (chat, program) = tool_sets(&plan, &modules);
    for tools in [chat, program] {
        assert!(tools.contains("read"));
        assert!(COMMANDS.iter().all(|name| !tools.contains(*name)));
        assert!(RUNNER_TOOLS
            .iter()
            .all(|(_, name, _)| tools.contains(*name)));
    }
}

#[tokio::test]
async fn hired_personas_only_grant_named_or_checked_tools() {
    for private in [false, true] {
        let head = Head::new_at("swe-head", TOOL_CHOICE_CUTOFF_MS);
        let catalog = catalog_fixture(&head.runtime, head.root());
        publish_release(
            &catalog,
            &release_pins(head.root(), BASE_140, Scenario::Base),
        )
        .await;
        if private {
            private_hire_choice(&head, &catalog);
        } else {
            catalog_hire_choice(&head, Scenario::Base);
        }

        let before = observe(&head, false, false, NEW_TOOL).await;
        for names in [&before.0, &before.1] {
            for name in COMMANDS.iter().copied().chain(["read", "new_aft_tool"]) {
                assert!(!names.contains(name), "private={private}: {name} is off");
            }
            for name in ["ctx_expand", "board"] {
                assert!(names.contains(name), "private={private}: {name} stays on");
            }
        }
        let plus_status =
            |names: &BTreeSet<String>| names.iter().cloned().chain(["status".to_owned()]).collect();
        if !private {
            assert_eq!(
                observe(&head, false, false, HISTORICAL_CATALOG).await,
                (plus_status(&before.0), plus_status(&before.1))
            );
        }
        head.save("tick-shell", &[capability(SHELL, true, "aft", &[])]);
        let expand = |names: &BTreeSet<String>| -> BTreeSet<String> {
            names
                .iter()
                .cloned()
                .chain(COMMANDS.iter().map(|tool| (*tool).to_owned()))
                .collect()
        };
        let mut enabled = (expand(&before.0), expand(&before.1));
        // AFT advertises `bash_watch` only for chat.
        enabled.1.remove("bash_watch");
        assert_eq!(observe(&head, true, false, NEW_TOOL).await, enabled);
        if !private {
            assert_eq!(
                observe(&head, true, false, HISTORICAL_CATALOG).await,
                (plus_status(&enabled.0), plus_status(&enabled.1))
            );
        }
        head.save("untick-shell", &[capability(SHELL, false, "aft", &[])]);
        assert_eq!(observe(&head, false, false, NEW_TOOL).await, before);
    }

    let head = Head::new("swe-head");
    let catalog = catalog_fixture(&head.runtime, head.root());
    publish_release(
        &catalog,
        &release_pins(head.root(), BASE_140, Scenario::Cto),
    )
    .await;
    catalog_hire_choice(&head, Scenario::Cto);
    let (chat, program) = observe(&head, false, true, NEW_TOOL).await;
    for names in [chat, program] {
        for name in [
            "read",
            "aft_outline",
            "aft_search",
            "aft_move",
            "code_search",
        ] {
            assert!(names.contains(name), "CTO keeps {name}");
        }
        assert!(!names.contains("bash"));
        assert!(!names.contains("new_aft_tool"));
    }
}
