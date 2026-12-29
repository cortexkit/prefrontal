use super::*;
use crate::agent_configuration::inventory::project_applied_head_tools;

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
    let mut inventory = Inventory::default();
    for module in modules {
        let id = module["module_id"].as_str().unwrap();
        if matches!(id, "aft" | "cerebellum" | "plexus") {
            let manifest = manifest_from_answer(id, &module["roles"][0]).unwrap();
            add_catalogue(&mut inventory, id, &manifest, State::Served, true);
        }
    }
    let mut stored = choices(&input.configured.persona, &input.saved).to_vec();
    project_applied_head_tools(&mut inventory, plan, &mut stored);
    inventory.read_without_skills(&input.configured.lists, &stored)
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

    let selection = HeadSelection::from_plan(&plan.value).unwrap();
    let program = codemode_scope::catalog_with_head_plan(
        &modules,
        selection.as_ref(),
        Some(&plan.value),
        &prefrontal_core_store::runner_head_typed::PlanRoutes::Protected(None),
    )
    .unwrap();
    let chat = spec
        .tool_items
        .into_iter()
        .flat_map(|item| item.tools)
        .map(|tool| tool.name)
        .collect();
    (chat, program.into_iter().map(|route| route.tool).collect())
}

#[tokio::test]
async fn runner_cutover_defaults_appear_unchecked_on_the_tools_page() {
    let head = Head::new("swe-head");
    let catalog = catalog_fixture(&head.runtime, head.root());
    let mut base: Value = serde_json::from_str(BASE_140).unwrap();
    let cases = [
        ("browser.use/v1", "browser_use"),
        ("computer.use/v1", "computer_use"),
        ("web.search/v1", "web_search"),
    ];
    base["body"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|row| !cases.iter().any(|(tag, _)| row["capability"] == *tag));
    publish_release(
        &catalog,
        &release_pins(head.root(), &base.to_string(), Scenario::Base),
    )
    .await;
    catalog_hire_choice(&head, Scenario::Base);

    let input = head.capture();
    let (_, plan, modules, _) = head.compose_with(&input, false, Services::default()).await;
    let page = tool_page(&input, &plan.value, &modules);
    for (tag, name) in cases {
        assert!(
            plan.tool_names.iter().any(|tool| tool == name),
            "{name} in chat"
        );
        assert_eq!(
            page_capability(&page, tag)["checked"],
            false,
            "{name} unchecked"
        );
    }
}

#[tokio::test]
async fn hired_personas_only_grant_named_or_checked_tools() {
    for private in [false, true] {
        let head = Head::new("swe-head");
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
