use super::*;
use async_trait::async_trait;
use prefrontal_base::{
    fetch_plan::{app_server::ABSENCE_GRACE_MS, plan::jcs_digest},
    runner_head::RunnerHeadPort,
    runner_head_refresh::{refresh_composed, AcceptedHead, RefreshAction},
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;

const START: i64 = 1_000_000;
const PROVIDERS: [&str; 6] = [
    "plexus",
    MEDIA_PROVIDER,
    "cerebellum",
    "magic-context",
    "basal",
    "aft",
];

/// Accepts every refresh and keeps the plans it was sent.
#[derive(Default)]
struct Runner(Mutex<Vec<Value>>);

#[async_trait]
impl RunnerHeadPort for Runner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let mut plans = self.0.lock().unwrap();
        if method == "session.baseline" {
            let generation = plans.len();
            return Ok(json!({"state":"ready","baseline":{
                "accepted_generation":generation,"applied_generation":generation
            }}));
        }
        assert_eq!(method, "session.refresh");
        plans.push(params["plan"].clone());
        Ok(json!({"accepted_generation":params["generation"],
            "pending":{"generation":params["generation"],"policy":params["policy"]},
            "run_in_progress":false,"applies_from_next_run":true}))
    }
}

async fn catalog_head() -> Head {
    let head = Head::new("swe-head");
    head.set_user_settings(json!({}));
    let consumer = publish_catalog(&head.runtime, head.root(), &published_pins(head.root())).await;
    let installed = consumer.installed_packages();
    head.runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &head.agent,
            persona_id: HEAD,
            persona_incarnation: installed
                .persona_pin(HEAD)
                .and_then(|pin| pin.incarnation.as_deref()),
            expected_revision: 0,
            updated_at_ms: 20,
            updated_by: ConfigurationActor::System,
            request_key: "select-catalog-swe-head",
            changes: &[],
        })
        .unwrap();
    head
}

fn set(
    tag: &str,
    checked: bool,
    delivery: ConfigurationDelivery,
    provider: &str,
    unticked: &[&str],
) -> ConfigurationItemChange {
    ConfigurationItemChange::Set(choice(tag, checked, delivery, provider, unticked))
}

/// A head whose person chose direct, program-only and pinned capabilities, and
/// switched off one tool of a capability and every tool of another.
async fn configured_head() -> Head {
    use ConfigurationDelivery::{Direct, Pinned, Search};

    let head = catalog_head().await;
    head.save(
        "configure",
        &[
            set("code.read/v1", true, Direct, "aft", &["read"]),
            set("web.search/v1", true, Search, "plexus", &[]),
            set("code.search.public/v1", true, Direct, "plexus", &[]),
            set("browser.use/v1", true, Direct, "cerebellum", &[]),
            set("computer.use/v1", true, Search, "cerebellum", &[]),
            set("aft:code.ast_grep/v1", true, Pinned, "aft", &[]),
            set(
                "aft:git.conflicts/v1",
                true,
                Direct,
                "aft",
                &["aft_conflicts"],
            ),
        ],
    );
    head
}

impl Head {
    pub(super) async fn plan_with(&self, services: Services) -> FetchPlan {
        self.compose_with(&self.capture(), false, services).await.1
    }

    /// Record `plan` as the one the head's runner accepted.
    pub(super) fn adopt(&self, plan: &FetchPlan, with_definitions: bool) -> RunnerHeadBinding {
        self.adopt_with(plan, with_definitions, None)
    }

    fn adopt_with(
        &self,
        plan: &FetchPlan,
        with_definitions: bool,
        guard: Option<&Guard>,
    ) -> RunnerHeadBinding {
        let store = &self.runtime.store;
        let binding = RunnerHeadBinding {
            agent_id: self.agent.clone(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode2".into(),
            native_session: "ses_options".into(),
            project_root: self.root().to_string_lossy().into(),
            model: json!({"provider":"openai","model":"gpt-5.6-sol"}),
            plan: plan.value.clone(),
            plan_identity: plan.identity.clone(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store
            .record_rechecked_runner_head_plan_mode(&binding, false, 1, guard, None)
            .unwrap();
        if with_definitions {
            let tools = tool_definitions::for_plan(&plan.value, &plan.tool_definitions).unwrap();
            store
                .seed_runner_head_tool_snapshot(&binding, &tools)
                .unwrap();
        }
        store
            .mark_runner_head_adopted(&self.agent, &plan.identity, 1)
            .unwrap();
        assert_eq!(
            store
                .runner_head_tool_snapshot(&self.agent, 0)
                .unwrap()
                .is_some(),
            with_definitions
        );
        store.runner_head_binding(&self.agent).unwrap().unwrap()
    }

    pub(super) async fn refresh(
        &self,
        binding: &RunnerHeadBinding,
        now: i64,
        mut services: Services,
    ) -> (RefreshAction, Vec<Value>) {
        let accepted = AcceptedHead::load(&self.runtime.store, binding, now).unwrap();
        services.accepted = Some(accepted);
        let plan = self.plan_with(services).await;
        self.send(binding, now, &plan).await
    }

    pub(super) async fn send(
        &self,
        binding: &RunnerHeadBinding,
        now: i64,
        plan: &FetchPlan,
    ) -> (RefreshAction, Vec<Value>) {
        let runner = Runner::default();
        let action = refresh_composed(
            &self.runtime.store,
            binding,
            &runner,
            plan,
            None,
            false,
            now,
        )
        .await
        .unwrap()
        .action;
        (action, runner.0.into_inner().unwrap())
    }

    /// The one plan sent while `absent` is away.
    async fn sent_without(&self, binding: &RunnerHeadBinding, absent: &'static str) -> Value {
        let services = Services {
            absent: vec![absent],
            ..Default::default()
        };
        let (action, mut plans) = self.refresh(binding, START, services).await;
        assert_eq!(action, RefreshAction::Sent, "{absent}");
        assert_eq!(plans.len(), 1, "{absent}");
        let plan = plans.remove(0);
        assert_consistent(&plan);
        plan
    }
}

fn items<'a>(list: &'a Value) -> impl Iterator<Item = &'a Value> {
    list.as_array().into_iter().flatten()
}

fn names(list: &Value) -> BTreeSet<&str> {
    items(list).filter_map(Value::as_str).collect()
}

fn tool_item<'a>(plan: &'a Value, provider: &str) -> Option<&'a Value> {
    items(&plan["tool_items"]).find(|item| item["provider"] == provider)
}

/// The runner compares each provider's answer with its composition entry, so
/// the entry has to hold exactly the direct tools the item asks for.
fn assert_consistent(plan: &Value) {
    assert_eq!(
        plan["composition_digest"],
        json!(jcs_digest(&plan["composition"]).unwrap())
    );
    for item in items(&plan["tool_items"]) {
        let provider = &item["provider"];
        let entry = items(&plan["composition"]["providers"])
            .find(|entry| entry["provider"] == *provider)
            .unwrap_or_else(|| panic!("{provider} has no composition entry"));
        let composed: BTreeSet<_> = items(&entry["tools"])
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        if item["params"]["direct"].is_array() {
            assert_eq!(names(&item["params"]["direct"]), composed, "{provider}");
        }
    }
}

fn assert_same(actual: &Value, expected: &Value, what: &str) {
    for field in expected
        .as_object()
        .unwrap()
        .keys()
        .chain(actual.as_object().unwrap().keys())
    {
        assert_eq!(actual[field], expected[field], "{what}: {field}");
    }
}

fn assert_unchanged(outcome: (RefreshAction, Vec<Value>), accepted: &Value, what: &str) {
    for sent in &outcome.1 {
        assert_same(sent, accepted, what);
    }
    assert_eq!(outcome.0, RefreshAction::Unchanged, "{what}");
    assert!(outcome.1.is_empty(), "{what}");
}

#[tokio::test]
async fn a_restarting_provider_leaves_a_configured_plan_unchanged() {
    for with_definitions in [true, false] {
        let head = configured_head().await;
        let accepted = head.plan_with(Services::default()).await;
        assert_consistent(&accepted.value);
        assert_eq!(
            tool_item(&accepted.value, MEDIA_PROVIDER).unwrap()["params"]["direct"],
            json!([])
        );
        let binding = head.adopt(&accepted, with_definitions);
        for provider in PROVIDERS {
            for now in [START, START + ABSENCE_GRACE_MS - 1] {
                let services = Services {
                    absent: vec![provider],
                    ..Default::default()
                };
                assert_unchanged(
                    head.refresh(&binding, now, services).await,
                    &accepted.value,
                    &format!("{provider} away, definitions={with_definitions}"),
                );
            }
            // Coming back ends this absence before the next one starts.
            assert_unchanged(
                head.refresh(&binding, START, Services::default()).await,
                &accepted.value,
                &format!("{provider} back"),
            );
        }
    }
}

#[tokio::test]
async fn a_restarting_provider_leaves_an_unconfigured_plan_unchanged() {
    let head = catalog_head().await;
    let accepted = head.plan_with(Services::default()).await;
    let selection = HeadSelection::from_plan(&accepted.value).unwrap().unwrap();
    // Its browser runs only in programs, so no tool item names the provider.
    assert!(selection.providers.contains_key("cerebellum"));
    assert!(tool_item(&accepted.value, "cerebellum").is_none());
    let binding = head.adopt(&accepted, true);
    for provider in PROVIDERS {
        let services = Services {
            absent: vec![provider],
            ..Default::default()
        };
        assert_unchanged(
            head.refresh(&binding, START, services).await,
            &accepted.value,
            provider,
        );
    }
}

#[tokio::test]
async fn a_provider_that_does_not_answer_leaves_a_configured_plan_unchanged() {
    let head = configured_head().await;
    let accepted = head.plan_with(Services::default()).await;
    let binding = head.adopt(&accepted, true);
    for provider in [
        "plexus",
        MEDIA_PROVIDER,
        "cerebellum",
        "magic-context",
        "aft",
    ] {
        // An inconclusive probe never ends in a removal.
        for now in [START, START + 10 * ABSENCE_GRACE_MS] {
            let services = Services {
                silent: vec![provider],
                ..Default::default()
            };
            assert_unchanged(
                head.refresh(&binding, now, services).await,
                &accepted.value,
                provider,
            );
        }
    }
}

#[tokio::test]
async fn a_change_made_during_a_restart_is_sent_with_the_absent_provider_intact() {
    for absent in ["plexus", MEDIA_PROVIDER, "aft"] {
        let head = configured_head().await;
        let accepted = head.plan_with(Services::default()).await;
        let binding = head.adopt(&accepted, true);
        head.save(
            "during-restart",
            &[capability("browser.use/v1", false, "cerebellum", &[])],
        );
        let expected = head.plan_with(Services::default()).await.value;
        assert_ne!(expected, accepted.value);
        assert_same(
            &head.sent_without(&binding, absent).await,
            &expected,
            absent,
        );
    }

    let head = configured_head().await;
    let accepted = head.plan_with(Services::default()).await;
    let binding = head.adopt(&accepted, true);
    let new_tool = |absent| Services {
        absent,
        new_repository_tool: Some("new_reader"),
        ..Default::default()
    };
    let expected = head.plan_with(new_tool(vec![])).await.value;
    let (action, plans) = head
        .refresh(&binding, START, new_tool(vec!["plexus"]))
        .await;
    assert_eq!(action, RefreshAction::Sent);
    assert_consistent(&plans[0]);
    assert!(
        names(&tool_item(&plans[0], "aft").unwrap()["params"]["direct"]).contains("new_reader")
    );
    assert_same(&plans[0], &expected, "another provider's new tool");
}

#[tokio::test]
async fn a_provider_leaves_a_configured_plan_after_the_grace_or_a_withdrawal() {
    // Without its repository or context provider this head has no plan at all.
    for provider in ["cerebellum", "plexus", MEDIA_PROVIDER] {
        for withdrawn in [false, true] {
            let head = configured_head().await;
            let accepted = head.plan_with(Services::default()).await;
            let binding = head.adopt(&accepted, true);
            let services = || {
                let mut services = Services::default();
                if withdrawn {
                    services.withdrawn.push(provider);
                } else {
                    services.absent.push(provider);
                }
                services
            };
            let mut now = START;
            if !withdrawn {
                assert_unchanged(
                    head.refresh(&binding, now, services()).await,
                    &accepted.value,
                    provider,
                );
                now += ABSENCE_GRACE_MS;
            }
            let expected = head.plan_with(services()).await.value;
            let (action, plans) = head.refresh(&binding, now, services()).await;
            assert_eq!(action, RefreshAction::Sent, "{provider}");
            assert_consistent(&plans[0]);
            assert_same(&plans[0], &expected, provider);
            assert!(tool_item(&plans[0], provider).is_none(), "{provider}");
            let selection = HeadSelection::from_plan(&plans[0]).unwrap().unwrap();
            assert!(!selection.providers.contains_key(provider));
            assert!(selection.capabilities.values().all(|capability| {
                capability.provider.as_deref() != Some(provider) || capability.tools.is_empty()
            }));
        }
    }
}

#[tokio::test]
async fn a_capability_switched_off_during_a_restart_stays_off() {
    for (provider, tag, tools) in [
        ("aft", "code.edit/v1", &["apply_patch"][..]),
        (
            "aft",
            "aft:code.ast_grep/v1",
            &["ast_grep_search", "ast_grep_replace"][..],
        ),
        (MEDIA_PROVIDER, MEDIA, &MEDIA_TOOLS[..]),
        ("plexus", "web.search/v1", &["web_search"][..]),
        ("cerebellum", "computer.use/v1", &["computer_use"][..]),
    ] {
        let head = configured_head().await;
        let accepted = head.plan_with(Services::default()).await;
        let binding = head.adopt(&accepted, true);
        let before = HeadSelection::from_plan(&accepted.value).unwrap().unwrap();
        assert!(before.contains_tool(provider, tools[0]), "{provider}");
        head.save("switch-off", &[capability(tag, false, provider, &[])]);
        let expected = head.plan_with(Services::default()).await.value;
        let sent = head.sent_without(&binding, provider).await;
        let selection = HeadSelection::from_plan(&sent).unwrap().unwrap();
        for tool in tools {
            assert!(!selection.contains_tool(provider, tool), "{tool}");
        }
        assert_same(&sent, &expected, tag);
    }

    // The last direct tool of a provider takes its item away.
    let head = configured_head().await;
    let accepted = head.plan_with(Services::default()).await;
    let binding = head.adopt(&accepted, true);
    head.save(
        "switch-off",
        &[capability("browser.use/v1", false, "cerebellum", &[])],
    );
    let sent = head.sent_without(&binding, "cerebellum").await;
    assert!(tool_item(&sent, "cerebellum").is_none());
    assert!(!sent.to_string().contains("browser_use\""));
}

#[tokio::test]
async fn a_first_choice_during_a_restart_is_not_undone_by_the_accepted_defaults() {
    let head = catalog_head().await;
    let accepted = head.plan_with(Services::default()).await;
    assert!(tool_item(&accepted.value, "aft").unwrap()["params"]["tools"].is_null());
    let binding = head.adopt(&accepted, true);
    head.save(
        "first-save",
        &[capability("code.edit/v1", false, "aft", &[])],
    );
    let sent = head.sent_without(&binding, "aft").await;
    // Whether the absent provider can filter its tools isn't known, so none of
    // its tools are offered until it answers.
    assert!(tool_item(&sent, "aft").is_none());
    assert!(!items(&sent["composition"]["providers"])
        .flat_map(|entry| items(&entry["tools"]))
        .any(|tool| tool["name"] == "apply_patch"));
}

#[tokio::test]
async fn a_restarting_provider_keeps_its_ability_tool() {
    for delivery in [ConfigurationDelivery::Search, ConfigurationDelivery::Direct] {
        let head = configured_head().await;
        let services = |absent| Services {
            absent,
            ability: Some(delivery),
            ..Default::default()
        };
        let accepted = head.plan_with(services(vec![])).await;
        let selection = HeadSelection::from_plan(&accepted.value).unwrap().unwrap();
        assert!(selection.contains_tool("cerebellum", "ability_use"));
        let binding = head.adopt(&accepted, true);
        assert_unchanged(
            head.refresh(&binding, START, services(vec!["cerebellum"]))
                .await,
            &accepted.value,
            "ability tool",
        );
        let unread = Services {
            ability_unread: true,
            ..services(vec![])
        };
        assert_unchanged(
            head.refresh(&binding, START, unread).await,
            &accepted.value,
            "unread ability tool",
        );
    }
}

/// Compose the plan as a refresh does, plugin skills included.
async fn plan_with_plugins(head: &Head, services: Services) -> (FetchPlan, Guard) {
    let mut input = head.capture();
    let (mut spec, ..) = head.compose_with(&input, false, services).await;
    let scope = prefrontal_base::flow_relay::HeadScope {
        agent_id: head.agent.clone(),
        session_id: "ses_options".into(),
        harness: "opencode2".into(),
        scope_ref: "head-scope".into(),
        scope_epoch: 1,
        attributes: Default::default(),
    };
    head.runtime
        .configure_plugin_pins(&head.agent, &mut input, &mut spec, &scope, head.root())
        .await
        .unwrap();
    (build_plan(&spec).unwrap(), input.guard)
}

/// Service Connections serves both the plugin skills and the searches, so its
/// restart hides both at once.
#[tokio::test]
async fn a_restart_keeps_the_plugin_pins_that_are_still_saved() {
    use crate::agent_configuration::test_support::use_plugin_fixture;

    const PLUGIN: &str = "@cortexkit/plugin-notion";
    const GUIDE: &str = "tool-plugin-cortexkit-notion-v1";
    let head = configured_head().await;
    let pin = |delivery| {
        ConfigurationItemChange::Set(AgentConfigurationItem {
            kind: ConfigurationItemKind::Plugin,
            item_id: PLUGIN.into(),
            incarnation: None,
            checked: true,
            delivery: Some(delivery),
            served_by: None,
            unticked_tools: None,
            settings: None,
        })
    };
    head.save("pin-plugin", &[pin(ConfigurationDelivery::Pinned)]);
    let served = use_plugin_fixture(|request| {
        Ok(match request["method"].as_str().unwrap() {
            "plugin_access.list" => json!({"result":{"plugins":[{
                "package":PLUGIN,"tag":"plugin:cortexkit.notion/v1","title":"Notion","state":"granted"
            }]}}),
            "plugin_access.get" => json!({"result":{"state":"granted"}}),
            "plugin_skills.list" => json!({"result":{"revision":"fixture","skills":[{
                "id":"guide","name":"guide","title":"Notion guide","description":"Example","guide":true,
                "source":{"kind":"plugin_package","package":PLUGIN,"plugin_title":"Notion"},
            }],"unavailable_sources":[]}}),
            other => panic!("composing a plan must not call {other}"),
        })
    });
    let (accepted, guard) = plan_with_plugins(&head, Services::default()).await;
    let pins = |plan: &Value| {
        HeadSelection::from_plan(plan)
            .unwrap()
            .unwrap()
            .pinned_plugins
    };
    assert_eq!(
        pins(&accepted.value),
        BTreeMap::from([(GUIDE.into(), "Notion guide".into())])
    );
    let binding = head.adopt_with(&accepted, true, Some(&guard));
    drop(served);

    let _offline = use_plugin_fixture(|_| Err("not running".into()));
    let restarting = || Services {
        absent: vec!["plexus"],
        accepted: Some(AcceptedHead::load(&head.runtime.store, &binding, START).unwrap()),
        ..Default::default()
    };
    let (plan, _) = plan_with_plugins(&head, restarting()).await;
    assert_unchanged(
        head.send(&binding, START, &plan).await,
        &accepted.value,
        "plexus and its plugin skills away",
    );

    head.save("unpin-plugin", &[pin(ConfigurationDelivery::Search)]);
    let (plan, _) = plan_with_plugins(&head, restarting()).await;
    let (action, plans) = head.send(&binding, START, &plan).await;
    assert_eq!(action, RefreshAction::Sent);
    assert_consistent(&plans[0]);
    assert!(pins(&plans[0]).is_empty());
    for part in ["tool_items", "composition"] {
        assert_eq!(plans[0][part], accepted.value[part], "{part}");
    }
}
