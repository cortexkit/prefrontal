use super::*;
use crate::agent_configuration::{ReadRequest, ReadTarget};
use crate::persona_selection_test_support::catalog_fixture;
use prefrontal_base::fetch_plan::head_tool_groups::{Selection, GROUPS, MEETINGS};
use prefrontal_base::persona::manifest::{CapabilityDelivery, PersonaNeed};
use prefrontal_core_store::agent_configuration::ConfigurationItemChange;

mod tool_choices;

const BASE: &str = "@cortexkit/persona-base";
const CTO: &str = "@cortexkit/persona-cto";
const CHAT: &str = "wernicke:chat.reply/v1";
const CHAT_PROVIDER: &str = "wernicke";
const BASE_PROMPT: &[u8] =
    include_bytes!("../../fixtures/personas-1216-release/persona-base/PROMPT.md");
const CTO_PROMPT: &[u8] =
    include_bytes!("../../fixtures/personas-1215-clevel-release/persona-cto/PROMPT.md");

const BASE_131: &str = r#"{
  "schema": "ck-package/v1",
  "name": "@cortexkit/persona-base",
  "version": "1.3.1",
  "kind": "persona",
  "summary": "The shared Alfonso persona: identity, replies, working habits, and coordination with the user and other agents.",
  "license": "MIT",
  "source": "https://github.com/cortexkit/prefrontal",
  "requires": {
    "capabilities": [],
    "packages": {
      "@cortexkit/flow-remind-at": "^6.0.0",
      "@cortexkit/flow-board-tidy": "^5.0.0"
    }
  },
  "files": [
    {
      "path": "PROMPT.md",
      "sha256": "7e68217b49ad890d3a7ca0d6e3ec1927f00f0e02888343b9271fb14b6a4cd867",
      "bytes": 19646
    }
  ],
  "body": {
    "prompt": "PROMPT.md",
    "capabilities": [
      {"capability": "magic-context:archive.search/v1", "need": "mandatory"},
      {"capability": "magic-context:context.reduce/v1", "need": "mandatory"},
      {"capability": "magic-context:history.expand/v1", "need": "mandatory"},
      {"capability": "magic-context:memory.write/v1", "need": "mandatory"},
      {"capability": "magic-context:notes/v1", "need": "mandatory"},
      {"capability": "basal:codemode/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "basal:flow.manage/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "browser.use/v1", "need": "recommended", "delivery": "pinned"},
      {"capability": "computer.use/v1", "need": "recommended", "delivery": "pinned"},
      {"capability": "web.search/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "colliculus:media/v1", "need": "recommended", "delivery": "search"}
    ],
    "flows": [
      {"flow": "@cortexkit/flow-board-tidy", "need": "mandatory"},
      {"flow": "@cortexkit/flow-remind-at", "need": "mandatory"}
    ],
    "skills": [],
    "implements": ["prefrontal/persona@1"],
    "routing": {"iq": 100, "eq": 90},
    "activation": [
      {"target": "agent", "contexts": [{"model_family": "any", "harness": "any"}]}
    ],
    "options": [
      {
        "id": "reply_style",
        "title": "Replies",
        "values": [
          {"id": "while_working", "title": "Answers while working", "message_tool": "say"},
          {"id": "end_of_turn", "title": "Answers at the end of the turn", "message_tool": "notify"}
        ],
        "default": "while_working"
      }
    ]
  }
}"#;

const BASE_140: &str = r#"{
  "schema": "ck-package/v1",
  "name": "@cortexkit/persona-base",
  "version": "1.4.0",
  "kind": "persona",
  "summary": "The shared Alfonso persona: identity, replies, working habits, and coordination with the user and other agents.",
  "license": "MIT",
  "source": "https://github.com/cortexkit/prefrontal",
  "requires": {
    "capabilities": [],
    "packages": {
      "@cortexkit/flow-remind-at": "^6.0.0",
      "@cortexkit/flow-board-tidy": "^5.0.0"
    }
  },
  "files": [
    {
      "path": "PROMPT.md",
      "sha256": "7e68217b49ad890d3a7ca0d6e3ec1927f00f0e02888343b9271fb14b6a4cd867",
      "bytes": 19646
    }
  ],
  "body": {
    "prompt": "PROMPT.md",
    "capabilities": [
      {"capability": "magic-context:archive.search/v1", "need": "mandatory"},
      {"capability": "magic-context:context.reduce/v1", "need": "mandatory"},
      {"capability": "magic-context:history.expand/v1", "need": "mandatory"},
      {"capability": "magic-context:memory.write/v1", "need": "mandatory"},
      {"capability": "magic-context:notes/v1", "need": "mandatory"},
      {"capability": "basal:codemode/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "basal:flow.manage/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "browser.use/v1", "need": "recommended", "delivery": "pinned"},
      {"capability": "computer.use/v1", "need": "recommended", "delivery": "pinned"},
      {"capability": "web.search/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "colliculus:media/v1", "need": "recommended", "delivery": "search"},
      {"capability": "prefrontal:work/v1", "need": "mandatory"},
      {"capability": "prefrontal:board/v1", "need": "mandatory"},
      {"capability": "prefrontal:ask/v1", "need": "mandatory"},
      {"capability": "prefrontal:rooms/v1", "need": "mandatory"},
      {"capability": "prefrontal:peers/v1", "need": "mandatory"},
      {"capability": "prefrontal:athena/v1", "need": "mandatory"},
      {"capability": "prefrontal:hire/v1", "need": "mandatory"},
      {"capability": "prefrontal:inbox/v1", "need": "mandatory"},
      {"capability": "prefrontal:knowhow.read/v1", "need": "mandatory"},
      {"capability": "prefrontal:review/v1", "need": "mandatory"},
      {"capability": "prefrontal:sidekick.research/v1", "need": "mandatory"},
      {"capability": "prefrontal:notify/v1", "need": "mandatory"},
      {"capability": "prefrontal:head_program_tools/v1", "need": "mandatory"},
      {"capability": "prefrontal:say/v1", "need": "mandatory"},
      {"capability": "wernicke:chat.reply/v1", "need": "recommended", "delivery": "direct"}
    ],
    "flows": [
      {"flow": "@cortexkit/flow-board-tidy", "need": "mandatory"},
      {"flow": "@cortexkit/flow-remind-at", "need": "mandatory"}
    ],
    "skills": [],
    "implements": ["prefrontal/persona@1"],
    "routing": {"iq": 100, "eq": 90},
    "activation": [
      {"target": "agent", "contexts": [{"model_family": "any", "harness": "any"}]}
    ],
    "options": [
      {
        "id": "reply_style",
        "title": "Replies",
        "values": [
          {"id": "while_working", "title": "Answers while working", "message_tool": "say"},
          {"id": "end_of_turn", "title": "Answers at the end of the turn", "message_tool": "notify"}
        ],
        "default": "while_working"
      }
    ]
  }
}"#;

const CTO_102: &str = r#"{
  "schema": "ck-package/v1",
  "name": "@cortexkit/persona-cto",
  "version": "1.0.2",
  "kind": "persona",
  "summary": "A workspace CTO Alfonso: keeps technical direction, contracts and releases coherent across projects.",
  "license": "MIT",
  "source": "https://github.com/cortexkit/prefrontal",
  "requires": {
    "capabilities": [],
    "packages": {
      "@cortexkit/persona-base": "^1.2.0",
      "@cortexkit/flow-daily-check-in": "^2.0.0"
    }
  },
  "files": [
    {
      "path": "PROMPT.md",
      "sha256": "59e82a7d7446922e1fe59b0a7bb8945725a9581b18cce957988bfb81384e13a6",
      "bytes": 2187
    }
  ],
  "body": {
    "prompt": "PROMPT.md",
    "extends": "@cortexkit/persona-base",
    "capabilities": [
      {"capability": "code.read/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "code.search/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "code.outline/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "code.files/v1", "need": "recommended", "delivery": "direct"},
      {"capability": "code.search.public/v1", "need": "recommended", "delivery": "direct"}
    ],
    "flows": [{"flow": "@cortexkit/flow-daily-check-in", "need": "recommended"}],
    "skills": [],
    "implements": ["prefrontal/persona@1"],
    "routing": {"iq": 100, "eq": 90},
    "activation": [
      {"target": "agent", "contexts": [{"model_family": "any", "harness": "any"}]}
    ]
  }
}"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    Base,
    SavedMediaOff,
    Cto,
}

impl Scenario {
    fn persona(self) -> &'static str {
        if self == Self::Cto {
            CTO
        } else {
            BASE
        }
    }
}

struct Observation {
    snapshot: Value,
    groups: Selection,
    deliveries: BTreeMap<String, String>,
    chat_requests: Vec<Value>,
}

fn release_pins(root: &Path, base: &str, scenario: Scenario) -> Vec<Value> {
    let mut pins = vec![package_pin_from_bytes(
        root,
        base.as_bytes(),
        BASE_PROMPT,
        scenario != Scenario::Cto,
    )];
    if scenario == Scenario::Cto {
        pins.push(package_pin_from_bytes(
            root,
            CTO_102.as_bytes(),
            CTO_PROMPT,
            true,
        ));
    }
    for (name, version) in [
        ("@cortexkit/flow-board-tidy", "5.0.0"),
        ("@cortexkit/flow-remind-at", "6.0.0"),
    ]
    .into_iter()
    .chain((scenario == Scenario::Cto).then_some(("@cortexkit/flow-daily-check-in", "2.0.0")))
    {
        pins.push(json!({"name":name,"kind":"flow","version":version,
            "root":false,"incarnation":"41".repeat(16),
            "manifest_sha256":"11".repeat(32),"archive_sha256":"22".repeat(32),
            "publisher_fingerprint":"03".repeat(32)}));
    }
    if base == BASE_140 {
        // A replacement package gets a new value for its `incarnation` field;
        // keeping the old value would make the catalog fixture retain the old root pin.
        for pin in &mut pins {
            pin["incarnation"] = json!("42".repeat(16));
        }
    }
    pins
}

fn assert_installed(
    catalog: &crate::persona_selection_test_support::CatalogFixture,
    scenario: Scenario,
    version: &str,
) {
    let installed = catalog.consumer.installed_packages();
    let pins: Vec<_> = installed
        .pins()
        .map(|pin| {
            json!({"name":pin.name,"version":pin.version,"root":pin.root,
                   "incarnation":pin.incarnation})
        })
        .collect();
    assert_eq!(
        installed
            .persona_pin(scenario.persona())
            .map(|pin| pin.version.as_str()),
        Some(version),
        "{pins:?}"
    );
    assert!(
        installed.persona(scenario.persona()).is_some(),
        "{} has a pin but no validated material: {pins:?}",
        scenario.persona()
    );
}

async fn publish_release(
    catalog: &crate::persona_selection_test_support::CatalogFixture,
    pins: &[Value],
) {
    let personas: Vec<_> = pins
        .iter()
        .filter(|pin| pin["kind"] == "persona")
        .cloned()
        .collect();
    let checked = catalog
        .consumer
        .internal(
            Some(&subc_protocol::Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            prefrontal_base::catalog_consumer::CHECK_OP,
            json!({"plan_id":"persona-base-release-check", "packages":personas}),
        )
        .await
        .unwrap();
    assert_eq!(checked["ok"], true, "{checked}");
    catalog.publish(3, pins).await;
}

async fn select_persona(
    head: &Head,
    catalog: &crate::persona_selection_test_support::CatalogFixture,
    scenario: Scenario,
) {
    let installed = catalog.consumer.installed_packages();
    let persona = scenario.persona();
    let incarnation = installed
        .persona_pin(persona)
        .unwrap_or_else(|| panic!("{persona} must be installed"))
        .incarnation
        .as_deref()
        .unwrap();
    head.runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &head.agent,
            persona_id: persona,
            persona_incarnation: Some(incarnation),
            expected_revision: 0,
            updated_at_ms: 20,
            updated_by: ConfigurationActor::System,
            request_key: "select-persona-base-release",
            changes: &[],
        })
        .unwrap();
}

fn save_choices(head: &Head, scenario: Scenario, style: &str) {
    if scenario != Scenario::SavedMediaOff && style == "while_working" {
        return;
    }
    let input = head.capture();
    let current = input.saved.as_ref();
    let media_off = [ConfigurationItemChange::Set(choice(
        MEDIA,
        false,
        ConfigurationDelivery::Search,
        MEDIA_PROVIDER,
        &[],
    ))];
    let changes: &[ConfigurationItemChange] = if scenario == Scenario::SavedMediaOff {
        &media_off
    } else {
        &[]
    };
    let options = if style == "while_working" {
        BTreeMap::new()
    } else {
        BTreeMap::from([("reply_style".into(), style.into())])
    };
    head.runtime
        .store
        .apply_agent_configuration_with_options(
            ApplyAgentConfiguration {
                agent_id: &head.agent,
                persona_id: scenario.persona(),
                persona_incarnation: current.and_then(|row| row.persona_incarnation.as_deref()),
                expected_revision: current.map_or(0, |row| row.revision),
                updated_at_ms: current.map_or(21, |row| row.updated_at_ms + 1),
                updated_by: ConfigurationActor::Person,
                request_key: "save-persona-base-release-choices",
                changes,
            },
            &options,
            &|| Ok(()),
        )
        .unwrap();
}

async fn observe(head: &Head) -> Observation {
    let input = head.capture();
    let groups = input.head_tool_groups(true).unwrap();
    let (spec, plan, routes, text) = head.compose(&input, false).await;
    let selection = HeadSelection::from_plan(&plan.value).unwrap();
    let direct: BTreeSet<_> = plan.tool_names.iter().map(String::as_str).collect();
    let mut deliveries = BTreeMap::new();
    for provider in plan.value["composition"]["providers"].as_array().unwrap() {
        for tool in provider["tools"].as_array().unwrap() {
            let name = tool["name"].as_str().unwrap();
            let delivery = if direct.contains(name) {
                "direct"
            } else {
                selection
                    .as_ref()
                    .and_then(|selection| {
                        selection.capabilities.values().find_map(|capability| {
                            capability
                                .tools
                                .contains(name)
                                .then_some(match capability.delivery {
                                    ConfigurationDelivery::Direct => "direct",
                                    ConfigurationDelivery::Pinned => "pinned",
                                    ConfigurationDelivery::Search => "search",
                                })
                        })
                    })
                    .unwrap_or_else(|| panic!("{name} must have a delivery in the plan"))
            };
            assert_eq!(deliveries.insert(name.into(), delivery.into()), None);
        }
    }
    // Deferred tools have no direct composition entry. Their selected
    // capability is the plan's record of their pinned/search delivery.
    for capability in selection
        .iter()
        .flat_map(|selection| selection.capabilities.values())
    {
        let delivery = match capability.delivery {
            ConfigurationDelivery::Direct => "direct",
            ConfigurationDelivery::Pinned => "pinned",
            ConfigurationDelivery::Search => "search",
        };
        for name in &capability.tools {
            if let Some(existing) = deliveries.insert(name.clone(), delivery.into()) {
                assert_eq!(existing, delivery, "{name}");
            }
        }
    }
    // Parallel installations generate different agent ids; the persona text is
    // otherwise rendered with identical inputs.
    let text = text.replace(&head.agent, "<agent>");
    let snapshot = snapshot(&spec, &plan, &routes, &text);
    let chat_requests = head
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, _)| module == CHAT_PROVIDER)
        .map(|(_, request)| request.clone())
        .collect();
    Observation {
        snapshot,
        groups,
        deliveries,
        chat_requests,
    }
}

fn normalized_without_chat(snapshot: &Value) -> Value {
    let mut normalized = snapshot.clone();
    normalized["plan"]["composition_digest"] = Value::Null;
    normalized["plan"]["tool_items"]
        .as_array_mut()
        .unwrap()
        .retain(|item| item["provider"] != CHAT_PROVIDER);
    normalized["plan"]["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .retain(|provider| provider["provider"] != CHAT_PROVIDER);
    for item in normalized["plan"]["system_text_items"]
        .as_array_mut()
        .unwrap()
    {
        if let Some(params) = item["params"].as_object_mut() {
            params.remove("options_revision");
            if let Some(selection) = params
                .get_mut(prefrontal_base::fetch_plan::head_selection::PARAM)
                .and_then(Value::as_object_mut)
            {
                if let Some(capabilities) = selection
                    .get_mut("capabilities")
                    .and_then(Value::as_object_mut)
                {
                    capabilities.remove(CHAT);
                }
                if let Some(providers) = selection
                    .get_mut("providers")
                    .and_then(Value::as_object_mut)
                {
                    providers.remove(CHAT_PROVIDER);
                }
            }
        }
    }
    normalized["provider_tools"]
        .as_array_mut()
        .unwrap()
        .retain(|provider| provider["provider"] != CHAT_PROVIDER);
    normalized["tool_definitions"]
        .as_object_mut()
        .unwrap()
        .remove("chat_reply");
    normalized["program_routes"]
        .as_array_mut()
        .unwrap()
        .retain(|route| route["tool"] != "chat_reply");
    normalized
}

fn assert_upgrade_tool_changes(
    old: &Observation,
    new: &Observation,
    scenario: Scenario,
    style: &str,
) {
    let label = format!("{scenario:?}/{style}");
    assert!(old.groups.protected, "{label}");
    assert!(!new.groups.protected, "{label}");
    // Persona-base 1.4.0 doesn't declare meetings, and protected heads never
    // select them.
    let all_groups: BTreeSet<_> = GROUPS
        .iter()
        .map(|(tag, _)| *tag)
        .filter(|tag| *tag != MEETINGS)
        .collect();
    assert_eq!(old.groups.selected, all_groups, "{label}");
    assert_eq!(new.groups.selected, all_groups, "{label}");
    assert_eq!(old.groups.unticked, new.groups.unticked, "{label}");
    assert_eq!(old.groups.omitted_tools(true).count(), 0, "{label}");
    assert_eq!(new.groups.omitted_tools(true).count(), 0, "{label}");

    let (selected_message, other_message) = if style == "while_working" {
        ("say", "notify")
    } else {
        ("notify", "say")
    };
    for observation in [old, new] {
        assert_eq!(
            observation
                .deliveries
                .get(selected_message)
                .map(String::as_str),
            Some("direct"),
            "{label}"
        );
        assert!(
            !observation.deliveries.contains_key(other_message),
            "{label}: {other_message} must not be served"
        );
        assert_eq!(
            observation
                .deliveries
                .get("browser_use")
                .map(String::as_str),
            Some("pinned"),
            "{label}"
        );
        assert_eq!(
            observation.deliveries.get("web_search").map(String::as_str),
            Some("direct"),
            "{label}"
        );
        if scenario != Scenario::SavedMediaOff && style == "end_of_turn" {
            assert_eq!(
                observation
                    .deliveries
                    .get("generate_image")
                    .map(String::as_str),
                Some("search"),
                "{label}"
            );
        }
    }

    // An untouched head does not take new tools, preserving its prompt cache.
    // A saved reply option or media choice runs the full provider selection.
    let expects_chat = scenario == Scenario::SavedMediaOff || style == "end_of_turn";
    assert!(!old.deliveries.contains_key("chat_reply"), "{label}");
    assert_eq!(
        new.deliveries.get("chat_reply").map(String::as_str),
        expects_chat.then_some("direct"),
        "{label}"
    );
    let old_chat_route = old.snapshot["program_routes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|route| route["tool"] == "chat_reply");
    let new_chat_route = new.snapshot["program_routes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|route| route["tool"] == "chat_reply");
    assert_eq!(old_chat_route, new_chat_route, "{label}");
    let chat_provider = new.snapshot["plan"]["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == CHAT_PROVIDER);
    assert_eq!(chat_provider.is_some(), expects_chat, "{label}");
    if let Some(provider) = chat_provider {
        assert_eq!(
            provider["tools"],
            json!([{"name":"chat_reply","capabilities":["chat.reply/v1","tool.view/v1",CHAT]}])
        );
    }

    let old_deliveries = old.deliveries.clone();
    let mut new_deliveries = new.deliveries.clone();
    if expects_chat {
        assert_eq!(
            new_deliveries.remove("chat_reply").as_deref(),
            Some("direct")
        );
    }
    assert_eq!(old_deliveries, new_deliveries, "{label}");
    if scenario == Scenario::SavedMediaOff {
        for tool in MEDIA_TOOLS {
            assert!(!old.deliveries.contains_key(tool), "{label}: {tool}");
            assert!(!new.deliveries.contains_key(tool), "{label}: {tool}");
        }
    }
    assert_eq!(
        normalized_without_chat(&old.snapshot),
        normalized_without_chat(&new.snapshot),
        "{label}: removing chat_reply and the revision stamp must leave identical plans, routes, and text"
    );
}

async fn observe_release(base: &str, scenario: Scenario, style: &str) -> Observation {
    let mut head = Head::new("swe-head");
    head.chat_reply = true;
    let catalog = catalog_fixture(&head.runtime, head.root());
    publish_release(&catalog, &release_pins(head.root(), base, scenario)).await;
    let version = if scenario == Scenario::Cto {
        "1.0.2"
    } else if base == BASE_140 {
        "1.4.0"
    } else {
        "1.3.1"
    };
    assert_installed(&catalog, scenario, version);
    select_persona(&head, &catalog, scenario).await;
    save_choices(&head, scenario, style);
    let input = head.capture();
    assert_eq!(input.configured.persona.id, scenario.persona());
    assert_eq!(input.configured.persona.version.as_deref(), Some(version));
    let payload: SourceRevisionPayload =
        serde_json::from_str(&input.guard.persona.as_ref().unwrap().payload_json).unwrap();
    let pin = payload.catalog_pin.unwrap();
    let base_version = if base == BASE_140 { "1.4.0" } else { "1.3.1" };
    assert!(pin
        .chain
        .iter()
        .chain(std::iter::once(&pin.head))
        .any(|package| package.name == BASE && package.version == base_version));
    if scenario == Scenario::SavedMediaOff {
        let saved = input.saved.as_ref().unwrap();
        assert!(
            saved
                .items
                .iter()
                .any(|item| item.item_id == MEDIA && !item.checked),
            "the 1.3.1 opt-out must be supplied to the upgraded plan"
        );
    }
    observe(&head).await
}

#[tokio::test]
async fn base_140_preserves_tools_and_adds_chat_only_after_a_save() {
    for scenario in [Scenario::Base, Scenario::SavedMediaOff, Scenario::Cto] {
        for style in ["while_working", "end_of_turn"] {
            let old = observe_release(BASE_131, scenario, style).await;
            let new = observe_release(BASE_140, scenario, style).await;
            assert_upgrade_tool_changes(&old, &new, scenario, style);
        }
    }
}

#[tokio::test]
async fn saving_an_untouched_base_140_head_admits_chat_reply() {
    let mut head = Head::new("swe-head");
    head.chat_reply = true;
    let catalog = catalog_fixture(&head.runtime, head.root());
    publish_release(
        &catalog,
        &release_pins(head.root(), BASE_140, Scenario::Base),
    )
    .await;
    select_persona(&head, &catalog, Scenario::Base).await;
    let before = observe(&head).await;
    assert!(!before.deliveries.contains_key("chat_reply"));

    let input = head.capture();
    let current = input.saved.as_ref();
    head.runtime
        .store
        .apply_agent_configuration_with_options(
            ApplyAgentConfiguration {
                agent_id: &head.agent,
                persona_id: BASE,
                persona_incarnation: current.and_then(|row| row.persona_incarnation.as_deref()),
                expected_revision: current.map_or(0, |row| row.revision),
                updated_at_ms: current.map_or(21, |row| row.updated_at_ms + 1),
                updated_by: ConfigurationActor::Person,
                request_key: "save-untouched-base-140",
                changes: &[],
            },
            &BTreeMap::new(),
            &|| Ok(()),
        )
        .unwrap();
    let saved = head.capture();
    assert_eq!(
        saved.saved.as_ref().map(|row| row.updated_by),
        Some(ConfigurationActor::Person)
    );
    assert!(saved
        .configured
        .lists
        .capabilities
        .iter()
        .any(|capability| capability.capability == CHAT
            && capability.need == PersonaNeed::Recommended
            && capability.default_delivery == CapabilityDelivery::Direct));
    let after = observe(&head).await;
    assert_eq!(
        after.deliveries.get("chat_reply").map(String::as_str),
        Some("direct"),
        "Wernicke requests: {:?}",
        after.chat_requests
    );
    assert_eq!(
        after.chat_requests.last(),
        Some(&json!({"params":{"tools":["chat_reply"],"direct":["chat_reply"]}}))
    );
    for observation in [&before, &after] {
        assert!(!observation.groups.protected);
        assert_eq!(
            observation.groups.selected,
            GROUPS
                .iter()
                .map(|(tag, _)| *tag)
                .filter(|tag| *tag != MEETINGS)
                .collect()
        );
        assert_eq!(
            observation.deliveries.get("say").map(String::as_str),
            Some("direct")
        );
        assert!(!observation.deliveries.contains_key("notify"));
    }
}

/// The persona's board group alone decides the board tool and the Board
/// section: a persona that declares the group gets both, and one that leaves
/// it out gets neither. (The `board.enabled` setting that once overrode this
/// is removed.)
#[tokio::test]
async fn the_board_group_alone_decides_the_board_tool_and_section() {
    use prefrontal_base::fetch_plan::head_tool_groups::BOARD;
    let board_line = "      {\"capability\": \"prefrontal:board/v1\", \"need\": \"mandatory\"},\n";
    let without_board = BASE_140.replace(board_line, "");
    assert_ne!(without_board, BASE_140);
    for (base, board) in [(BASE_140, true), (without_board.as_str(), false)] {
        let head = Head::new("swe-head");
        let catalog = catalog_fixture(&head.runtime, head.root());
        publish_release(&catalog, &release_pins(head.root(), base, Scenario::Base)).await;
        assert_installed(&catalog, Scenario::Base, "1.4.0");
        select_persona(&head, &catalog, Scenario::Base).await;
        let observation = observe(&head).await;
        assert!(!observation.groups.protected);
        assert_eq!(observation.groups.selected.contains(BOARD), board);
        assert_eq!(observation.deliveries.contains_key("board"), board);
        assert_eq!(
            observation.snapshot["system_text"]
                .as_str()
                .unwrap()
                .contains("\n## Board\n"),
            board
        );
    }
}

fn listed_capability<'a>(page: &'a Value, tag: &str) -> Option<&'a Value> {
    page["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["tag"] == tag)
}

#[tokio::test]
async fn base_140_is_accepted_by_configuration_and_persona_preview() {
    let old_head = Head::new("swe-head");
    let old_catalog = catalog_fixture(&old_head.runtime, old_head.root());
    publish_release(
        &old_catalog,
        &release_pins(old_head.root(), BASE_131, Scenario::Base),
    )
    .await;
    select_persona(&old_head, &old_catalog, Scenario::Base).await;
    let old_input = old_head.capture();

    let new_head = Head::new("swe-head");
    let new_catalog = catalog_fixture(&new_head.runtime, new_head.root());
    publish_release(
        &new_catalog,
        &release_pins(new_head.root(), BASE_140, Scenario::Base),
    )
    .await;
    assert_installed(&new_catalog, Scenario::Base, "1.4.0");
    select_persona(&new_head, &new_catalog, Scenario::Base).await;
    let new_input = new_head.capture();
    let offer = crate::agent_configuration::persona::offer(
        &old_input.configured.lists,
        &new_input.configured.lists,
        Some("1.4.0"),
    );

    let request: ReadTarget = serde_json::from_value(json!({"personaId": BASE})).unwrap();
    let persona_page = match request {
        ReadTarget::Persona { .. } => new_head
            .runtime
            .read_persona_configuration(BASE)
            .await
            .unwrap(),
        ReadTarget::Agent(_) | ReadTarget::NewPersona { .. } => {
            panic!("personaId must select the persona preview")
        }
    };
    assert_eq!(
        persona_page["persona"],
        json!({"id": BASE, "version": "1.4.0", "title": BASE})
    );
    let agent_page = new_head
        .runtime
        .read_agent_configuration(ReadRequest {
            agent_id: new_head.agent.clone(),
        })
        .await
        .unwrap();
    assert_eq!(agent_page["persona"]["version"], "1.4.0");
    for page in [&persona_page, &agent_page] {
        for (tag, _) in GROUPS {
            assert!(listed_capability(page, tag).is_none(), "{tag}: {page}");
            assert!(page["other"]["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .all(|row| row["tag"] != *tag));
        }
        let chat = listed_capability(page, CHAT).unwrap_or_else(|| panic!("chat row: {page}"));
        assert_eq!(chat["need"], "recommended");
        assert_eq!(chat["checked"], true);
        assert_eq!(chat["locked"], false);
        assert_eq!(chat["delivery"], "direct");
        assert_eq!(chat["state"], "provider_missing");
        let replies = page["options"]
            .as_array()
            .unwrap()
            .iter()
            .find(|option| option["id"] == "reply_style")
            .unwrap();
        assert_eq!(replies["value"], "while_working");
        assert_eq!(replies["values"].as_array().unwrap().len(), 2);
    }

    assert_eq!(offer["mandatory"], json!([]));
    assert_eq!(
        offer["suggested"],
        json!([{"kind":"capability", "id":CHAT}])
    );
    assert_eq!(offer["dropped"], json!([]));

    let fork = new_head
        .runtime
        .dispatch_persona_authoring(
            crate::persona_authoring::SAVE,
            json!({"request_key":"preview-base-140", "slug":"preview-base-140",
                   "from":{"name":BASE,"version":"1.4.0"}}),
        )
        .unwrap();
    let preview = new_head
        .runtime
        .dispatch_persona_authoring(
            crate::persona_authoring::PREVIEW,
            json!({
                "digest":fork["digest"], "option_values":{"reply_style":"end_of_turn"},
                "context":{
                    "model":{"provider":"openai","id":"gpt-5","variant":"default"},
                    "harness":{"id":"broca","capabilities":{"steer_native":false,"enqueue_native":true}},
                    "config":{"tools":{"mode":"work"},"board":{"enabled":true},"athena":{"enabled":false},
                              "status_line":{"gh":false},"substrates":{"default":"broca","workloads":{}}},
                    "tools":{}, "mcp":{}
                }
            }),
        )
        .unwrap();
    assert_eq!(preview["errors"], json!([]));
    assert!(preview["instructions"].is_string(), "{preview}");
    assert!(preview["referenced"]
        .as_array()
        .unwrap()
        .contains(&json!("reply_style")));
    assert_eq!(preview["unreferenced"], json!([]));
}
