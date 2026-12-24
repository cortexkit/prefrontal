use std::path::Path;

use cortexkit_role_tool_provider::catalog::CatalogAnswer;
use serde_json::{json, Value};

use super::*;
use core_module::fetch_plan::plan::{build_plan, PlanItem, PlanSpec, ToolItem, CORE_PROVIDER};
use core_module::forwarding_provider::{answer_catalog, ServedTools};

/// A daemon catalog whose Cerebellum entry serves `browser_use` and
/// `computer_use`, from the forwarding catalog's own vector.
pub(super) fn modules() -> Vec<Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/core-forwarding-catalog-v1/cerebellum-catalog-entry.json");
    vec![serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()]
}

fn names(answer: &Value) -> Vec<String> {
    let answer: CatalogAnswer = serde_json::from_value(answer.clone()).unwrap();
    answer.tools.iter().map(|tool| tool.name.clone()).collect()
}

fn catalog(arguments: Value) -> Value {
    answer_catalog(&arguments, &enabled_tools(&modules())).unwrap()
}

pub(super) fn enabled_tools(modules: &[Value]) -> ServedTools {
    ServedTools::from_catalog_modules(modules)
}

fn configured_runner_catalog(config: Value) -> Value {
    let item = core_tool_item();
    answer_catalog(
        &json!({"preset": item.preset, "params": Value::Object(item.params)}),
        &enabled_tools(&modules()).with_runner_head_config(config),
    )
    .unwrap()
}

/// The runner-head catalog of a head whose persona selects every group,
/// meetings included.
fn runner_catalog() -> Value {
    let mut item = core_tool_item();
    item.params.insert(MEETINGS_PARAM.into(), json!(true));
    catalog(json!({"preset": item.preset, "params": Value::Object(item.params)}))
}

#[test]
fn default_runner_head_catalog_omits_meeting_tools() {
    let config = core_module::core_config::schema::managed_schema().defaults();
    let answer = configured_runner_catalog(config);
    let served = names(&answer);
    for name in MEETING_TOOLS {
        assert!(
            !served.iter().any(|served| served == name),
            "{name} needs the meetings group"
        );
        assert!(
            !handles(name, &answer),
            "{name} must also refuse stale calls"
        );
    }
    assert_plugin_parity(&served);
}

fn assert_plugin_parity(served: &[String]) {
    // `say` is served only to heads whose persona names it, never by default,
    // and meeting tools only to heads whose plan asks for them.
    let offered = TOOLS
        .iter()
        .copied()
        .filter(|tool| *tool != "say" && !MEETING_TOOLS.contains(tool))
        .map(str::to_owned)
        .collect();
    assert_eq!(
        served,
        core_module::persona::tool_surface::tool_surface(offered)
    );
}

#[test]
fn runner_head_machines_is_opt_in_and_never_served_by_worker_or_reader_presets() {
    use core_module::core_config::{applied::fixtures::view, AppliedSettings};

    let settings = AppliedSettings::new();
    let served = |effective: Value| {
        enabled_tools(&modules())
            .with_runner_head_remote_tools(settings.allows_remote_tools(&effective))
            .with_runner_head_config(effective)
    };
    let answer =
        |preset, tools: &ServedTools| answer_catalog(&json!({"preset":preset}), tools).unwrap();
    let unset = answer(PRESET, &served(settings.latest(None).unwrap()));
    settings.publish(view(Some(json!({"remote_tools":{"enabled":false}})), None));
    let off = answer(PRESET, &served(settings.latest(None).unwrap()));
    assert_eq!(
        serde_json::to_vec(&off).unwrap(),
        serde_json::to_vec(&unset).unwrap()
    );
    assert!(!handles(MACHINES, &off));

    let user_on = json!({"remote_tools":{"enabled":true}});
    settings.publish(view(Some(user_on.clone()), None));
    let enabled = served(settings.latest(None).unwrap());
    let on = answer(PRESET, &enabled);
    assert!(handles(MACHINES, &on));
    assert_eq!(
        names(&on)
            .into_iter()
            .filter(|name| name != MACHINES)
            .collect::<Vec<_>>(),
        names(&off)
    );
    assert!(validate(MACHINES, &json!({})).is_ok());
    assert!(validate(MACHINES, &json!({"machine":"Laptop"})).is_err());
    for preset in ["head", "worker", "reader"] {
        assert!(!handles(MACHINES, &answer(preset, &enabled)), "{preset}");
    }

    let root = Path::new("/project");
    settings.bind_project(root, "p");
    settings.publish(view(
        Some(user_on),
        Some(("p", json!({"remote_tools":{"enabled":false}}))),
    ));
    let opted_out = answer(PRESET, &served(settings.latest(Some(root)).unwrap()));
    assert_eq!(
        serde_json::to_vec(&off).unwrap(),
        serde_json::to_vec(&opted_out).unwrap()
    );
}

#[test]
fn meeting_tools_are_served_only_when_the_plan_asks_for_meetings() {
    // The removed `tools.meetings` setting no longer serves them.
    let old_setting = configured_runner_catalog(json!({"tools": {"meetings": true}}));
    let mut item = core_tool_item();
    item.params.insert(MEETINGS_PARAM.into(), json!(true));
    let asked = answer_catalog(
        &json!({"preset": item.preset, "params": Value::Object(item.params)}),
        &enabled_tools(&modules()),
    )
    .unwrap();
    for name in MEETING_TOOLS {
        assert!(!handles(name, &old_setting), "{name}");
        assert!(handles(name, &asked), "{name}");
    }
    let bad = answer_catalog(
        &json!({"preset": "head", "params": {"meetings": true}}),
        &enabled_tools(&modules()),
    );
    assert!(bad.is_err(), "meetings is a runner-head parameter only");
}

#[test]
fn removed_tool_settings_no_longer_filter_the_runner_head_catalog() {
    let config = json!({
        "disabled_tools": ["work", "sidekick", "browser_use"],
        "disabled_agents": ["ATHENA"],
        "experimental": {"max_tools": 5},
        "websearch": "off",
    });
    let answer = configured_runner_catalog(config);
    for name in ["work", "sidekick", "athena", "room", "room_wait"] {
        assert!(handles(name, &answer), "{name}");
    }
    for name in ["init_save", "hire_head", "available_models"] {
        assert!(!handles(name, &answer), "{name} was removed");
    }
}

#[test]
fn plexus_head_search_uses_omissions_and_ignores_the_removed_websearch_setting() {
    for (config, omitted, expected) in [
        (
            json!({"websearch":"off"}),
            json!([]),
            vec!["code_search", "web_search"],
        ),
        (json!({}), json!(["code_search"]), vec!["web_search"]),
        (json!({}), json!(["web_search"]), vec!["code_search"]),
        (json!({}), json!(["code_search", "web_search"]), vec![]),
    ] {
        assert_eq!(
            admitted_plexus_head_search(omitted.as_array().unwrap()),
            expected
        );
        let served = enabled_tools(&[]).with_runner_head_config(config);
        let answer = answer_catalog(&json!({"preset": PRESET}), &served).unwrap();
        assert!(!names(&answer)
            .iter()
            .any(|name| is_plexus_head_search(name) || name == "flow"));
    }
}

#[test]
fn cerebellum_head_admission_uses_config_omissions_and_probe_status() {
    let requested = admitted_cerebellum_head_tools::<&str>;
    assert_eq!(requested(&[], Ok(false)), CEREBELLUM_HEAD_TOOLS);
    for (disabled, remaining) in [
        ("browser_use", "computer_use"),
        ("computer_use", "browser_use"),
    ] {
        assert_eq!(requested(&[json!(disabled)], Ok(false)), [remaining]);
    }
    assert!(requested(&[], Ok(true)).is_empty());
    assert!(requested(&[], Err("probe_status_unavailable")).is_empty());
}

fn tool<'a>(answer: &'a Value, name: &str) -> &'a Value {
    answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == name)
        .unwrap_or_else(|| panic!("{name} missing from {answer}"))
}

#[test]
fn an_enabled_runner_head_catalog_serves_the_full_head_tool_set_and_other_presets_are_unchanged() {
    let answer = runner_catalog();
    assert_eq!(
        names(&answer),
        [
            "work",
            "board",
            "ask",
            "notify",
            "room",
            "room_wait",
            "meeting",
            "meeting_wait",
            "peer_send",
            "peer_inbox",
            "peer_list",
            "knowhow",
            "sidekick",
            "review",
            "inbox",
            "athena",
            "hire",
            "workspace",
        ]
    );
    // The direct head keeps its forwarding tools; workers only get their helpers.
    assert_eq!(
        names(&catalog(
            json!({"preset": "head", "params": {"exclude": ["web_search"]}})
        )),
        ["sidekick"]
    );
    assert_eq!(
        names(&catalog(
            json!({"preset": "worker", "params": {"exclude": ["web_search"]}})
        )),
        ["ask", "notify", "knowhow", "sidekick"]
    );
    // The preset-less catalog lists every call mode. Speaking in chat stays direct-only.
    let program = catalog(json!({}));
    let mut program_tools = 0;
    for served in program["tools"].as_array().unwrap() {
        let name = served["name"].as_str().unwrap();
        let modes = &served["modes"];
        if matches!(name, "ask" | "notify") {
            assert_eq!(modes, &json!(["classic", "codemode"]));
        } else if name == "say" {
            assert_eq!(modes, &json!(["classic"]), "{name}");
        } else if matches!(name, "room_wait" | "meeting" | "meeting_wait" | "athena") {
            program_tools += 1;
            assert!(
                modes
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|mode| mode == "codemode"),
                "{name}: {modes}"
            );
        }
    }
    assert!(program_tools > 0, "{program}");
    // `say` is served only to heads whose persona names it.
    for name in TOOLS.iter().filter(|name| **name != "say") {
        assert!(handles(name, &answer));
        let served = tool(&answer, name);
        assert_eq!(
            served["result_format"],
            json!(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY),
            "{name}"
        );
        assert!(
            served.get("modes").is_none(),
            "{name} must serve classic calls"
        );
    }
}

#[test]
fn unnarrowed_tools_keep_the_opencode_heads_names_schemas_and_descriptions() {
    let answer = runner_catalog();
    for name in [
        "board",
        "ask",
        "room",
        "meeting",
        "peer_send",
        "peer_inbox",
        "peer_list",
        "knowhow",
        "athena",
    ] {
        let contract = core_module::codemode_head::head_contract(name);
        let served = tool(&answer, name);
        assert_eq!(served["input_schema"], contract["wireSchema"], "{name}");
        assert_eq!(served["description"], contract["description"], "{name}");
    }
    // Sidekick keeps the shared declaration, apart from the runner-only
    // hand-back tag. Review keeps the shared wire schema.
    let head = catalog(json!({"preset": "head", "params": {}}));
    let mut sidekick = tool(&answer, "sidekick").clone();
    sidekick.as_object_mut().unwrap().remove("result_format");
    sidekick["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|tag| tag != cortexkit_role_tool_provider::CALL_YIELD_TOOL_TAG);
    assert_eq!(&sidekick, tool(&head, "sidekick"));
    let program = catalog(json!({}));
    assert_eq!(
        tool(&answer, "review")["input_schema"],
        tool(&program, "review")["input_schema"]
    );
}

/// A runner-hosted head gets the whole `work` tool: the shared head contract's
/// schema and description, every action, and a reply bound for `wait`.
#[test]
fn work_is_served_in_full() {
    let answer = runner_catalog();
    let work = tool(&answer, "work");
    let contract = core_module::codemode_head::head_contract("work");
    assert_eq!(work["input_schema"], contract["wireSchema"]);
    assert!(work["description"]
        .as_str()
        .unwrap()
        .starts_with(contract["description"].as_str().unwrap()));
    for args in [
        json!({"action": "run", "prompt": "x", "iq": 50}),
        json!({"action": "wait", "id": ["wi_a", "wi_b"]}),
        json!({"action": "settle", "id": "wi_a", "score": 90, "merged_ref": "main"}),
        json!({"action": "spec", "draft": "/tmp/draft.md"}),
    ] {
        validate("work", &args).unwrap_or_else(|error| panic!("{args}: {}", error.message));
    }
    assert_eq!(work["reply"]["max_ms"], json!(REPLY_MAX_MS));
}

/// The gate behind moving heads off the OpenCode and Pi plugins: every tool in
/// the shared head contracts, and core's own head tools, is served to a
/// runner-hosted head in full. A tool added to the contracts fails here until
/// core serves it; a served schema may differ from the contract only by the
/// waiting bound below.
#[test]
fn every_head_tool_is_served_to_a_runner_head_in_full() {
    let answer = runner_catalog();
    let served = names(&answer);
    let mut missing = Vec::new();
    for name in core_module::codemode_head::head_contract_names()
        .into_iter()
        .chain(["sidekick", "review", "inbox"].map(str::to_owned))
    {
        if !served.contains(&name) {
            missing.push(name);
            continue;
        }
        if matches!(
            name.as_str(),
            "sidekick" | "review" | "inbox" | "room_wait" | "meeting_wait"
        ) {
            continue;
        }
        let contract = core_module::codemode_head::head_contract(&name);
        assert_eq!(
            tool(&answer, &name)["input_schema"],
            contract["wireSchema"],
            "{name} is served with a narrowed schema"
        );
    }
    assert!(
        missing.is_empty(),
        "head tools a runner head lacks: {missing:?}"
    );
}

/// Only the waiting calls are bounded on a runner: their budget can't exceed
/// what one held tool request may wait.
#[test]
fn waiting_tools_are_bounded_on_a_runner() {
    let answer = runner_catalog();
    for (name, args) in [
        (
            "room_wait",
            json!({"room_id": "r", "budget_ms": ROOM_WAIT_MAX_MS + 1}),
        ),
        (
            "meeting_wait",
            json!({"room_id": "r", "budget_ms": ROOM_WAIT_MAX_MS + 1}),
        ),
    ] {
        assert_eq!(
            validate(name, &args).unwrap_err().code,
            "invalid_request",
            "{name} {args}"
        );
    }
    for name in ["room_wait", "meeting_wait", "work"] {
        assert_eq!(
            tool(&answer, name)["reply"]["max_ms"],
            json!(REPLY_MAX_MS),
            "{name}"
        );
    }
}

#[test]
fn the_plan_names_exactly_the_tools_the_runner_head_catalog_serves() {
    let mut spec = PlanSpec::default();
    spec.tool_items.push(ToolItem {
        item: PlanItem::new(CORE_PROVIDER, "head", json!({"exclude": ["web_search"]})),
        tools: Vec::new(),
    });
    spec.system_text_items
        .push(PlanItem::new(CORE_PROVIDER, "head", json!({})));
    use_runner_head_tools(&mut spec, &modules(), &enabled_tools(&modules()), true).unwrap();
    assert_eq!(spec.tool_items.len(), 1);
    assert_eq!(spec.tool_items[0].item.preset.as_deref(), Some(PRESET));
    assert!(!spec.tool_items[0].item.params.contains_key("exclude"));
    assert_eq!(spec.tool_items[0].item.params["relayed_tools"], json!([]));
    let plan = build_plan(&spec).unwrap();
    // This plan asks for no meetings, so the catalog to compare doesn't either.
    let mut served = names(&configured_runner_catalog(Value::Null));
    served.sort();
    assert_eq!(plan.tool_names, served);
    assert!(plan.tool_names.iter().any(|name| name == "peer_send"));
    assert!(!plan
        .tool_names
        .iter()
        .any(|name| is_plexus_head_search(name)));
}

#[test]
fn thalamus_and_model_runner_catalogs_serve_the_same_current_owned_contracts() {
    use std::collections::BTreeMap;

    use core_module::forwarding_provider::{answer_catalog_offering_cached, CatalogRenderCache};

    let served = enabled_tools(&modules()).with_runner_head_remote_tools(true);
    let cache = CatalogRenderCache::default();
    let owned_contracts = |answer: Value| {
        let answer: CatalogAnswer = serde_json::from_value(answer).unwrap();
        answer
            .tools
            .into_iter()
            .filter(|tool| is_core_tool(&tool.name))
            .map(|tool| (tool.name, (tool.version.unwrap(), tool.schema_digest)))
            .collect::<BTreeMap<_, _>>()
    };

    // Compare the same access on both runners: a project head that uses say,
    // and a workspace head that uses notify and can see the workspace tool.
    for (message_tool, omit) in [(Some("say"), vec![WORKSPACE]), (None, vec![])] {
        let mut thalamus = json!({"preset": PRESET, "params": {
            "omit_head_tools": omit, "relayed_tools": [],
        }});
        let mut model_runner = json!({"preset": PRESET, "params": {
            "omit_head_tools": omit, "relayed_tools": [], "exclude": ["web_search"],
        }});
        if let Some(message_tool) = message_tool {
            thalamus["params"]["message_tool"] = json!(message_tool);
            model_runner["params"]["message_tool"] = json!(message_tool);
        }
        let broca_capabilities = json!([cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS]);
        let model_runner = owned_contracts(
            answer_catalog_offering_cached(
                &model_runner,
                &served,
                None,
                true,
                Some((&cache, &broca_capabilities)),
            )
            .unwrap(),
        );
        let answer = answer_catalog(&thalamus, &served).unwrap();
        let peer_send = tool(&answer, "peer_send");
        assert!(
            peer_send["input_schema"]["properties"]["attest"]["items"]["anyOf"][0]["properties"]
                ["entries"]
                .is_object()
        );

        let thalamus = owned_contracts(answer);
        for name in TOOLS.iter().copied().chain([MACHINES]) {
            // Meeting tools are served only to a plan item that asks for them.
            let expected = !(omit.contains(&name)
                || MEETING_TOOLS.contains(&name)
                || (name == "notify" && message_tool.is_some())
                || (name == "say" && message_tool.is_none()));
            assert_eq!(thalamus.contains_key(name), expected, "{name}");
        }
        assert_eq!(thalamus, model_runner);
        for (name, (version, digest)) in &thalamus {
            assert_eq!(
                *version,
                core_module::forwarding_provider::owned_version(name),
                "{name}"
            );
            eprintln!("{name} {} {digest}", serde_json::to_value(version).unwrap());
        }
    }
}

#[test]
fn core_runner_head_preset_cannot_restore_direct_owner_tools_from_an_old_snapshot() {
    let descriptor: Value = serde_json::from_str(include_str!(
        "../../prefrontal-core-module/src/web_search_relay/fixtures/code_search.descriptor.json"
    ))
    .unwrap();
    let mut modules = modules();
    modules.push(
        json!({"module_id":"plexus", "roles":[{"role":"tool_provider", "tools":[{
            "name":descriptor["name"], "description":descriptor["description"],
            "schema":descriptor["input_schema"], "capabilities":descriptor["capabilities"]
        }]}]}),
    );
    let served = enabled_tools(&modules);
    let mut spec = PlanSpec::default();
    use_runner_head_tools(&mut spec, &modules, &served, true).unwrap();
    let plan = build_plan(&spec).unwrap();
    assert!(!plan
        .tool_names
        .iter()
        .any(|name| is_plexus_head_search(name)));
    let item = &spec.tool_items[0].item;
    let mut args = json!({"preset":item.preset, "params":item.params});
    args["params"]["relayed_tools"] = json!([
        {"name":"browser_use", "input_schema":{"type":"object"}},
        {"name":"computer_use", "input_schema":{"type":"object"}}
    ]);
    let frozen = args["params"]["relayed_tools"].as_array_mut().unwrap();
    frozen.push(json!({"name":"code_search", "description":descriptor["description"], "input_schema":descriptor["input_schema"]}));
    let answer = answer_catalog(&args, &served).unwrap();
    assert!(!names(&answer)
        .iter()
        .any(|name| is_plexus_head_search(name) || is_cerebellum_head_tool(name)));
}

#[test]
fn core_runner_head_preset_passes_the_broca_rule_for_either_runner() {
    let served = enabled_tools(&modules());
    for relay_web_search in [true, false] {
        let mut spec = PlanSpec::default();
        use_runner_head_tools(&mut spec, &modules(), &served, relay_web_search).unwrap();
        core_module::fetch_plan::plan::check_broca_head_forwarding(&spec).unwrap();
    }
}

#[test]
fn broca_forwarding_checks_head_ownership_without_changing_worker_or_service_rules() {
    use core_module::fetch_plan::plan::{
        check_broca_forwarding, check_broca_head_forwarding, ComposedTool, PlanError,
    };

    for (name, provider, head_ok, other_ok) in [
        ("browser_use", "cerebellum", true, false),
        ("computer_use", "cerebellum", true, false),
        ("browser_use", CORE_PROVIDER, false, true),
        ("computer_use", "aft", false, false),
        ("web_search", CORE_PROVIDER, false, false),
        ("web_search", "plexus", true, true),
    ] {
        let spec = PlanSpec {
            tool_items: vec![ToolItem {
                item: PlanItem::new(provider, "head", json!({})),
                tools: vec![ComposedTool {
                    name: name.into(),
                    capabilities: vec![],
                }],
            }],
            ..PlanSpec::default()
        };
        for (result, allowed) in [
            (check_broca_head_forwarding(&spec), head_ok),
            (check_broca_forwarding(&spec), other_ok),
        ] {
            if allowed {
                assert!(result.is_ok(), "{provider}: {name}");
            } else {
                assert!(
                    matches!(result, Err(PlanError::ForwardingRule { provider: actual_provider, tool }) if actual_provider == provider && tool == name)
                );
            }
        }
    }
}

#[test]
fn a_catalog_composed_during_a_relay_gap_stays_frozen_after_recovery() {
    let mut spec = PlanSpec::default();
    use_runner_head_tools(&mut spec, &[], &enabled_tools(&[]), true).unwrap();
    let plan = build_plan(&spec).unwrap();
    let item = &spec.tool_items[0].item;
    assert_eq!(item.params["relayed_tools"], json!([]));
    let answer = catalog(
        json!({"preset":item.preset, "params":item.params, "composition":plan.value["composition"]}),
    );
    let mut fetched = names(&answer);
    fetched.sort();
    assert_eq!(
        fetched, plan.tool_names,
        "a recovered relay must not add tools to an already composed item"
    );
    assert!(!fetched
        .iter()
        .any(|name| name == "browser_use" || name == "computer_use"));
}

#[test]
fn frozen_relay_descriptors_are_strictly_bounded_and_cannot_add_other_tools() {
    let descriptor = json!({"name":"browser_use", "description":"browser", "input_schema":{}});
    let mut forged = descriptor.clone();
    forged["name"] = json!("forged_third_tool");
    let mut authority = descriptor.clone();
    authority["authority"] = json!("owner");
    let mut schema = descriptor.clone();
    schema["input_schema"] = json!([]);
    let mut oversized = descriptor.clone();
    oversized["description"] = json!("x".repeat(256 * 1024));
    for snapshot in [
        json!([forged]),
        json!([authority]),
        json!([schema]),
        json!([oversized]),
        json!([descriptor.clone(), descriptor]),
    ] {
        assert!(answer_catalog(
            &json!({"preset":PRESET,"params":{"relayed_tools":snapshot}}),
            &enabled_tools(&modules())
        )
        .is_err());
    }
    assert!(answer_catalog(
        &json!({"preset":"head", "params":{"relayed_tools":[]}}),
        &enabled_tools(&modules())
    )
    .is_err());
}
