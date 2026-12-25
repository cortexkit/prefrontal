use std::path::{Path, PathBuf};

use crate::tool_provider_errors as errors;
use cortexkit_role_tool_provider::call::SchemaPin;
use cortexkit_role_tool_provider::call::VersionedSchemaPin;
use cortexkit_role_tool_provider::catalog::CatalogAnswer;
use cortexkit_role_tool_provider::describe::check_describe;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::forwarding_provider::answer_catalog;
use crate::forwarding_provider::check_pin;
use crate::forwarding_provider::check_versioned_pin;
use crate::forwarding_provider::relay_params;
use crate::forwarding_provider::role_describe;
use crate::forwarding_provider::web_search_input_schema;
use crate::forwarding_provider::web_search_outcome;
use crate::forwarding_provider::ForwardingTool;
use crate::forwarding_provider::RouteOutcome;
use crate::forwarding_provider::ServedTools;
use crate::forwarding_provider::PRESET_HEAD;
use crate::forwarding_provider::PRESET_READER;
use crate::forwarding_provider::PRESET_WORKER;
use crate::forwarding_provider::TOOL_SEMANTICS;
use crate::forwarding_provider::WEB_SEARCH_DESCRIPTION;
use crate::web_search_relay::WebSearchRelayError;

#[test]
fn head_and_worker_catalogs_do_not_advertise_search_relays() {
    let served = ServedTools::from_catalog_modules(&[]);
    for preset in ["head", "worker", "runner_head"] {
        let answer = answer_catalog(&json!({"preset":preset,"params":{}}), &served).unwrap();
        assert!(
            answer["tools"].as_array().unwrap().iter().all(|tool| {
                !matches!(tool["name"].as_str(), Some("web_search" | "code_search"))
            }),
            "{preset}: {answer}"
        );
    }
}

fn repo_file(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

/// A synthetic daemon wrapper of the live Cerebellum tool captures, plus
/// another module that also names a `browser_use` tool.
fn modules_with_cerebellum() -> Vec<Value> {
    vec![
        json!({"module_id": "aft", "roles": [{"role": "tool_provider", "tools": [
            {"name": "browser_use", "schema": {"type": "object"}}
        ]}]}),
        vector("cerebellum-catalog-entry.json"),
    ]
}

fn served() -> ServedTools {
    ServedTools::from_catalog_modules(&modules_with_cerebellum())
}

#[test]
fn relayed_yield_tags_require_the_actual_providers_declaration() {
    let mut modules = modules_with_cerebellum();
    modules.push(json!({"module_id":"plexus","capabilities":{"provides":["tool-provider/v1"]}}));
    for declared in [false, true] {
        for module in &mut modules {
            module["capabilities"] = json!({"provides": if declared { vec!["tool-provider/v1","call-yield/v1"] } else { vec!["tool-provider/v1"] }});
        }
        let tools = ServedTools::from_catalog_modules(&modules);
        for tool in [ForwardingTool::WebSearch] {
            let served = tools.get(tool).unwrap();
            assert_eq!(served.call_yield, declared);
            assert_eq!(
                serde_json::to_value(served.catalog_tool()).unwrap()["result_format"],
                json!("tool-result/v1")
            );
            assert_eq!(
                served
                    .catalog_tool()
                    .capabilities
                    .iter()
                    .any(|tag| tag == cortexkit_role_tool_provider::CALL_YIELD_TOOL_TAG),
                declared
            );
        }
    }
}

fn catalog(arguments: Value) -> Result<Value, ErrorBody> {
    answer_catalog(&arguments, &served())
}

fn decoded(answer: Value) -> CatalogAnswer {
    serde_json::from_value(answer).unwrap()
}

fn tool_names(answer: &CatalogAnswer) -> Vec<&str> {
    answer.tools.iter().map(|tool| tool.name.as_str()).collect()
}

#[test]
fn the_default_codemode_catalog_declares_tool_result_v1_on_every_owned_tool() {
    // Basal unwraps a program call only when the catalog entry declares the
    // envelope, so every codemode-served tool must carry it. The declaration
    // lives per catalog tool (`result_format`), the field the role crate pins.
    let answer = catalog(json!({"params": {}})).unwrap();
    let tools = answer["tools"].as_array().unwrap();
    assert_eq!(tools.len(), owned_default_tools().len());
    for tool in tools {
        let name = tool["name"].as_str().unwrap();
        if crate::inbox::tools::is_inbox_tool(name) {
            continue;
        }
        assert!(
            owned_default_tools().contains(&name),
            "{name}: unexpected codemode tool"
        );
        assert_eq!(
            tool["result_format"],
            json!(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY),
            "{name}: codemode tool must declare tool-result/v1"
        );
    }
    // The typed answer carries the same declaration the JSON patch sets.
    let decoded = decoded(catalog(json!({"params": {}})).unwrap());
    for tool in &decoded.tools {
        if crate::inbox::tools::is_inbox_tool(&tool.name) {
            continue;
        }
        assert_eq!(
            tool.result_format,
            Some(cortexkit_role_tool_provider::result::ResultFormat::ToolResultV1),
            "{}",
            tool.name,
        );
    }
}

fn refused_field(arguments: Value) -> String {
    let error = catalog(arguments).unwrap_err();
    errors::invalid_request_field(&error)
        .unwrap_or_else(|| panic!("expected invalid_request, got {error:?}"))
        .to_string()
}

fn check_vector_capabilities(value: &Value, path: &Path) -> usize {
    use cortexkit_role_tool_provider::check_capability_tag;

    match value {
        Value::Object(object) => {
            let mut count = 0;
            for (key, child) in object {
                // Runner declarations and daemon catalog entries describe role
                // support, not the tool capability-tag arrays checked below.
                // Schema properties describe possible arguments, not catalog
                // metadata; a property named capabilities is not a tag list.
                if matches!(
                    key.as_str(),
                    "runner_declaration" | "provider_catalog" | "input_schema" | "schema"
                ) {
                    continue;
                }
                // A catalog answer's session flags are a boolean map, not
                // the per-tool capability-tag arrays checked below.
                if key == "capabilities" && object.contains_key("catalog_digest") {
                    assert!(
                        child.as_object().is_some_and(|flags| flags
                            .values()
                            .all(|flag| flag.as_bool() == Some(true))),
                        "{}: invalid session capability flags",
                        path.display()
                    );
                    continue;
                }
                let tags = key == "capabilities"
                    || (value["kind"] == "capabilities"
                        && matches!(key.as_str(), "expected" | "got"));
                if tags {
                    for tag in child.as_array().expect("capability tags must be an array") {
                        let tag = tag.as_str().expect("capability tag must be a string");
                        assert_eq!(
                            check_capability_tag(tag),
                            Ok(()),
                            "{}: {tag}",
                            path.display()
                        );
                        count += 1;
                    }
                } else {
                    count += check_vector_capabilities(child, path);
                }
            }
            count
        }
        Value::Array(values) => values
            .iter()
            .map(|v| check_vector_capabilities(v, path))
            .sum(),
        _ => 0,
    }
}

fn check_vector_directory(path: &Path) -> usize {
    let mut count = 0;
    for entry in std::fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            count += check_vector_directory(&path);
        } else if path.extension().is_some_and(|ext| ext == "json") {
            let value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            count += check_vector_capabilities(&value, &path);
        }
    }
    count
}

#[test]
fn capability_tags_conform_to_commons() {
    use cortexkit_role_tool_provider::check_capability_tag;

    let served = served()
        .with_runner_head_remote_tools(true)
        .with_runner_head_config(json!({}));
    let render = |request| decoded(answer_catalog(&request, &served).unwrap());
    let default = render(json!({"params": {}}));
    let presets = default.presets.clone();
    let catalogs = std::iter::once((None, default))
        .chain(presets.iter().map(|preset| {
            (
                Some(preset.as_str()),
                render(json!({"params": {}, "preset": preset})),
            )
        }))
        .chain(std::iter::once((
            Some(crate::runner_head_tools::PRESET),
            render(json!({
                "params": {"message_tool": "say"}, "preset": crate::runner_head_tools::PRESET
            })),
        )));
    let mut compatibility_count = 0;
    for (preset, answer) in catalogs {
        for tool in answer.tools {
            if matches!(preset, Some(PRESET_HEAD | PRESET_READER)) {
                assert!(!tool.capabilities.is_empty(), "{}", tool.name);
                compatibility_count += 1;
            }
            for tag in tool.capabilities {
                assert_eq!(
                    check_capability_tag(&tag),
                    Ok(()),
                    "{preset:?}: {}: {tag}",
                    tool.name
                );
            }
        }
    }
    // Code search is runner-head-only. The other forwarding tools and
    // core's own `sidekick` belong to these compatibility presets.
    assert_eq!(compatibility_count, ForwardingTool::ALL.len());
    assert!(check_vector_directory(&repo_file("test-vectors/fetch-plan-v1")) > 0);
}

#[test]
fn capability_tag_checker_does_not_treat_schema_properties_as_tags() {
    let fixture = json!({"catalog_digest":"digest","capabilities":{"late_results":true},"tools":[{"capabilities":["code.read/v1"],"input_schema":{"properties":{"capabilities":{"type":"array"}}}}]});
    assert_eq!(
        check_vector_capabilities(&fixture, Path::new("synthetic-catalog")),
        1
    );
    let invalid = json!({"tools":[{"capabilities":["not-a-capability"]}]});
    assert!(std::panic::catch_unwind(|| check_vector_capabilities(
        &invalid,
        Path::new("synthetic-catalog")
    ))
    .is_err());
}

#[test]
fn forwarding_catalog_advertises_generic_and_provider_capability_tiers() {
    let reader = decoded(catalog(json!({"params": {}, "preset": PRESET_READER})).unwrap());
    assert_eq!(
        reader.tools[0].capabilities,
        [
            "git.history/v1",
            prefrontal_core::module_name!(":git_history/v1")
        ]
    );
}

/// `sidekick` now waits for its answer up to a bounded time before replying
/// `pending`, so like `ask` it declares Broca's 120 s dispatch floor, in every
/// catalog that lists it.
#[test]
fn worker_and_head_catalogs_declare_the_ask_and_sidekick_reply_deadline() {
    let answer = catalog(json!({"params": {}, "preset": PRESET_WORKER})).unwrap();
    let tools = answer["tools"].as_array().unwrap();
    let tool = |name: &str| tools.iter().find(|entry| entry["name"] == name).unwrap();
    assert_eq!(tool("ask")["reply"], json!({"max_ms": 120_000}));
    for arguments in [
        json!({"params": {}, "preset": PRESET_WORKER}),
        json!({"params": {}, "preset": PRESET_HEAD}),
    ] {
        let answer = catalog(arguments.clone()).unwrap();
        let sidekick = answer["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["name"] == "sidekick")
            .unwrap_or_else(|| panic!("{arguments}: no sidekick"))
            .clone();
        assert_eq!(sidekick["reply"], json!({"max_ms": 120_000}), "{arguments}");
        for entry in answer["tools"].as_array().unwrap() {
            assert!(entry.get("result_format").is_none(), "{arguments}: {entry}");
        }
        assert_eq!(
            sidekick["capabilities"],
            json!([crate::worker_tools::SIDEKICK_CAPABILITY])
        );
        let schema = &sidekick["input_schema"];
        assert_eq!(schema["required"], json!(["tasks"]));
        assert_eq!(schema["properties"]["background"]["type"], "boolean");
        assert_eq!(
            schema["properties"]["title"],
            json!({
                "type": "string", "minLength": 1, "maxLength": 80,
                "description": "Optional short label for this request, shown in the apps (at most 80 characters). Without it, the first task supplies the title."
            })
        );
        assert_eq!(schema["additionalProperties"], false);
    }
}

// ---- catalog content ----

#[test]
fn retired_preset_spellings_are_refused_naming_preset() {
    assert_eq!(
        refused_field(json!({"params": {}, "preset": "forwarding"})),
        "preset"
    );
}

/// Core's own tools in the preset-less catalog: the classic `sidekick`,
/// `review`, `inbox`, `notify` and `say`, then the program-only head tools.
/// None is a forwarded copy of another provider's tool.
fn owned_default_tools() -> Vec<&'static str> {
    let mut tools = vec!["sidekick", "review", "inbox", "notify", "say", "ask"];
    tools.extend(crate::codemode_head::TOOLS);
    tools
}

#[test]
fn the_default_catalog_lists_only_owned_tools_not_forwarded_copies() {
    let answer = decoded(catalog(json!({"params": {}})).unwrap());
    assert_eq!(tool_names(&answer), owned_default_tools());
    assert!(answer
        .tools
        .iter()
        .all(|tool| ForwardingTool::from_name(&tool.name).is_none()));
}

#[test]
fn the_explicit_head_catalog_serves_sidekick_without_a_composition() {
    let answer = decoded(catalog(json!({"preset":"head", "params": {}})).unwrap());
    assert_eq!(tool_names(&answer), ["sidekick"]);
    assert!(answer.composition_digest.is_none());
}

#[test]
fn legacy_search_exclusions_are_accepted_without_affecting_the_head_catalog() {
    let full = decoded(catalog(json!({"params": {}, "preset": "head"})).unwrap());
    let broca = decoded(
        catalog(json!({"params": {"exclude": ["web_search", "code_search"]}, "preset": "head"}))
            .unwrap(),
    );
    assert_eq!(tool_names(&broca), ["sidekick"]);
    assert_eq!(broca.catalog_digest, full.catalog_digest);
    assert_eq!(broca.generation, full.generation);
}

#[test]
fn digest_only_answers_the_full_answers_digest_and_nothing_else() {
    let composition = json!({"providers": [{"provider": prefrontal_core::MODULE_ID, "tools": []}]});
    for arguments in [
        json!({"params": {}}),
        json!({"params": {}, "preset":"reader"}),
        json!({"params": {"exclude": ["git_history"]}, "preset":"reader"}),
        json!({"params": {"exclude": ["web_search"]}, "preset": "head"}),
        json!({"params": {"exclude": ["git_history"]}, "composition": composition}),
    ] {
        let full = decoded(catalog(arguments.clone()).unwrap());
        let mut cheap = arguments.clone();
        cheap["digest_only"] = json!(true);
        let cheap = catalog(cheap).unwrap();
        assert_eq!(
            cheap,
            json!({"generation": full.generation, "catalog_digest": full.catalog_digest}),
            "{arguments}"
        );
    }
}

#[test]
fn a_composition_is_digested_and_covered_by_the_catalog_digest() {
    let composition = json!({"providers": [{"provider": "aft", "tools": []}]});
    let with = decoded(catalog(json!({"params": {}, "composition": composition})).unwrap());
    let without = decoded(catalog(json!({"params": {}})).unwrap());
    assert_eq!(
        with.composition_digest.as_deref(),
        Some(
            cortexkit_role_tool_provider::catalog::composition_digest(&composition)
                .unwrap()
                .as_str()
        )
    );
    assert_ne!(with.catalog_digest, without.catalog_digest);
    // Tool names and schemas never depend on the composition.
    assert_eq!(with.tools, without.tools);
}

#[test]
fn equal_requests_give_equal_bytes() {
    let arguments = json!({"params": {"exclude": ["web_search"]}, "preset": "head"});
    let first = serde_json::to_vec(&catalog(arguments.clone()).unwrap()).unwrap();
    let second = serde_json::to_vec(&catalog(arguments).unwrap()).unwrap();
    assert_eq!(first, second);
}

#[test]
fn default_discovery_and_explicit_head_list_distinct_core_tool_sets() {
    let absent = catalog(json!({"params": {}})).unwrap();
    let named = catalog(json!({"params": {}, "preset": "head"})).unwrap();
    assert_ne!(absent, named);
    assert_eq!(tool_names(&decoded(absent)), owned_default_tools());
    assert_eq!(tool_names(&decoded(named)), ["sidekick"]);
    assert!(crate::fetch_plan::preflight::manifest_from_answer(
        prefrontal_core::MODULE_ID,
        &json!({"tools":[]})
    )
    .unwrap()
    .tools
    .is_empty());
}

// ---- refusals ----

#[test]
fn an_undefined_preset_is_refused_naming_preset() {
    assert_eq!(
        refused_field(json!({"params": {}, "preset": "cortexkit-conformance-undefined-preset"})),
        "preset"
    );
}

#[test]
fn unknown_params_and_values_are_refused_naming_the_param() {
    assert_eq!(
        refused_field(json!({"params": {"max_results": 50}})),
        "params.max_results"
    );
    assert_eq!(
        refused_field(json!({"params": {"exclude": ["bash"]}})),
        "params.exclude"
    );
    assert_eq!(
        refused_field(json!({"params": {"exclude": "web_search"}})),
        "params.exclude"
    );
    assert_eq!(
        refused_field(json!({"params": {"behavior": "sleepy"}})),
        "params.behavior"
    );
    assert_eq!(
        refused_field(json!({"params": {"tool_descs": "terse"}})),
        "params.tool_descs"
    );
    assert_eq!(
        refused_field(json!({"params": {"scope": "read"}})),
        "params.scope"
    );
    // The shared params `behavior`, `scope` and `tool_descs` are accepted with
    // the values core serves, and do not change the tools.
    let plain = catalog(json!({"params": {}})).unwrap();
    let shared = catalog(json!({"params": {
        "behavior": "interactive", "scope": "all", "tool_descs": "full"
    }}))
    .unwrap();
    assert_eq!(decoded(plain).tools, decoded(shared).tools);
}

#[test]
fn a_system_text_request_is_refused_naming_system_text() {
    assert_eq!(
        refused_field(json!({"params": {}, "system_text": {"preset": "head", "params": {}}})),
        "system_text"
    );
    // Refused for a digest_only fetch too: a digest must never silently
    // leave out text the request asked for.
    assert_eq!(
        refused_field(json!({
            "params": {}, "digest_only": true,
            "system_text": {"preset": "worker", "params": {"role": "mason"}}
        })),
        "system_text"
    );
}

#[test]
fn malformed_arguments_are_refused() {
    assert_eq!(refused_field(json!([])), "arguments");
    assert_eq!(refused_field(json!({"params": []})), "arguments");
}

// ---- Cerebellum projection ----

#[test]
fn cerebellum_daemon_wrapper_tools_decode_with_execution_modes() {
    let module = vector("cerebellum-catalog-entry.json");
    let tools = module["roles"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["role"] == "tool_provider")
        .unwrap()["tools"]
        .as_array()
        .unwrap();
    assert!(!tools.is_empty());
    for descriptor in tools {
        serde_json::from_value::<subc_protocol::manifest::Tool>(descriptor.clone())
            .unwrap_or_else(|error| panic!("{}: {error}", descriptor["name"]));
    }

    // Daemon tool descriptors require manifest fields as well as a valid input
    // schema. Dropping execution_mode prevents the daemon catalog from decoding.
    let mut missing_mode = tools
        .iter()
        .find(|tool| tool["name"] == "browser_use")
        .unwrap()
        .clone();
    missing_mode
        .as_object_mut()
        .unwrap()
        .remove("execution_mode");
    let error = serde_json::from_value::<subc_protocol::manifest::Tool>(missing_mode)
        .unwrap_err()
        .to_string();
    assert!(error.contains("missing field `execution_mode`"), "{error}");
}

#[test]
fn web_search_pin_still_matches_the_reader_relay_descriptor() {
    let served = served();
    let web_search = serde_json::to_value(
        served
            .get(ForwardingTool::WebSearch)
            .unwrap()
            .catalog_tool(),
    )
    .unwrap();
    assert_eq!(web_search["description"], WEB_SEARCH_DESCRIPTION);
    assert_eq!(web_search["input_schema"], web_search_input_schema());
    if std::env::var_os("PREFRONTAL_WRITE_VECTORS").is_some() {
        std::fs::write(
            repo_file("test-vectors/core-forwarding-catalog-v1/web-search-tool.json"),
            format!("{}\n", serde_json::to_string_pretty(&web_search).unwrap()),
        )
        .unwrap();
    }
    assert_eq!(web_search, vector("web-search-tool.json"));
}

// ---- schema pins ----

fn pin_for(tool: ForwardingTool) -> SchemaPin {
    let served = served();
    SchemaPin::new(
        tool.name(),
        &served.get(tool).unwrap().schema_digest,
        TOOL_SEMANTICS,
    )
}

#[test]
fn a_current_pin_is_accepted() {
    let served = served();
    for tool in ForwardingTool::ALL {
        let pin = SchemaPin::new(
            tool.name(),
            &served.get(tool).unwrap().schema_digest,
            TOOL_SEMANTICS,
        );
        check_pin(&pin, &served).unwrap();
    }
}

#[test]
fn forwarding_catalog_pin_decodes_both_schemes_but_does_not_claim_a_major() {
    let legacy = pin_for(ForwardingTool::WebSearch).encode().unwrap();
    let current = VersionedSchemaPin::parse(&legacy).unwrap();
    check_versioned_pin(&current, &served()).unwrap();
    let versioned = legacy.replacen("tp1:", "tp2:", 1);
    let received = VersionedSchemaPin::parse(&versioned).unwrap();
    let refusal = check_versioned_pin(&received, &served()).unwrap_err();
    assert_eq!(refusal.code, errors::TOOL_SEMANTICS_CHANGED);
    assert_eq!(
        refusal.detail,
        Some(json!({"tool":"web_search", "expected":versioned, "current":legacy}))
    );
}

#[test]
fn a_stale_pin_is_refused_tool_schema_changed_with_both_digests() {
    let stale = "0".repeat(64);
    let current = served()
        .get(ForwardingTool::WebSearch)
        .unwrap()
        .schema_digest
        .clone();
    let error = check_pin(&SchemaPin::new("web_search", &stale, 1), &served()).unwrap_err();
    assert_eq!(error.code, errors::TOOL_SCHEMA_CHANGED);
    assert_eq!(
        error.detail,
        Some(json!({"tool": "web_search", "expected": stale, "current": current}))
    );
}

#[test]
fn a_pin_with_other_semantics_is_refused_tool_semantics_changed() {
    let mut pin = pin_for(ForwardingTool::WebSearch);
    pin.semantics = TOOL_SEMANTICS + 1;
    let error = check_pin(&pin, &served()).unwrap_err();
    assert_eq!(error.code, errors::TOOL_SEMANTICS_CHANGED);
    assert_eq!(
        error.detail,
        Some(
            json!({"tool": "web_search", "expected": TOOL_SEMANTICS + 1, "current": TOOL_SEMANTICS})
        )
    );
}

#[test]
fn a_pin_for_a_retired_tool_is_unknown_tool() {
    let without = ServedTools::from_catalog_modules(&modules_with_cerebellum());
    let error = check_pin(
        &SchemaPin::new("computer_use", &"0".repeat(64), 1),
        &without,
    )
    .unwrap_err();
    assert_eq!(error.code, errors::UNKNOWN_TOOL);
    assert_eq!(error.detail, Some(json!({"tool": "computer_use"})));
}

// ---- role.describe ----

#[test]
fn role_describe_lists_required_and_declared_session_control_ops() {
    let answer = role_describe();
    let describe = check_describe(&answer).unwrap();
    let major = describe
        .major(cortexkit_role_tool_provider::PROVIDES)
        .unwrap();
    assert_eq!(
        major.ops,
        [
            "role.describe",
            "tool.catalog",
            "tool.yield",
            "tool.stop_session",
            "late_results",
            "late_results.ack",
            "tool.views"
        ]
    );
    assert!(!major.holds_calls());
    assert_eq!(
        role_describe(),
        answer,
        "the answer depends only on the build"
    );
}

// ---- outcomes on the route ----

#[test]
fn a_web_search_reply_becomes_a_tool_result_and_a_plexus_refusal_an_error_result() {
    let results = json!({"outcome": "results", "text": "1 web result:"});
    let RouteOutcome::Response(body) = web_search_outcome(Ok(results.clone())) else {
        panic!("a response")
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "content": [{"type": "text", "text": "1 web result:"}],
            "isError": false,
            "structuredContent": results,
        })
    );
    let refused =
        json!({"outcome": "refused", "code": "rate_limited", "text": "web_search was refused"});
    let RouteOutcome::Response(body) = web_search_outcome(Ok(refused)) else {
        panic!("a response")
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["isError"],
        true
    );
    let relay_refusal = WebSearchRelayError {
        code: "web_search_caller_not_head",
        message: "for heads".to_string(),
    };
    assert_eq!(
        web_search_outcome(Err(relay_refusal)),
        RouteOutcome::Error(ErrorBody::new("web_search_caller_not_head", "for heads"))
    );
}

#[test]
fn relay_params_are_the_management_ops_three_members() {
    assert_eq!(
        relay_params(
            "ses_head",
            Path::new("/work/pi"),
            None,
            &json!({"action": "status"}),
            None,
        ),
        json!({"callerSession": "ses_head", "callerDirectory": "/work/pi", "arguments": {"action": "status"}})
    );
}

#[test]
fn forwarding_preserves_typed_message_position_without_changing_arguments() {
    use subc_protocol::tool_call::{CallOrigin, MessagePosition, ToolCallRequest};
    let mut request = ToolCallRequest::new("computer_use", json!({"action":"read_state"}));
    request.origin = Some(CallOrigin::new(
        subc_protocol::Principal::Unverified,
        "host-call",
    ));
    let without_position = serde_json::to_vec(&request).unwrap();
    assert_eq!(without_position, br#"{"name":"computer_use","arguments":{"action":"read_state"},"origin":{"carrier":{"kind":"unverified"},"call_key":"host-call"}}"#);
    request.origin = Some(
        CallOrigin::new(subc_protocol::Principal::Unverified, "host-call")
            .with_message_position(MessagePosition::new("Msg:~UNCHANGED-01", u32::MAX)),
    );
    let bytes = serde_json::to_vec(&request).unwrap();
    assert!(std::str::from_utf8(&bytes)
        .unwrap()
        .contains(r#""message_position":{"message_id":"Msg:~UNCHANGED-01","index":4294967295}"#));
    let decoded: ToolCallRequest = serde_json::from_slice(&bytes).unwrap();
    let params = relay_params(
        "ses_head",
        Path::new("/work/pi"),
        None,
        &decoded.arguments,
        decoded.origin.as_ref().unwrap().message_position.as_ref(),
    );
    assert_eq!(params["arguments"], request.arguments);
    assert_eq!(
        params["callerOrigin"],
        json!({"message_position":{"message_id":"Msg:~UNCHANGED-01","index":4294967295_u32}})
    );
}

#[test]
fn reader_preset_serves_read_only_history_and_decoded_json() {
    let reader = decoded(catalog(json!({"preset":"reader","params":{}})).unwrap());
    assert_eq!(tool_names(&reader), ["git_history", "read_json"]);
    // Plans saved before core stopped serving `changed_text` still exclude it.
    let saved =
        decoded(catalog(json!({"preset":"reader","params":{"exclude":["changed_text"]}})).unwrap());
    assert_eq!(tool_names(&saved), ["git_history", "read_json"]);
    let empty = decoded(
        catalog(json!({"preset":"reader","params":{"exclude":["git_history", "read_json"]}}))
            .unwrap(),
    );
    assert!(empty.tools.is_empty());
    assert_eq!(reader.generation, empty.generation);
    assert_ne!(reader.catalog_digest, empty.catalog_digest);
    let forwarding = decoded(catalog(json!({"preset":"head","params":{}})).unwrap());
    assert_eq!(tool_names(&forwarding), ["sidekick"]);
}

#[test]
fn catalog_digest_distinguishes_presets_and_owned_tools() {
    let exclude = ForwardingTool::ALL.map(ForwardingTool::name);
    let forwarding =
        decoded(catalog(json!({"preset":"head","params":{"exclude":exclude}})).unwrap());
    let reader = decoded(catalog(json!({"preset":"reader","params":{"exclude":exclude}})).unwrap());
    assert!(reader.tools.is_empty());
    assert_ne!(forwarding.catalog_digest, reader.catalog_digest);
    // Default discovery keeps the classic descriptors as the only direct
    // tools. It also lists the program-only head tools, which Basal admits for
    // programs only when core's own catalog serves them in codemode; they
    // serve codemode alone, so no direct tool list can offer them.
    let default_raw = catalog(json!({"params":{}})).unwrap();
    let default = decoded(default_raw.clone());
    assert_eq!(tool_names(&forwarding), ["sidekick"]);
    assert_eq!(tool_names(&default), owned_default_tools());
    let classic: Vec<&str> = default_raw["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| {
            crate::fetch_plan::preflight::catalog_tool_serves_classic(
                &json!({"capabilities":{"provides":["call-modes/v1"]}}),
                tool,
            )
        })
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        classic,
        ["sidekick", "review", "inbox", "notify", "say", "ask"]
    );
    assert_eq!(
        forwarding.tools[0].input_schema,
        default.tools[0].input_schema
    );
    assert_eq!(forwarding.generation, reader.generation);
    assert_eq!(forwarding.generation, default.generation);
    assert_ne!(forwarding.catalog_digest, default.catalog_digest);
}

/// The tool-provider conformance suite fetches every listed preset. A caller
/// that isn't a head's runner is refused `runner_head`, so it must not see it
/// listed.
#[test]
fn a_caller_without_a_runner_head_is_not_offered_that_preset() {
    let served = ServedTools::from_catalog_modules(&[]);
    let answer = decoded(
        crate::forwarding_provider::answer_catalog_offering(
            &json!({"params":{}}),
            &served,
            None,
            false,
        )
        .unwrap(),
    );
    assert_eq!(answer.presets, ["head", "worker", "reader", "sidekick"]);
}

#[test]
fn default_catalog_declares_presets_only_on_presetless_answers() {
    use cortexkit_role_tool_provider::catalog::check_presets;
    let default = decoded(catalog(json!({"params":{}})).unwrap());
    assert_eq!(
        default.presets,
        ["head", "worker", "reader", "sidekick", "runner_head"]
    );
    check_presets(&default, None).unwrap();
    for preset in ["head", "worker", "reader", "sidekick", "runner_head"] {
        let answer = decoded(catalog(json!({"params":{},"preset":preset})).unwrap());
        assert!(answer.presets.is_empty());
        assert!(serde_json::to_value(&answer)
            .unwrap()
            .get("presets")
            .is_none());
        check_presets(&answer, Some(preset)).unwrap();
    }
}

#[test]
fn sidekick_preset_names_exactly_one_tool() {
    let answer = decoded(catalog(json!({"params":{},"preset":"sidekick"})).unwrap());
    assert_eq!(
        answer
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["sidekick"]
    );
}

#[test]
fn default_root_is_refused_by_the_regular_forwarding_catalog() {
    for preset in [PRESET_HEAD, PRESET_WORKER, "sidekick"] {
        let refusal =
            catalog(json!({"preset":preset, "params":{"default_root":"/registered"}})).unwrap_err();
        assert_eq!(refusal.code, "invalid_request");
        assert_eq!(refusal.detail.unwrap()["field"], "params.default_root");
    }
}

use crate::test_support::forwarding_provider::vector;
