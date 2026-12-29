use super::*;
use crate::forwarding_provider::{self as forwarding, ServedTools};
use cortexkit_role_tool_provider::call::{SchemaPin, ToolMajorPin, VersionedSchemaPin};
use cortexkit_role_tool_provider::catalog::CatalogTool;
use serde_json::{json, Value};
use std::collections::BTreeSet;

#[test]
fn owned_tool_catalog_versions_pin_each_shipped_schema() {
    let served = ServedTools::from_catalog_modules(&[]).with_runner_head_remote_tools(true);
    let mut definitions = Vec::new();
    for args in [
        json!({}),
        json!({"preset":"head"}),
        json!({"preset":"worker"}),
        json!({"preset":"reader"}),
        json!({"preset":"runner_head"}),
    ] {
        let answer = forwarding::answer_catalog_offering(&args, &served, None, true).unwrap();
        definitions
            .extend(serde_json::from_value::<Vec<CatalogTool>>(answer["tools"].clone()).unwrap());
    }
    definitions.extend(crate::runner_head_tools::catalog_tools());
    // Both native absolute-path patterns ship at the same version. Exercise the
    // other platform too, so neither definition can drift behind a green build.
    let other = crate::worker_tools::sidekick_declaration_for(!cfg!(windows));
    let other_tool = crate::sidekick_lane_plan::catalog_tool(&other, &[])
        .unwrap()
        .with_version(forwarding::owned_version("sidekick"));
    assert_ne!(
        other_tool.schema_digest,
        forwarding::sidekick_catalog_tool().schema_digest
    );
    definitions.push(other_tool);
    definitions.push(forwarding::emit_section_catalog_tool());
    for lane in [
        crate::sidekick::lanes::Lane::Map,
        crate::sidekick::lanes::Lane::Explore,
    ] {
        definitions.push(crate::sidekick_lane_plan::submit_catalog_tool(lane).unwrap());
    }
    let mut current_names = BTreeMap::new();
    let mut current_pins = BTreeSet::new();
    for tool in definitions {
        if matches!(
            tool.name.as_str(),
            "web_search" | "code_search" | "browser_use" | "computer_use" | "flow"
        ) {
            assert_eq!(tool.version, None, "{}", tool.name);
            continue;
        }
        let version = tool
            .version
            .unwrap_or_else(|| panic!("{} is served by prefrontal itself, so its catalog definition must carry a version (see owned_version)", tool.name));
        let pin = tool.schema_pin().encode().unwrap();
        assert!(
            contains_version(&pin, version),
            "{pin} at {version:?} is missing from shipped_pins.json `versions`. If this tool's schema changed, raise its version in owned_version (minor for an added optional argument, major for any change an existing session's call could break on) and add the new tp2 pin. Keep every older pin."
        );
        if version == ToolVersion::new(1, 0, 0) {
            let pin = VersionedSchemaPin::Tp1(SchemaPin::new(
                &tool.name,
                &tool.schema_digest,
                tool.semantics,
            ))
            .encode()
            .unwrap();
            assert_eq!(legacy_version(&pin), Some(version), "{pin} is this tool's 1.0.0 tp1 pin. It must stay in shipped_pins.json `legacy`, so sessions pinned before versions were published keep working.");
        }
        current_names.insert(tool.name, version);
        current_pins.insert((pin, version));
    }
    for (wire, versions) in &SHIPPED.versions {
        let pin = VersionedSchemaPin::parse(wire).unwrap();
        if let Some(version) = current_names
            .get(pin.tool())
            .filter(|version| versions.contains(version))
        {
            assert!(
                current_pins.contains(&(wire.clone(), *version)),
                "shipped_pins.json lists {wire} for {version:?}, but the tool's current definition at that version has a different pin. A schema change needs a new version; never edit a shipped version's pin."
            );
        }
    }
    for (pin, version) in &SHIPPED.legacy {
        let VersionedSchemaPin::Tp1(legacy) = VersionedSchemaPin::parse(pin).unwrap() else {
            panic!("{pin} sits under `legacy` in shipped_pins.json, which holds only tp1 pins");
        };
        let versioned = VersionedSchemaPin::Tp2(ToolMajorPin::new(
            legacy.tool,
            legacy.schema_digest,
            version.major,
        ));
        assert!(
            contains_version(&versioned.encode().unwrap(), *version),
            "{pin} maps to a version whose tp2 pin is missing from shipped_pins.json `versions`"
        );
    }
}

#[test]
fn tool_catalog_contract_admission_vectors_use_the_provider_check() {
    let sample: Value =
        serde_json::from_str(cortexkit_role_tool_provider::vectors::TOOL_VERSIONS_JSON).unwrap();
    let tool: CatalogTool = serde_json::from_value(sample["catalog"]["tools"][0].clone()).unwrap();
    let history: BTreeMap<String, ToolVersion> =
        serde_json::from_value(sample["shipped_tp1"].clone()).unwrap();
    for case in sample["admission"].as_array().unwrap() {
        let request = &case["request"];
        assert_eq!(request["name"], tool.name);
        let pin = forwarding::check_call_pin_with_history(&request["schema_pin"], &tool, |pin| {
            history.get(pin).copied()
        });
        let validate = || forwarding::validate_arguments(&tool.input_schema, &request["arguments"]);
        match case["outcome"].as_str().unwrap() {
            "admitted" => pin.and_then(|_| validate()).unwrap(),
            "argument_refusal" => {
                pin.unwrap();
                // The example echo schema permits extra fields. Use Prefrontal's
                // closed knowhow schema to check that the new locale is refused.
                let arguments = json!({"query": request["arguments"]["text"], "locale": request["arguments"]["locale"]});
                assert_eq!(
                    crate::runner_head_tools::validate("knowhow", &arguments)
                        .unwrap_err()
                        .code,
                    "invalid_request"
                );
            }
            "tool_major_changed" => {
                let error = pin.unwrap_err();
                assert_eq!(error.code, case["refusal"]["code"]);
                assert_eq!(error.detail.unwrap(), case["refusal"]["detail"]);
            }
            "invalid_request" => {
                let error = pin.unwrap_err();
                assert_eq!(error.code, "invalid_request");
                assert_eq!(error.detail.unwrap(), case["detail"]);
            }
            _ => panic!("unexpected admission outcome in the contract sample: {case}"),
        }
    }
}

#[test]
fn tool_catalog_admits_a_shipped_tp1_digest_but_keeps_unmapped_refusals() {
    let worker = forwarding::ask_catalog_tool();
    let head = crate::runner_head_tools::catalog_tool("ask").unwrap();
    assert_ne!(worker.schema_digest, head.schema_digest);
    let pin = VersionedSchemaPin::Tp1(SchemaPin::new(
        "ask",
        &worker.schema_digest,
        worker.semantics,
    ));
    forwarding::check_owned_call_pin(&json!(pin.encode().unwrap()), &head).unwrap();

    let digest = "a".repeat(64);
    let pin = VersionedSchemaPin::Tp1(SchemaPin::new("ask", &digest, worker.semantics));
    let error = forwarding::check_owned_call_pin(&json!(pin.encode().unwrap()), &head).unwrap_err();
    assert_eq!(error.code, "tool_schema_changed");
    assert_eq!(
        error.detail.unwrap(),
        json!({"tool":"ask","expected":digest,"current":head.schema_digest})
    );

    let pin = VersionedSchemaPin::Tp1(SchemaPin::new(
        "ask",
        &head.schema_digest,
        head.semantics + 1,
    ));
    let error = forwarding::check_owned_call_pin(&json!(pin.encode().unwrap()), &head).unwrap_err();
    assert_eq!(error.code, "tool_semantics_changed");
    assert_eq!(
        error.detail.unwrap(),
        json!({"tool":"ask","expected":head.semantics+1,"current":head.semantics})
    );
}

#[test]
fn existing_head_ask_pins_still_admit_reads_after_optional_selectors_are_added() {
    let head = crate::runner_head_tools::catalog_tool("ask").unwrap();
    assert_eq!(head.version, Some(ToolVersion::new(1, 8, 0)));
    for pin in [
        "tp1:ask:030bdd05068eadd2413204dcfc5498dd5ce6350a4bd6098cb2cda7a20bbbdd39:1",
        "tp2:ask:030bdd05068eadd2413204dcfc5498dd5ce6350a4bd6098cb2cda7a20bbbdd39:1",
        "tp2:ask:9de1cd9fe6983522685b17060de8ec70f227eafd3cbdb4237191f498f3a673fc:1",
        "tp2:ask:7a2244dbcff350adf2dabad9f354f7cba5b9e5633477317c448810a0dc4526cb:1",
        "tp2:ask:59f71404a7805c902437657336bf911f29c4be7efff0deff9e182bb45788a29d:1",
        "tp2:ask:95fbf787b28a290b7244d6b17f37b5c30ba45b401a2f604f57c589417ab2b2eb:1",
        "tp2:ask:7d8adebdc4c5b8305bb17b2ab3cae9b38b0ba521729139ddc549c7c499fc7c5d:1",
    ] {
        forwarding::check_owned_call_pin(&json!(pin), &head).unwrap();
    }
    crate::runner_head_tools::validate("ask", &json!({"action":"read", "id":"ask-old"})).unwrap();
}
