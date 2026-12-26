//! Keep core-owned wire DTOs byte-equal to the recorded routing-handler bodies.
use prefrontal_core_module::routing_cooldown::{PanelMember, PanelSpare};
use prefrontal_core_module::routing_wire::{
    ConcurrencySlotState, NativeUsageFacts, ProviderOutcome, RunnerModel,
};

use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::path::Path;

fn roundtrip<T: DeserializeOwned + Serialize>(input: &Value) -> String {
    let value: T = serde_json::from_value(input.clone()).unwrap();
    // The send adapters encode JSON values, whose map order is stable on the wire.
    String::from_utf8(serde_json::to_vec(&serde_json::to_value(value).unwrap()).unwrap()).unwrap()
}

fn walk(value: &Value, path: &str, fragments: &mut Vec<Value>) {
    match value {
        Value::Array(values) => {
            for (index, value) in values.iter().enumerate() {
                walk(value, &format!("{path}/{index}"), fragments);
            }
        }
        Value::Object(values) => {
            if let Some(runner) = values
                .get("runner")
                .filter(|runner| runner["provider"].is_string() && runner["model"].is_string())
            {
                fragments.push(json!({"kind":"runner","path":format!("{path}/runner"),"input":runner,"encoded":roundtrip::<RunnerModel>(runner)}));
            }
            if let Some(provider) = values
                .get("providerOutcome")
                .filter(|value| value.is_object())
            {
                fragments.push(json!({"kind":"provider","path":format!("{path}/providerOutcome"),"input":provider,"encoded":roundtrip::<ProviderOutcome>(provider)}));
            }
            for (key, value) in values {
                walk(value, &format!("{path}/{key}"), fragments);
            }
        }
        _ => {}
    }
}

#[test]
fn retained_wire_fragments_are_byte_equal_to_recorded_serialization() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let fixture_path =
        root.join("../prefrontal-core-module/fixtures/routing-wire/serialized-fragments.json");
    let mut recorded = Vec::new();
    // Striatum crates/prefrontal-routing-module/fixtures/replay/core.golden.json at d69fe63.
    let source =
        root.join("../prefrontal-core-module/fixtures/routing-wire/replay/core.golden.json");
    let corpus: Value = serde_json::from_slice(&std::fs::read(source).unwrap()).unwrap();
    for case in corpus["cases"].as_array().unwrap() {
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let path = format!("{}/{index}", case["name"].as_str().unwrap());
            walk(step, &path, &mut recorded);
            if step["method"] == "route.record_usage" {
                recorded.push(json!({"kind":"native_usage","path":path,"input":step["params"],"encoded":roundtrip::<NativeUsageFacts>(&step["params"])}));
            }
            if step["method"] == "route.select" {
                if let Some(slots) = step["params"]["concurrencySlots"].as_array() {
                    for slot in slots {
                        recorded.push(json!({"kind":"slot","path":path,"input":slot,"encoded":roundtrip::<ConcurrencySlotState>(slot)}));
                    }
                }
            }
            if step["method"] == "route.select_panel" {
                if let Some(members) = step["reply"]["result"]["members"].as_array() {
                    for member in members {
                        recorded.push(json!({"kind":"member","path":path,"input":member,"encoded":roundtrip::<PanelMember>(member)}));
                    }
                }
                if let Some(spares) = step["reply"]["result"]["runnerUp"].as_array() {
                    for spare in spares {
                        recorded.push(json!({"kind":"spare","path":path,"input":spare,"encoded":roundtrip::<PanelSpare>(spare)}));
                    }
                }
            }
        }
    }
    assert!(recorded.len() >= 30, "wire corpus is unexpectedly small");
    let actual = json!({"source":"prefrontal-routing-module/fixtures/replay/core.golden.json","fragments":recorded});
    if let Some(output) = std::env::var_os("S11_CAPTURE_WIRE_SHAPES") {
        std::fs::write(output, serde_json::to_vec_pretty(&actual).unwrap()).unwrap();
    } else {
        let expected: Value =
            serde_json::from_slice(&std::fs::read(&fixture_path).unwrap()).unwrap();
        assert_eq!(actual, expected, "retained wire bytes changed");
    }
    println!(
        "retained wire fragments: {}",
        actual["fragments"].as_array().unwrap().len()
    );
}

#[test]
fn core_manifests_have_no_routing_implementation_dependencies() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for package in [
        "prefrontal-core",
        "prefrontal-core-store",
        "prefrontal-core-module",
        "prefrontal-test-support",
    ] {
        let manifest =
            std::fs::read_to_string(root.join("..").join(package).join("Cargo.toml")).unwrap();
        assert!(
            !manifest
                .lines()
                .any(|line| line.trim_start().starts_with("prefrontal-routing-")),
            "{package} still depends on a routing implementation"
        );
    }
}
