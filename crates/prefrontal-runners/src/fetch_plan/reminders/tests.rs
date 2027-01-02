use std::collections::BTreeMap;

use super::*;
use serde_json::{json, Map};

const CATALOG: &[u8] =
    include_bytes!("../../../../../test-vectors/mode3-runner/mc-reminder-catalog.json");
const DESCRIBE: &str =
    include_str!("../../../../../test-vectors/mode3-runner/mc-role-describe.json");

fn expected_slot_kinds(id: &str) -> Value {
    match id {
        "mc.time.single.v1" => json!({"major": "integer", "unit": "enum"}),
        "mc.time.compound.v1" => json!({
            "major": "integer", "major_unit": "enum",
            "minor": "integer", "minor_unit": "enum"
        }),
        _ => {
            assert!(id.starts_with("mc.ctx_reduce."), "unknown template {id}");
            let hints = match id.split('.').nth(4).unwrap() {
                "h0" => 0,
                "h1" => 1,
                "h2" => 2,
                "h3" => 3,
                "h4" => 4,
                _ => panic!("unknown hint count in {id}"),
            };
            let mut slots = json!({"tokens_k": "integer"});
            match id.split('.').nth(3).unwrap() {
                "many" => slots["count"] = json!("integer"),
                "zero" | "one" => {}
                _ => panic!("unknown cardinality in {id}"),
            }
            for index in 0..hints {
                slots[format!("tag{index}")] = json!("part_tag");
            }
            slots
        }
    }
}

// Fixture hashes preserve the capture's provenance; compatibility depends only on
// capability names and the complete template contract, not build-version strings.
fn assert_pinned_describe_contract(description: &Value) {
    assert_eq!(
        description["capabilities"],
        json!(["compacting-preflight/v1"])
    );
    let oracle: BTreeMap<String, String> = serde_json::from_slice(CATALOG).unwrap();
    assert_eq!(oracle.len(), 77);

    let extension = &description["reminder_templates"];
    let advertised = extension["templates"].as_array().unwrap();
    assert_eq!(advertised.len(), oracle.len());
    let advertised: BTreeMap<String, String> = advertised
        .iter()
        .map(|entry| {
            (
                entry["id"].as_str().unwrap().to_owned(),
                entry["digest"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(advertised, oracle);

    let templates = extension["sender"]["templates"].as_array().unwrap();
    assert_eq!(templates.len(), oracle.len());
    for template in templates {
        let id = template["id"].as_str().unwrap();
        let kinds: Map<String, Value> = template["slots"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, slot)| (name.clone(), slot["type"].clone()))
            .collect();
        assert_eq!(Value::Object(kinds), expected_slot_kinds(id), "{id}");
    }

    let sender = discovered_sender("magic-context", description)
        .expect("the pinned MC sender must be discoverable");
    assert_eq!(sender.templates.len(), oracle.len());
    let computed: BTreeMap<String, String> = sender
        .templates
        .iter()
        .map(|template| {
            (
                template.id.clone(),
                delivery_order::template_digest(template),
            )
        })
        .collect();
    assert_eq!(computed, oracle);
}

#[test]
fn pinned_describe_matches_full_template_catalog() {
    let description: Value = serde_json::from_str(DESCRIBE).unwrap();
    assert_pinned_describe_contract(&description);
}

#[test]
fn version_only_changes_preserve_pinned_describe_contract() {
    let mut description: Value = serde_json::from_str(DESCRIBE).unwrap();
    let version = description["implementation_version"].as_str().unwrap();
    description["implementation_version"] = json!(format!("{version}+build-commit"));
    assert_pinned_describe_contract(&description);
}

#[test]
fn stale_tag_slots_still_fail_closed() {
    let mut description = sender_description();
    description["reminder_templates"]["sender"]["templates"][1]["slots"]["tag0"]["type"] =
        json!("tag");
    assert!(serde_json::from_value::<delivery_order::Slot>(json!({"type": "tag"})).is_err());
    assert!(discovered_sender("magic-context", &description).is_none());
}

/// A small Magic Context sender in the 0.4.0 shape: one template with typed scalar
/// slots and one naming a session part through a `part_tag` slot.
fn sender_description() -> Value {
    let time = delivery_order::Template::new(
        "mc.time.single.v1",
        "elapsed: {major}{unit}",
        serde_json::from_value(json!({
            "major": {"type": "integer", "min": 0, "max": 1000},
            "unit": {"type": "enum", "values": ["m", "h"]}
        }))
        .unwrap(),
    );
    let reduce = delivery_order::Template::new(
        "mc.ctx_reduce.v1",
        "oldest reclaimable: {tag0}",
        serde_json::from_value(json!({"tag0": {"type": "part_tag"}})).unwrap(),
    );
    let sender = PlanSender::new("magic-context").with_templates(vec![time, reduce]);
    let templates: Vec<Value> = sender
        .templates
        .iter()
        .map(|template| {
            json!({
                "id": template.id,
                "digest": delivery_order::template_digest(template),
                "delivery": ["turn_system", "tool_result", "steer"],
            })
        })
        .collect();
    json!({"reminder_templates": {"sender": sender, "templates": templates}})
}

#[test]
fn discovery_omits_mismatches_and_never_grants_idle_start() {
    assert!(discovered_sender("magic-context", &json!({"majors": []})).is_none());
    let mut description = sender_description();
    assert_eq!(
        discovered_sender("magic-context", &description)
            .unwrap()
            .templates
            .len(),
        2
    );
    description["reminder_templates"]["sender"]["templates"][0]["text"] = json!("unexpected text");
    let sender = discovered_sender("magic-context", &description).unwrap();
    assert_eq!(sender.templates.len(), 1);
    assert_eq!(sender.templates[0].id, "mc.ctx_reduce.v1");
    for authority in ["idle_start", "interrupt", "person", "yields"] {
        let mut claiming = description.clone();
        claiming["reminder_templates"]["sender"][authority] = json!(true);
        assert!(
            discovered_sender("magic-context", &claiming).is_none(),
            "{authority}"
        );
    }
    let mut succeeding = description.clone();
    succeeding["reminder_templates"]["sender"]["succeeds"] = json!("occipital");
    assert!(discovered_sender("magic-context", &succeeding).is_none());
}

#[test]
fn templates_may_advertise_a_subset_of_delivery_modes() {
    let mut description = sender_description();
    description["reminder_templates"]["templates"][0]["delivery"] = json!(["tool_result"]);
    description["reminder_templates"]["templates"][1]["delivery"] = json!(["steer"]);
    let sender = discovered_sender("magic-context", &description).unwrap();
    assert_eq!(sender.templates.len(), 2);
    for delivery in [
        json!(["shout"]),
        json!(["tool_result", "shout"]),
        json!(["turn_system_cleared"]),
    ] {
        description["reminder_templates"]["templates"][1]["delivery"] = delivery;
        assert_eq!(
            discovered_sender("magic-context", &description)
                .unwrap()
                .templates
                .len(),
            2
        );
    }
    for malformed in [
        json!([]),
        json!(["steer", "steer"]),
        json!(["shout", "shout"]),
        json!([17]),
    ] {
        description["reminder_templates"]["templates"][1]["delivery"] = malformed.clone();
        assert!(
            discovered_sender("magic-context", &description).is_none(),
            "{malformed}"
        );
    }
}

#[test]
fn reminder_sender_authority_follows_the_selected_provider() {
    let mut description = sender_description();
    assert!(discovered_sender("replacement-context", &description).is_none());
    description["reminder_templates"]["sender"]["module"] = json!("replacement-context");
    let sender = discovered_sender("replacement-context", &description).unwrap();
    assert_eq!(sender.module, "replacement-context");
    assert_eq!(sender.templates.len(), 2);
    assert!(discovered_sender("magic-context", &description).is_none());
}
