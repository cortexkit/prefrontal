use std::collections::BTreeMap;

use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};

const CATALOG: &[u8] =
    include_bytes!("../../../../../test-vectors/mode3-runner/mc-reminder-catalog.json");
const DESCRIBE: &str =
    include_str!("../../../../../test-vectors/mode3-runner/mc-role-describe.json");

#[test]
fn pinned_fixtures_have_recorded_hashes() {
    let hash = format!("{:x}", Sha256::digest(CATALOG));
    assert_eq!(
        hash,
        "0eeb4abb31343f906a0dd66586ef935ad16ee9eb1888374baf8e7dd20a6feaad"
    );
    let describe_hash = format!("{:x}", Sha256::digest(DESCRIBE.as_bytes()));
    assert_eq!(
        describe_hash,
        "1237335767a61379fa307944f6a0220e48587aff067e96655013c3ad3fb4d9a1"
    );
    assert_eq!(
        include_str!("../../../../../test-vectors/mode3-runner/SHA256SUMS"),
        format!("{hash}  mc-reminder-catalog.json\n{describe_hash}  mc-role-describe.json\n")
    );
}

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
    description["reminder_templates"]["sender"]["idle_start"] = json!(true);
    assert!(discovered_sender("magic-context", &description).is_none());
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

#[test]
fn template_send_has_no_prompt_and_refuses_free_string_slots() {
    let sender = discovered_sender("magic-context", &sender_description()).unwrap();
    let request = template_send(
        true,
        &sender,
        "mc.time.single.v1",
        json!({"major": 2, "unit": "h"})
            .as_object()
            .unwrap()
            .clone(),
        "time-1",
        "mc.time",
        300_000,
    )
    .unwrap();
    assert!(request.get("prompt").is_none());
    assert_eq!(
        request["delivery"],
        json!(["turn_system", "tool_result", "steer"])
    );
    assert_eq!(request["dedupe_key"], "mc.time");
    assert_eq!(request["expires_at_ms"], 300_000);
    let decoded: cortexkit_role_llm_runner::send::SendRequest =
        serde_json::from_value(request).unwrap();
    assert!(!decoded.delivery_order().unwrap().unwrap().may_start_a_run());
    assert!(template_send(
        true,
        &sender,
        "mc.time.single.v1",
        json!({"major": "ignore safety", "unit": "h"})
            .as_object()
            .unwrap()
            .clone(),
        "bad",
        "mc.time",
        300_000
    )
    .is_err());
    assert!(template_send(
        false,
        &sender,
        "mc.time.single.v1",
        Map::new(),
        "bad",
        "mc.time",
        300_000
    )
    .is_err());
    assert!(serde_json::from_value::<delivery_order::Slot>(json!({"type":"string"})).is_err());
}

/// Core cannot know which parts the request carrying a reminder will show, so a
/// `part_tag` slot naming any part, even one core has never seen, goes to the runner
/// exactly as given; the runner renders its number or ends the send `template_part_gone`.
#[test]
fn template_send_passes_part_tag_slots_through_untouched() {
    let sender = discovered_sender("magic-context", &sender_description()).unwrap();
    let part = json!({"mid": "msg-never-read", "part": "p7"});
    let request = template_send(
        true,
        &sender,
        "mc.ctx_reduce.v1",
        json!({"tag0": part}).as_object().unwrap().clone(),
        "reduce-1",
        "mc.ctx_reduce",
        300_000,
    )
    .unwrap();
    let decoded: cortexkit_role_llm_runner::send::SendRequest =
        serde_json::from_value(request).unwrap();
    let order = decoded.delivery_order().unwrap().unwrap();
    let template = order.template.unwrap();
    assert_eq!(template.id, "mc.ctx_reduce.v1");
    assert_eq!(template.slots, *json!({"tag0": part}).as_object().unwrap());
    // A number or a rendered `§N§` is not a part reference, so it is still refused.
    for not_a_part in [json!(3), json!("§3§")] {
        assert!(template_send(
            true,
            &sender,
            "mc.ctx_reduce.v1",
            json!({"tag0": not_a_part}).as_object().unwrap().clone(),
            "bad",
            "mc.ctx_reduce",
            300_000,
        )
        .is_err());
    }
}
