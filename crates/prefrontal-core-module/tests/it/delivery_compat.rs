use crate::render_examples;
use prefrontal_core_module::delivery::compose_effect_payload;
use serde_json::Value;

/// Recorded completion wakes, and how many hints to read the result each shows.
const FIXTURES: &[(&str, usize)] = &[
    ("completion_hint_appended", 1),
    ("completion_hint_not_appended", 0),
];

struct Fixture {
    effect_type: String,
    payload: Value,
    expected_payload: Value,
    expected_hint_count: usize,
}

fn fixture(name: &str, expected_hint_count: usize) -> Fixture {
    let example = render_examples::example("persona-wake", name);
    Fixture {
        effect_type: example.input["effect_type"]
            .as_str()
            .expect("effect type")
            .to_string(),
        payload: example.input["payload"].clone(),
        expected_payload: serde_json::from_str(&example.recorded_text())
            .expect("wake output is a full JSON payload"),
        expected_hint_count,
    }
}

fn composed_text(payload: &Value) -> Result<Vec<&str>, &'static str> {
    payload
        .get("composed_text")
        .and_then(Value::as_array)
        .ok_or("missing composed_text")?
        .iter()
        .map(|value| value.as_str().ok_or("composed_text contains a non-string"))
        .collect()
}

fn hint_count(text: &[&str]) -> usize {
    text.iter()
        .map(|part| part.matches("work(\"show\"").count())
        .sum()
}

fn for_each_fixture(mut assertion: impl FnMut(&str, Fixture)) {
    for (name, hints) in FIXTURES {
        assertion(name, fixture(name, *hints));
    }
}

#[test]
fn old_bundle_with_new_module_keeps_legacy_parts_and_one_or_zero_hints() {
    for_each_fixture(|name, fixture| {
        let module_payload = compose_effect_payload(&fixture.effect_type, fixture.payload.clone());
        assert_eq!(
            module_payload["parts"], fixture.payload["parts"],
            "{name}: additive contract changed legacy parts"
        );
        let mut old_bundle_input = module_payload;
        old_bundle_input
            .as_object_mut()
            .expect("payload is an object")
            .remove("composed_text");
        let old_bundle_rendered = compose_effect_payload(&fixture.effect_type, old_bundle_input);
        let text = composed_text(&old_bundle_rendered).expect("old bundle renders legacy parts");
        assert_eq!(text, composed_text(&fixture.expected_payload).unwrap());
        assert_eq!(hint_count(&text), fixture.expected_hint_count, "{name}");
    });
}

#[test]
fn replay_of_pre_upgrade_effect_composes_idempotently_for_both_hint_classes() {
    for_each_fixture(|name, fixture| {
        let first = compose_effect_payload(&fixture.effect_type, fixture.payload);
        let second = compose_effect_payload(&fixture.effect_type, first.clone());
        assert_eq!(second, first, "{name}: replay changed the additive payload");
        let text = composed_text(&second).expect("replayed payload is composed");
        assert_eq!(hint_count(&text), fixture.expected_hint_count, "{name}");
    });
}
