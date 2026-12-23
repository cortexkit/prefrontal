use crate::render_examples;

use prefrontal_core_module::persona_render::{
    compose_environment, EnvironmentFacts, PersonaDeliveryState,
};
use serde_json::{json, Value};

const CASES: &[&str] = &[
    "environment_suffix_present",
    "environment_suffix_absent",
    "ask_instruction_parts",
    "completion_parts",
    "completion_hint_appended",
    "completion_hint_not_appended",
];
/// A session keeps its first environment and its served material. These cases
/// record which sessions the module still holds afterwards, which the text
/// doesn't show.
const SESSION_CASES: &[&str] = &[
    "freeze_session_taken",
    "freeze_session_not_taken",
    "material_retention_retained",
    "material_retention_pruned",
];

fn delivery_params(facts: &Value, turn_id: &str) -> Value {
    let target = facts.get("target").expect("facts target");
    let environment = json!({
        "cwd": facts["cwd"],
        "platform": facts["platform"],
        "date": facts["date"],
        "timezone": facts["timezone"],
        "locale": facts["locale"],
    });
    json!({
        "context_version": if target["kind"] == "role" { "persona-context/v2" } else { "persona-context/v1" },
        "kind": target["kind"],
        "target": target,
        "context": facts["context"],
        "correlation": { "session_id": facts["sessionID"], "turn_id": turn_id },
        "delivery": { "environment": environment },
    })
}

fn serve(
    state: &mut PersonaDeliveryState,
    facts: &Value,
    turn_id: &str,
    material: &str,
) -> (
    String,
    prefrontal_core_module::persona_render::MaterialTicket,
) {
    let (forwarded, ticket) = state
        .prepare_request(&delivery_params(facts, turn_id))
        .expect("delivery facts must prepare");
    assert!(forwarded.get("delivery").is_none());
    let ticket = ticket.expect("session delivery has a ticket");
    let response = state.finish_response(json!({ "bytes_utf8": material }), &ticket);
    (
        response["composed_text"]
            .as_str()
            .expect("delivery response has composed text")
            .to_string(),
        ticket,
    )
}

fn run_state_case(input: &Value) -> (String, Value) {
    let scenario = input["scenario"].as_str().expect("state scenario");
    let material = input["material"].as_str().expect("state material");
    let mut state = PersonaDeliveryState::default();
    let output = match scenario {
        "freeze_session_taken" => {
            let (output, ticket) = serve(&mut state, &input["facts"], "turn-1", material);
            let before = state.snapshot();
            state.finish_response(json!({ "bytes_utf8": material }), &ticket);
            assert_eq!(
                state.snapshot(),
                before,
                "duplicate settle must be idempotent"
            );
            output
        }
        "freeze_session_not_taken" => {
            serve(&mut state, &input["first"], "turn-1", material);
            serve(&mut state, &input["changed"], "turn-2", material).0
        }
        "material_retention_retained" => serve(&mut state, &input["facts"], "turn-1", material).0,
        "material_retention_pruned" => {
            let (output, _) = serve(&mut state, &input["facts"], "turn-1", material);
            let (_, ticket) = state
                .prepare_request(&delivery_params(&input["facts"], "turn-2"))
                .expect("refused turn must prepare");
            let ticket = ticket.expect("refused turn has a ticket");
            state.fail_request(&ticket);
            let before = state.snapshot();
            state.fail_request(&ticket);
            assert_eq!(
                state.snapshot(),
                before,
                "duplicate refusal must be idempotent"
            );
            output
        }
        other => panic!("unknown state scenario {other}"),
    };
    (output, state.snapshot())
}

#[test]
fn persona_wake_examples_render_byte_for_byte() {
    for example in render_examples::examples("persona-wake", CASES, SESSION_CASES) {
        let input = &example.input;
        let actual = match input["kind"].as_str().expect("case kind") {
            "persona_environment" => {
                let facts = input
                    .get("facts")
                    .filter(|facts| !facts.is_null())
                    .map(|facts| {
                        serde_json::from_value::<EnvironmentFacts>(json!({
                            "cwd": facts["cwd"],
                            "platform": facts["platform"],
                            "date": facts["date"],
                            "timezone": facts["timezone"],
                            "locale": facts["locale"],
                        }))
                        .expect("environment facts must decode")
                    });
                compose_environment(
                    input["material"].as_str().expect("environment material"),
                    facts.as_ref(),
                )
            }
            "wake_delivery" => prefrontal_core_module::delivery::compose_effect_payload(
                input["effect_type"].as_str().expect("effect type"),
                input["payload"].clone(),
            )
            .to_string(),
            "persona_state" => {
                let (output, state) = run_state_case(input);
                example.check_state(&state);
                output
            }
            other => panic!("unknown persona-wake case kind {other}"),
        };
        example.check_text(&actual);
    }
}

#[test]
fn completion_wake_replaces_legacy_hint_without_changing_legacy_parts() {
    let legacy = "<system-reminder>\nBackground task bg_research_1 finished (completed).\nInspect the delivery with work(show).\n</system-reminder>";
    let parts = json!([{ "type": "text", "text": legacy }]);
    let result = prefrontal_core_module::delivery::compose_effect_payload(
        "notify_parent",
        json!({
            "source_task_id": "bg_research_1",
            "source_agent": "explore",
            "parts": parts,
        }),
    );
    assert_eq!(result["parts"], parts);
    assert_eq!(result["composed_text"], json!([
        "<system-reminder>\nWork wi_sk_bg_research_1 finished (completed).\nRead the result with work(\"show\", id=wi_sk_bg_research_1)\n</system-reminder>"
    ]));
}
