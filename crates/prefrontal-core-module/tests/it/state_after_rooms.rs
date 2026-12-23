use crate::render_examples;
use prefrontal_core_module::rooms_render;

/// Signals (hand raises, poll votes) are actionable only for the chair, and only past
/// the chair's signal watermark. Neither recorded acknowledgement carries an event, so this is the
/// one place the rule is exercised; dropping the chair test would select signals
/// for non-chair members and admit events at or below the watermark.
#[test]
fn signal_events_are_selected_for_the_chair_only_and_only_past_the_watermark() {
    let example = render_examples::example("rooms", "ack_member_selected");
    let signal = serde_json::json!({
        "seq": 7,
        "kind": "signal",
        "author": {"kind": "member", "harness": "opencode", "sessionId": "peer"},
        "body": {"signal": "REQUEST_STAGE"}
    });
    let selected = |role: &str, watermark: i64| -> Vec<String> {
        let mut input = example.input.clone();
        input["view"]["events"] = serde_json::json!([signal]);
        input["view"]["member"]["role"] = serde_json::json!(role);
        input["view"]["member"]["signalWatermark"] = serde_json::json!(watermark);
        let out = rooms_render::wait_selection(&input).expect("wait selection");
        out["selected_ids"]
            .as_array()
            .expect("selected_ids")
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    };
    let member = selected("member", 1);
    assert!(
        !member.iter().any(|id| id.contains(":7")),
        "a non-chair member must not select a signal event: {member:?}"
    );
    let chair = selected("chair", 1);
    assert!(
        chair.iter().any(|id| id.contains(":7")),
        "the chair selects a signal past its watermark: {chair:?}"
    );
    let chair_seen = selected("chair", 7);
    assert!(
        !chair_seen.iter().any(|id| id.contains(":7")),
        "a signal at or below the chair's watermark is not selected again: {chair_seen:?}"
    );
}
