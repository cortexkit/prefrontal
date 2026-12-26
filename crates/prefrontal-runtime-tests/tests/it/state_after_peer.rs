use crate::render_examples;
use crate::render_peer::SEND_ID_CASES;
use prefrontal_core_module::peer_render;

use std::collections::BTreeMap;

use serde_json::json;

#[test]
fn minute_bucket_assignment_matches_state_and_is_idempotent_across_printed_outcomes() {
    let mut assigned = BTreeMap::new();

    for case in SEND_ID_CASES {
        let example = render_examples::example("peer", case);
        let first = peer_render::dispatch(peer_render::OP_RENDER, &example.input)
            .unwrap_or_else(|error| panic!("{case} first call failed: {error:?}"));
        let replay = peer_render::dispatch(peer_render::OP_RENDER, &example.input)
            .unwrap_or_else(|error| panic!("{case} replay failed: {error:?}"));
        assert_eq!(first.get("state_after"), replay.get("state_after"));

        example.check_state(&first["state_after"]);

        let mut alternate_input = example.input;
        alternate_input["outcome"] = json!({
            "outcome": "refused",
            "refusal": { "code": "name_unknown", "message": "different printed result" }
        });
        let alternate = peer_render::dispatch(peer_render::OP_RENDER, &alternate_input)
            .unwrap_or_else(|error| panic!("{case} alternate call failed: {error:?}"));
        assert_ne!(first.get("rendered_text"), alternate.get("rendered_text"));
        assert_eq!(first.get("state_after"), alternate.get("state_after"));

        assigned.insert(
            *case,
            first["state_after"]["send_id"]
                .as_str()
                .expect("state send_id must be a string")
                .to_string(),
        );
    }

    assert_ne!(
        assigned["send_id_before_minute_boundary"],
        assigned["send_id_at_minute_boundary"]
    );
    assert_eq!(
        assigned["send_id_at_minute_boundary"],
        assigned["send_id_after_minute_boundary"]
    );
}
