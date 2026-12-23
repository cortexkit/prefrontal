use crate::render_examples;
use prefrontal_core_module::peer_render;

/// The generated id decides whether a repeated send is the same message, so the
/// cases on both sides of a minute boundary record it; `state_after_peer` checks
/// the rule itself.
pub const SEND_ID_CASES: &[&str] = &[
    "send_id_before_minute_boundary",
    "send_id_at_minute_boundary",
    "send_id_after_minute_boundary",
];

#[test]
fn peer_examples_render_byte_for_byte() {
    for example in render_examples::examples(
        "peer",
        &[
            "peer_list_registered_external",
            "peer_list_empty_unavailable",
            "peer_send_refusal",
            "inbox_empty_other_scope",
            "inbox_first_page_sender_present",
            "inbox_middle_page_sender_fallback",
            "inbox_last_page",
            "inbox_read_sender_fallback",
        ],
        SEND_ID_CASES,
    ) {
        let reply = peer_render::dispatch(peer_render::OP_RENDER, &example.input)
            .unwrap_or_else(|error| panic!("{} failed to render: {error:?}", example.id));
        example.check_text(reply["rendered_text"].as_str().unwrap());
        assert_eq!(
            reply.get("state_after").is_some(),
            SEND_ID_CASES.contains(&example.id.as_str()),
            "{}: only a send with a generated id returns one",
            example.id
        );
    }
}

#[test]
fn peer_render_dispatcher_owns_exactly_its_wire_operation() {
    assert!(peer_render::handles(peer_render::OP_RENDER));
    assert!(!peer_render::handles("peer.list_inbox"));
    assert!(!peer_render::handles("manager.peer_render"));
    let operations = peer_render::operations();
    assert_eq!(operations.len(), 1);
    assert_eq!(operations[0].name, peer_render::OP_RENDER);
}

#[test]
fn peer_render_refuses_peer_add() {
    let input =
        serde_json::json!({"operation":"peer_add", "outcome":{"outcome":"already_present"}});
    let error = peer_render::dispatch(peer_render::OP_RENDER, &input).unwrap_err();
    assert_eq!(error.code, "invalid_request");
}
