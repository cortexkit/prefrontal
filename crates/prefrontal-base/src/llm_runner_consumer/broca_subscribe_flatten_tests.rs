use super::*;
use crate::broca_subscribe_flatten_samples::{self as samples, SAMPLES};

#[test]
fn subscribe_flatten_subscription_parser_accepts_every_captured_frame() {
    for (name, bytes) in SAMPLES {
        let parsed = parse_subscription_event(name, bytes, false).unwrap();
        assert!(
            parsed.display.is_none(),
            "{name}: durable content is not a display delta"
        );
        assert!(parsed.display_flush, "{name}");
        assert_eq!(parsed.cursor.unwrap().wal_seq, 3, "{name}");
        assert!(parsed.run_usage.is_none(), "{name}");
        assert!(parsed.run_outcome.is_none(), "{name}");
        assert!(parsed.run_started.is_none(), "{name}");
        assert!(
            matches!(&parsed.events[..], [CanonicalEvent::SessionActivity { session_id }] if session_id.as_str() == *name),
            "{name}"
        );
    }
}

#[test]
fn subscribe_flatten_lifecycle_mapper_does_not_count_nested_tool_parts() {
    for (name, _) in SAMPLES {
        let frame = samples::frame(name);
        let events = map_control_unit_to_canonical_events(name, &frame["unit"], false);
        assert!(
            matches!(&events[..], [CanonicalEvent::SessionActivity { session_id }] if session_id.as_str() == *name),
            "{name}"
        );
    }
}

#[test]
fn subscribe_flatten_display_mapper_does_not_render_control_content() {
    for (name, bytes) in SAMPLES {
        let envelope: LlmRunnerSubscriptionEnvelope = serde_json::from_slice(bytes).unwrap();
        assert!(
            display_event_from_envelope(name, &envelope).is_none(),
            "{name}"
        );
        assert!(
            control_unit_flushes_display(envelope.unit.as_ref().unwrap()),
            "{name}"
        );
    }
}

#[test]
fn subscribe_flatten_typed_message_finished_event_accepts_all_captures() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    for (name, _) in SAMPLES {
        let frame = samples::frame(name);
        assert_eq!(frame["event"]["mid"], "m1", "{name}");
        assert!(
            matches!(
                LiveEvent::decode_strict(&frame["event"]).unwrap(),
                LiveEvent::MessageFinished(_)
            ),
            "{name}"
        );
    }
}
