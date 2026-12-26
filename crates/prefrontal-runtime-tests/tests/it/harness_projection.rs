use prefrontal_core::harness::{
    ArtifactPointerEvent, HarnessRunObservation, ProjectionFold, ProjectionObservation, PublicEvent,
};
use prefrontal_core::manager::CanonicalStatus;
use prefrontal_core_module::harness_attach::{
    harness_v1_event_body, map_llm_runner_lineage, SessionProjection,
};
use prefrontal_core_module::harness_display::{
    DisplayChunk, DisplayPartType, DisplayStreamFrame, HarnessV1StreamEvent,
};
use prefrontal_core_module::llm_runner_consumer::LlmRunnerLineageRunState;

#[test]
fn lineage_boundary_census_runs_every_module_variant_through_the_core_fold() {
    let rows = [
        (
            LlmRunnerLineageRunState::Idle,
            HarnessRunObservation::Idle,
            true,
        ),
        (
            LlmRunnerLineageRunState::Active,
            HarnessRunObservation::Active,
            false,
        ),
        (
            LlmRunnerLineageRunState::Paused,
            HarnessRunObservation::Paused,
            false,
        ),
        (
            LlmRunnerLineageRunState::Interrupted,
            HarnessRunObservation::Interrupted,
            true,
        ),
        (
            LlmRunnerLineageRunState::Completed,
            HarnessRunObservation::Completed,
            true,
        ),
        (
            LlmRunnerLineageRunState::MaxSteps,
            HarnessRunObservation::MaxSteps,
            true,
        ),
        (
            LlmRunnerLineageRunState::Cancelled,
            HarnessRunObservation::Cancelled,
            true,
        ),
        (
            LlmRunnerLineageRunState::Error,
            HarnessRunObservation::Error,
            true,
        ),
        (
            LlmRunnerLineageRunState::TransformUnavailable,
            HarnessRunObservation::TransformUnavailable,
            true,
        ),
        (
            LlmRunnerLineageRunState::Unknown,
            HarnessRunObservation::Unknown,
            true,
        ),
    ];

    assert_eq!(rows.len(), 10, "lineage boundary census");
    for (module_state, core_state, starts_active) in rows {
        let baseline = if starts_active {
            CanonicalStatus::Active
        } else {
            CanonicalStatus::Idle
        };
        let mut actual = ProjectionFold::new();
        let mut expected = ProjectionFold::new();
        let _ = actual.observe(ProjectionObservation::Status(baseline));
        let _ = expected.observe(ProjectionObservation::Status(baseline));

        let actual_events = actual.observe(ProjectionObservation::Lineage(map_llm_runner_lineage(
            module_state,
        )));
        let expected_events = expected.observe(ProjectionObservation::Lineage(core_state));
        assert_eq!(actual_events, expected_events, "{module_state:?}");
        assert_eq!(
            actual.status(),
            expected.status(),
            "{module_state:?} status"
        );
    }
}

#[test]
fn harness_v1_encoder_is_byte_pinned() {
    let bytes = harness_v1_event_body(&PublicEvent::PartDelta {
        message_id: "msg_1".to_string(),
        part_id: "prt_1".to_string(),
        field: "text".to_string(),
        delta: "hello".to_string(),
    })
    .expect("encode harness_v1 frame");
    assert_eq!(
        bytes,
        br#"{"op":"harness_v1","body":{"kind":"part_delta","payload":{"message_id":"msg_1","part_id":"prt_1","field":"text","delta":"hello"}}}"#
    );
}

#[test]
fn artifact_created_event_is_pointer_only_and_byte_pinned() {
    let event =
        HarnessV1StreamEvent::Projection(PublicEvent::ArtifactCreated(ArtifactPointerEvent {
            artifact_id: "art_0123456789abcdef".to_string(),
            title: "proof.pdf".to_string(),
            mime: "application/pdf".to_string(),
            byte_count: Some(42),
            sealed: true,
        }));
    assert_eq!(
        harness_v1_event_body(&event).unwrap(),
        br#"{"op":"harness_v1","body":{"kind":"artifact_created","payload":{"artifactId":"art_0123456789abcdef","title":"proof.pdf","mime":"application/pdf","byteCount":42,"sealed":true}}}"#
    );
}

#[test]
fn ring_overflow_emits_display_gap_and_drops_oldest() {
    let projection = SessionProjection::new(2).unwrap();
    projection.observe(ProjectionObservation::Status(CanonicalStatus::Idle));
    projection.observe(ProjectionObservation::Status(CanonicalStatus::Active));
    projection.observe(ProjectionObservation::SessionCompacted);
    projection.observe(ProjectionObservation::SessionError {
        name: "ProviderNotice".to_string(),
        message: "retrying".to_string(),
    });

    assert_eq!(
        projection.retained_stream_events(),
        vec![
            HarnessV1StreamEvent::Display(DisplayStreamFrame::DisplayGap),
            HarnessV1StreamEvent::Projection(PublicEvent::TurnError {
                name: "ProviderNotice".to_string(),
                message: "retrying".to_string(),
            }),
        ]
    );
}

#[test]
fn display_frame_encoder_uses_the_additive_harness_v1_kind() {
    let bytes = harness_v1_event_body(&HarnessV1StreamEvent::Display(
        DisplayStreamFrame::Display {
            session_id: "ses_1".into(),
            message_id: "msg_1".into(),
            chunk: "hello".into(),
            part_type: DisplayPartType::Text,
        },
    ))
    .unwrap();
    assert_eq!(
        bytes,
        br#"{"op":"harness_v1","body":{"kind":"display","sessionID":"ses_1","messageID":"msg_1","chunk":"hello","partType":"text"}}"#
    );
}

#[test]
fn display_reattach_resumes_at_live_edge_with_gap_and_no_replay() {
    let projection = SessionProjection::new(16).unwrap();
    projection.observe_display(DisplayChunk {
        session_id: "ses_1".into(),
        message_id: "msg_1".into(),
        chunk: "stale".into(),
        part_type: DisplayPartType::Text,
    });
    projection.reattach_display();

    assert_eq!(
        projection.retained_stream_events(),
        vec![HarnessV1StreamEvent::Display(
            DisplayStreamFrame::DisplayGap
        )]
    );
}

#[test]
fn terminal_emits_display_end_exactly_once() {
    let projection = SessionProjection::new(16).unwrap();
    projection.observe(ProjectionObservation::Status(CanonicalStatus::Active));
    projection.observe_display(DisplayChunk {
        session_id: "ses_1".into(),
        message_id: "msg_1".into(),
        chunk: "final".into(),
        part_type: DisplayPartType::Text,
    });
    projection.observe(ProjectionObservation::Status(CanonicalStatus::Idle));
    projection.observe(ProjectionObservation::Status(CanonicalStatus::Idle));

    let end_count = projection
        .retained_stream_events()
        .iter()
        .filter(|event| {
            matches!(
                event,
                HarnessV1StreamEvent::Display(DisplayStreamFrame::DisplayEnd)
            )
        })
        .count();
    assert_eq!(end_count, 1);
}
