//! Core contracts for validation-only spec consults.

use prefrontal_core::consult::{
    legal_transition, ConsultKind, KindTransition, LifecyclePhase, SpecValidationRecord,
    TransitionContext,
};

#[test]
fn validation_marker_is_a_durable_core_record() {
    let record = SpecValidationRecord {
        consult_id: "ct_00000000-0000-4000-8000-000000000112".to_string(),
        validation_only: true,
        requested_at: 1_753_264_000_000,
    };

    let encoded = serde_json::to_value(&record).expect("validation marker serializes");
    assert_eq!(encoded["consult_id"], record.consult_id);
    assert_eq!(encoded["validation_only"], true);
    assert_eq!(encoded["requested_at"], record.requested_at);
    assert_eq!(
        serde_json::from_value::<SpecValidationRecord>(encoded).expect("validation marker decodes"),
        record
    );
}

#[test]
fn observed_validation_phase_history_is_synthesize_then_done() {
    let context = TransitionContext {
        next_round: -1,
        report_ready: true,
        validation_only: true,
        ..TransitionContext::default()
    };
    let transition = legal_transition(
        ConsultKind::Spec,
        LifecyclePhase::Synthesize,
        LifecyclePhase::Done,
        context,
    );
    assert_eq!(
        transition,
        KindTransition::Advance {
            phase: LifecyclePhase::Done,
            round: -1,
        }
    );

    // The observed path has no mint phase between synthesis and completion.
    let observed = match transition {
        KindTransition::Advance { phase, .. } => [LifecyclePhase::Synthesize, phase],
        KindTransition::Illegal => panic!("validation-only completion must be legal"),
    };
    assert_eq!(observed, [LifecyclePhase::Synthesize, LifecyclePhase::Done]);
}
