use std::collections::BTreeSet;
use std::fmt::Debug;

use prefrontal_core::harness::{
    AbortActor, ArtifactPointerEvent, CanonicalIngressEvent, CapabilityReport, CompletedStop,
    ControlCapabilities, ControlSupport, ControlVerb, EmulationStrategy, FailureClass, PublicEvent,
    SessionEndKind, TurnOutcome, UndeterminedReason,
};
use prefrontal_core::manager::CanonicalStatus;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;

const FIXTURE_JSON: &str = include_str!("../fixtures/harness_vocab/vectors.json");

#[derive(Debug, Deserialize)]
struct FixtureFile {
    vectors: Vec<Vector>,
}

#[derive(Debug, Deserialize)]
struct Vector {
    #[serde(rename = "enum")]
    enum_name: String,
    variant: String,
    wire: String,
}

fn fixtures() -> FixtureFile {
    serde_json::from_str(FIXTURE_JSON).expect("harness vocabulary fixture parses")
}

fn assert_vector<T>(vector: &Vector, expected: T, variant_name: fn(&T) -> &'static str)
where
    T: DeserializeOwned + Serialize + PartialEq + Debug,
{
    let decoded: T = serde_json::from_str(&vector.wire).unwrap_or_else(|error| {
        panic!(
            "{}:{} must deserialize: {error}",
            vector.enum_name, vector.variant
        )
    });
    assert_eq!(decoded, expected, "{}:{}", vector.enum_name, vector.variant);
    assert_eq!(
        variant_name(&decoded),
        vector.variant,
        "{}",
        vector.enum_name
    );
    assert_eq!(
        serde_json::to_string(&decoded).expect("vector value serializes"),
        vector.wire,
        "{}:{} must preserve exact committed bytes",
        vector.enum_name,
        vector.variant
    );
}

fn canonical_ingress_variant(value: &CanonicalIngressEvent) -> &'static str {
    match value {
        CanonicalIngressEvent::SessionStatus { .. } => "session_status",
        CanonicalIngressEvent::SessionActivity { .. } => "session_activity",
        CanonicalIngressEvent::SessionCompacted { .. } => "session_compacted",
        CanonicalIngressEvent::SessionError { .. } => "session_error",
        CanonicalIngressEvent::ToolCall { .. } => "tool_call",
        CanonicalIngressEvent::TodoUpdated { .. } => "todo_updated",
        CanonicalIngressEvent::SessionDeleted { .. } => "session_deleted",
    }
}

fn public_event_variant(value: &PublicEvent) -> &'static str {
    match value {
        PublicEvent::TurnStarted => "turn_started",
        PublicEvent::TurnEnded { .. } => "turn_ended",
        PublicEvent::SessionEnded { .. } => "session_ended",
        PublicEvent::CompactionMarker => "compaction_marker",
        PublicEvent::TurnError { .. } => "turn_error",
        PublicEvent::PartDelta { .. } => "part_delta",
        PublicEvent::ResyncMarker { .. } => "resync_marker",
        PublicEvent::ArtifactCreated(_) => "artifact_created",
        PublicEvent::ArtifactSealed(_) => "artifact_sealed",
    }
}

fn turn_outcome_variant(value: &TurnOutcome) -> &'static str {
    match value {
        TurnOutcome::Completed { .. } => "completed",
        TurnOutcome::Aborted { .. } => "aborted",
        TurnOutcome::Failed { .. } => "failed",
        TurnOutcome::Undetermined { .. } => "undetermined",
    }
}

fn completed_stop_variant(value: &CompletedStop) -> &'static str {
    match value {
        CompletedStop::Natural => "natural",
        CompletedStop::Length => "length",
    }
}

fn abort_actor_variant(value: &AbortActor) -> &'static str {
    match value {
        AbortActor::Caller => "caller",
    }
}

fn failure_class_variant(value: &FailureClass) -> &'static str {
    match value {
        FailureClass::ProviderCapacity => "provider_capacity",
        FailureClass::ProviderQuota => "provider_quota",
        FailureClass::Auth => "auth",
        FailureClass::Transport => "transport",
        FailureClass::Harness => "harness",
        FailureClass::SubstrateUnavailable => "substrate_unavailable",
        FailureClass::Unknown => "unknown",
    }
}

fn undetermined_reason_variant(value: &UndeterminedReason) -> &'static str {
    match value {
        UndeterminedReason::SourceLost => "source_lost",
        UndeterminedReason::HarnessGap => "harness_gap",
        UndeterminedReason::MappingUnversioned => "mapping_unversioned",
    }
}

fn session_end_kind_variant(value: &SessionEndKind) -> &'static str {
    match value {
        SessionEndKind::Aborted => "aborted",
        SessionEndKind::Deleted => "deleted",
        SessionEndKind::Crashed => "crashed",
    }
}

fn control_verb_variant(value: &ControlVerb) -> &'static str {
    match value {
        ControlVerb::Abort => "abort",
        ControlVerb::ModelSwitch => "model_switch",
        ControlVerb::Enqueue => "enqueue",
        ControlVerb::Steer => "steer",
        ControlVerb::Prompt => "prompt",
    }
}

fn emulation_strategy_variant(value: &EmulationStrategy) -> &'static str {
    match value {
        EmulationStrategy::AbortResendWithContext => "abort_resend_with_context",
        EmulationStrategy::EnqueueNextTurn => "enqueue_next_turn",
    }
}

fn control_support_variant(value: &ControlSupport) -> &'static str {
    match value {
        ControlSupport::Native => "native",
        ControlSupport::Emulated { .. } => "emulated",
        ControlSupport::Unsupported => "unsupported",
    }
}

fn capability_report() -> CapabilityReport {
    CapabilityReport {
        session_id: "session-1".into(),
        controls: ControlCapabilities {
            abort: ControlSupport::Native,
            model_switch: ControlSupport::Native,
            enqueue: ControlSupport::Native,
            steer: ControlSupport::Emulated {
                strategy: EmulationStrategy::EnqueueNextTurn,
            },
            prompt: ControlSupport::Native,
        },
        part_delta: ControlSupport::Unsupported,
    }
}

#[test]
fn harness_vocab_vectors_round_trip_exact_bytes() {
    let fixture = fixtures();

    for vector in &fixture.vectors {
        match (vector.enum_name.as_str(), vector.variant.as_str()) {
            ("canonical_ingress_event", "session_status") => assert_vector(
                vector,
                CanonicalIngressEvent::SessionStatus {
                    session_id: "session-1".into(),
                    status: CanonicalStatus::Idle,
                },
                canonical_ingress_variant,
            ),
            ("canonical_ingress_event", "session_activity") => assert_vector(
                vector,
                CanonicalIngressEvent::SessionActivity {
                    session_id: "session-1".into(),
                },
                canonical_ingress_variant,
            ),
            ("canonical_ingress_event", "session_compacted") => assert_vector(
                vector,
                CanonicalIngressEvent::SessionCompacted {
                    session_id: "session-1".into(),
                },
                canonical_ingress_variant,
            ),
            ("canonical_ingress_event", "session_error") => assert_vector(
                vector,
                CanonicalIngressEvent::SessionError {
                    session_id: "session-1".into(),
                    name: "ProviderError".into(),
                    message: "capacity unavailable".into(),
                },
                canonical_ingress_variant,
            ),
            ("canonical_ingress_event", "tool_call") => assert_vector(
                vector,
                CanonicalIngressEvent::ToolCall {
                    session_id: "session-1".into(),
                    name: "bash".into(),
                    input: json!({"command": "pwd"}),
                    message_id: Some("message-1".into()),
                    part_id: Some("part-1".into()),
                },
                canonical_ingress_variant,
            ),
            ("canonical_ingress_event", "todo_updated") => assert_vector(
                vector,
                CanonicalIngressEvent::TodoUpdated {
                    session_id: "session-1".into(),
                },
                canonical_ingress_variant,
            ),
            ("canonical_ingress_event", "session_deleted") => assert_vector(
                vector,
                CanonicalIngressEvent::SessionDeleted {
                    session_id: "session-1".into(),
                },
                canonical_ingress_variant,
            ),
            ("public_event", "turn_started") => {
                assert_vector(vector, PublicEvent::TurnStarted, public_event_variant)
            }
            ("public_event", "turn_ended") => assert_vector(
                vector,
                PublicEvent::TurnEnded {
                    outcome: TurnOutcome::Completed {
                        stop: CompletedStop::Natural,
                    },
                },
                public_event_variant,
            ),
            ("public_event", "session_ended") => assert_vector(
                vector,
                PublicEvent::SessionEnded {
                    kind: SessionEndKind::Aborted,
                },
                public_event_variant,
            ),
            ("public_event", "compaction_marker") => {
                assert_vector(vector, PublicEvent::CompactionMarker, public_event_variant)
            }
            ("public_event", "turn_error") => assert_vector(
                vector,
                PublicEvent::TurnError {
                    name: "ProviderError".into(),
                    message: "capacity unavailable".into(),
                },
                public_event_variant,
            ),
            ("public_event", "part_delta") => assert_vector(
                vector,
                PublicEvent::PartDelta {
                    message_id: "message-1".into(),
                    part_id: "part-1".into(),
                    field: "text".into(),
                    delta: "hello".into(),
                },
                public_event_variant,
            ),
            ("public_event", "resync_marker") => assert_vector(
                vector,
                PublicEvent::ResyncMarker {
                    from_generation: 7,
                    to_generation: 8,
                },
                public_event_variant,
            ),
            ("public_event", "artifact_created") => assert_vector(
                vector,
                PublicEvent::ArtifactCreated(ArtifactPointerEvent {
                    artifact_id: "art_0123456789abcdef".into(),
                    title: "proof.pdf".into(),
                    mime: "application/pdf".into(),
                    byte_count: Some(42),
                    sealed: true,
                }),
                public_event_variant,
            ),
            ("public_event", "artifact_sealed") => assert_vector(
                vector,
                PublicEvent::ArtifactSealed(ArtifactPointerEvent {
                    artifact_id: "art_0123456789abcdef".into(),
                    title: "proof.pdf".into(),
                    mime: "application/pdf".into(),
                    byte_count: Some(42),
                    sealed: true,
                }),
                public_event_variant,
            ),
            ("turn_outcome", "completed") => assert_vector(
                vector,
                TurnOutcome::Completed {
                    stop: CompletedStop::Length,
                },
                turn_outcome_variant,
            ),
            ("turn_outcome", "aborted") => assert_vector(
                vector,
                TurnOutcome::Aborted {
                    by: AbortActor::Caller,
                },
                turn_outcome_variant,
            ),
            ("turn_outcome", "failed") => assert_vector(
                vector,
                TurnOutcome::Failed {
                    class: FailureClass::ProviderCapacity,
                },
                turn_outcome_variant,
            ),
            ("turn_outcome", "undetermined") => assert_vector(
                vector,
                TurnOutcome::Undetermined {
                    reason: UndeterminedReason::SourceLost,
                },
                turn_outcome_variant,
            ),
            ("completed_stop", "natural") => {
                assert_vector(vector, CompletedStop::Natural, completed_stop_variant)
            }
            ("completed_stop", "length") => {
                assert_vector(vector, CompletedStop::Length, completed_stop_variant)
            }
            ("abort_actor", "caller") => {
                assert_vector(vector, AbortActor::Caller, abort_actor_variant)
            }
            ("failure_class", "provider_capacity") => assert_vector(
                vector,
                FailureClass::ProviderCapacity,
                failure_class_variant,
            ),
            ("failure_class", "provider_quota") => {
                assert_vector(vector, FailureClass::ProviderQuota, failure_class_variant)
            }
            ("failure_class", "auth") => {
                assert_vector(vector, FailureClass::Auth, failure_class_variant)
            }
            ("failure_class", "transport") => {
                assert_vector(vector, FailureClass::Transport, failure_class_variant)
            }
            ("failure_class", "harness") => {
                assert_vector(vector, FailureClass::Harness, failure_class_variant)
            }
            ("failure_class", "substrate_unavailable") => assert_vector(
                vector,
                FailureClass::SubstrateUnavailable,
                failure_class_variant,
            ),
            ("failure_class", "unknown") => {
                assert_vector(vector, FailureClass::Unknown, failure_class_variant)
            }
            ("undetermined_reason", "source_lost") => assert_vector(
                vector,
                UndeterminedReason::SourceLost,
                undetermined_reason_variant,
            ),
            ("undetermined_reason", "harness_gap") => assert_vector(
                vector,
                UndeterminedReason::HarnessGap,
                undetermined_reason_variant,
            ),
            ("undetermined_reason", "mapping_unversioned") => assert_vector(
                vector,
                UndeterminedReason::MappingUnversioned,
                undetermined_reason_variant,
            ),
            ("session_end_kind", "aborted") => {
                assert_vector(vector, SessionEndKind::Aborted, session_end_kind_variant)
            }
            ("session_end_kind", "deleted") => {
                assert_vector(vector, SessionEndKind::Deleted, session_end_kind_variant)
            }
            ("session_end_kind", "crashed") => {
                assert_vector(vector, SessionEndKind::Crashed, session_end_kind_variant)
            }
            ("control_verb", "abort") => {
                assert_vector(vector, ControlVerb::Abort, control_verb_variant)
            }
            ("control_verb", "model_switch") => {
                assert_vector(vector, ControlVerb::ModelSwitch, control_verb_variant)
            }
            ("control_verb", "enqueue") => {
                assert_vector(vector, ControlVerb::Enqueue, control_verb_variant)
            }
            ("control_verb", "steer") => {
                assert_vector(vector, ControlVerb::Steer, control_verb_variant)
            }
            ("control_verb", "prompt") => {
                assert_vector(vector, ControlVerb::Prompt, control_verb_variant)
            }
            ("emulation_strategy", "abort_resend_with_context") => assert_vector(
                vector,
                EmulationStrategy::AbortResendWithContext,
                emulation_strategy_variant,
            ),
            ("emulation_strategy", "enqueue_next_turn") => assert_vector(
                vector,
                EmulationStrategy::EnqueueNextTurn,
                emulation_strategy_variant,
            ),
            ("control_support", "native") => {
                assert_vector(vector, ControlSupport::Native, control_support_variant)
            }
            ("control_support", "emulated") => assert_vector(
                vector,
                ControlSupport::Emulated {
                    strategy: EmulationStrategy::AbortResendWithContext,
                },
                control_support_variant,
            ),
            ("control_support", "unsupported") => {
                assert_vector(vector, ControlSupport::Unsupported, control_support_variant)
            }
            ("capability_report", "all_v1_controls") => {
                let decoded: CapabilityReport = serde_json::from_str(&vector.wire)
                    .expect("capability report vector deserializes");
                assert_eq!(decoded, capability_report());
                assert_eq!(serde_json::to_string(&decoded).unwrap(), vector.wire);
            }
            unknown => panic!("unrecognized harness vocabulary vector {unknown:?}"),
        }
    }
}

#[test]
fn harness_vocab_vector_census_is_complete() {
    const EXPECTED: &[(&str, &str)] = &[
        ("canonical_ingress_event", "session_status"),
        ("canonical_ingress_event", "session_activity"),
        ("canonical_ingress_event", "session_compacted"),
        ("canonical_ingress_event", "session_error"),
        ("canonical_ingress_event", "tool_call"),
        ("canonical_ingress_event", "todo_updated"),
        ("canonical_ingress_event", "session_deleted"),
        ("public_event", "turn_started"),
        ("public_event", "turn_ended"),
        ("public_event", "session_ended"),
        ("public_event", "compaction_marker"),
        ("public_event", "turn_error"),
        ("public_event", "part_delta"),
        ("public_event", "resync_marker"),
        ("public_event", "artifact_created"),
        ("public_event", "artifact_sealed"),
        ("turn_outcome", "completed"),
        ("turn_outcome", "aborted"),
        ("turn_outcome", "failed"),
        ("turn_outcome", "undetermined"),
        ("completed_stop", "natural"),
        ("completed_stop", "length"),
        ("abort_actor", "caller"),
        ("failure_class", "provider_capacity"),
        ("failure_class", "provider_quota"),
        ("failure_class", "auth"),
        ("failure_class", "transport"),
        ("failure_class", "harness"),
        ("failure_class", "substrate_unavailable"),
        ("failure_class", "unknown"),
        ("undetermined_reason", "source_lost"),
        ("undetermined_reason", "harness_gap"),
        ("undetermined_reason", "mapping_unversioned"),
        ("session_end_kind", "aborted"),
        ("session_end_kind", "deleted"),
        ("session_end_kind", "crashed"),
        ("control_verb", "abort"),
        ("control_verb", "model_switch"),
        ("control_verb", "enqueue"),
        ("control_verb", "steer"),
        ("control_verb", "prompt"),
        ("emulation_strategy", "abort_resend_with_context"),
        ("emulation_strategy", "enqueue_next_turn"),
        ("control_support", "native"),
        ("control_support", "emulated"),
        ("control_support", "unsupported"),
        ("capability_report", "all_v1_controls"),
    ];

    let fixture = fixtures();
    let actual: Vec<_> = fixture
        .vectors
        .iter()
        .map(|vector| (vector.enum_name.as_str(), vector.variant.as_str()))
        .collect();
    let actual_set: BTreeSet<_> = actual.iter().copied().collect();
    let expected_set: BTreeSet<_> = EXPECTED.iter().copied().collect();

    assert_eq!(
        actual.len(),
        actual_set.len(),
        "duplicate vocabulary vector"
    );
    assert_eq!(
        actual_set, expected_set,
        "missing or unexpected vocabulary vector"
    );
}
