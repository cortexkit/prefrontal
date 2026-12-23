//! Serde-serializable event and control types shared by harness adapters and the
//! canonical event-processing code.
//!
//! This module fixes the additive `harness.v1` schema. Transport wrappers and operation
//! types are defined alongside the code that produces them.

use serde::{Deserialize, Serialize};

use crate::manager::CanonicalStatus;

pub mod lifecycle;
pub mod projection;

pub use lifecycle::{
    error_prefix, error_prefix_text, AdoptionIdentityLeg, AdoptionRefusalEvidence,
    CreateHarnessInstanceInput, DesiredHarnessState, HarnessAdapterClass, HarnessFailureEvidence,
    HarnessFailureOutcome, HarnessFailurePhase, HarnessInstanceRecord, HarnessInstanceWriteOutcome,
    HarnessLifecycleStore, HarnessLifecycleStoreError, HarnessLifecycleStoreResult,
    HarnessOwnership, HarnessRecoveryOutcome, HarnessRestartLedger, HarnessSessionScope,
    LifecycleHarness, LifecycleOperation, LifecycleOperationKind, MarkHarnessHealthyInput,
    ObservedHarnessState, PortIntent, ProcessIdentity, ReconcileDisposition,
    RecordHarnessFailureInput, RecordHarnessProbeMissInput, RecordPortIntentInput,
    RecordProcessIdentityInput, RecordRecoveryObservationInput, RecordStdioSpawnIntentInput,
    RecordStopIntentInput, RecordStoppedInput, RecoveryObservation, BIND_CONFLICT_RETRY_LIMIT,
    FAILURE_ERROR_PREFIX_BYTES, HEALTH_PROBE_MISS_THRESHOLD,
};
pub use projection::{ProjectionFold, ProjectionObservation};

/// The Broca run-state observations mirrored in core so module-side lineage values can
/// cross the boundary without making core depend on the module.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessRunObservation {
    Idle,
    #[serde(alias = "running")]
    Active,
    Paused,
    Interrupted,
    Completed,
    MaxSteps,
    Cancelled,
    Error,
    TransformUnavailable,
    /// Broca could not name the run's state (or named one this build does not know).
    Unknown,
}

/// The ingress events that harness adapters emit to canonical event processing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CanonicalIngressEvent {
    SessionStatus {
        session_id: String,
        status: CanonicalStatus,
    },
    SessionActivity {
        session_id: String,
    },
    SessionCompacted {
        session_id: String,
    },
    SessionError {
        session_id: String,
        name: String,
        message: String,
    },
    ToolCall {
        session_id: String,
        name: String,
        #[serde(default)]
        input: serde_json::Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        part_id: Option<String>,
    },
    TodoUpdated {
        session_id: String,
    },
    SessionDeleted {
        session_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactPointerEvent {
    pub artifact_id: String,
    pub title: String,
    pub mime: String,
    pub byte_count: Option<i64>,
    pub sealed: bool,
}

/// Events projected onto the additive `harness.v1` public stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum PublicEvent {
    TurnStarted,
    TurnEnded {
        outcome: TurnOutcome,
    },
    SessionEnded {
        kind: SessionEndKind,
    },
    CompactionMarker,
    TurnError {
        name: String,
        message: String,
    },
    /// A source-ordered textual delta for one message part.
    PartDelta {
        message_id: String,
        part_id: String,
        field: String,
        delta: String,
    },
    /// Ends continuity between two attachment generations and requires a new baseline.
    ResyncMarker {
        from_generation: u64,
        to_generation: u64,
    },
    ArtifactCreated(ArtifactPointerEvent),
    ArtifactSealed(ArtifactPointerEvent),
}

/// The total result of a terminated turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TurnOutcome {
    Completed { stop: CompletedStop },
    Aborted { by: AbortActor },
    Failed { class: FailureClass },
    Undetermined { reason: UndeterminedReason },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompletedStop {
    Natural,
    Length,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbortActor {
    Caller,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    ProviderCapacity,
    ProviderQuota,
    Auth,
    Transport,
    Harness,
    SubstrateUnavailable,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UndeterminedReason {
    SourceLost,
    HarnessGap,
    MappingUnversioned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionEndKind {
    Aborted,
    Deleted,
    Crashed,
}

/// The v1 control set supported by every adapter. Prompt asks the harness to continue
/// using its normal prompting behavior; steer is a separate control whose emulated
/// implementations report the strategy they use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlVerb {
    Abort,
    ModelSwitch,
    Enqueue,
    Steer,
    Prompt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmulationStrategy {
    AbortResendWithContext,
    EnqueueNextTurn,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ControlSupport {
    Native,
    Emulated { strategy: EmulationStrategy },
    Unsupported,
}

/// Support for every v1 control. Explicit fields prevent an adapter report from
/// silently omitting one member of the closed control set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlCapabilities {
    pub abort: ControlSupport,
    pub model_switch: ControlSupport,
    pub enqueue: ControlSupport,
    pub steer: ControlSupport,
    pub prompt: ControlSupport,
}

/// Capability information for the adapter or plugin source selected for a session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityReport {
    pub session_id: String,
    pub controls: ControlCapabilities,
    /// Daemon attachment arms report native delta service; plugin arms report unsupported.
    pub part_delta: ControlSupport,
}
