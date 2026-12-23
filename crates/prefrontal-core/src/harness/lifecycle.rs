//! Durable lifecycle contract for prefrontal-owned harness processes.
//!
//! The executor performs process I/O, but it never owns this state. A caller must
//! persist a [`PortIntent`] before spawning and a [`ProcessIdentity`] before an
//! instance can become ready. Keeping those barriers distinct lets boot recovery
//! distinguish "a port was reserved but spawn is unknown" from "this exact process
//! was durably identified", and prevents a redrive from issuing a second spawn.

use serde::{Deserialize, Serialize};

/// Canonical harness names accepted by the lifecycle registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleHarness {
    Opencode,
    Broca,
    Pi,
}

impl LifecycleHarness {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Opencode => "opencode",
            Self::Broca => "broca",
            Self::Pi => "pi",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "opencode" => Some(Self::Opencode),
            "broca" => Some(Self::Broca),
            "pi" => Some(Self::Pi),
            _ => None,
        }
    }
}

/// The adapter type determines whether a network endpoint can be persisted as
/// process identity: a TCP server has an OS-selected endpoint to record, while
/// a stdio child has no endpoint to persist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessAdapterClass {
    TcpServer,
    Stdio,
}

impl HarnessAdapterClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TcpServer => "tcp_server",
            Self::Stdio => "stdio",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "tcp_server" => Some(Self::TcpServer),
            "stdio" => Some(Self::Stdio),
            _ => None,
        }
    }
}

/// Whether prefrontal controls a process or merely records an attached endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessOwnership {
    Attached,
    Owned,
}

impl HarnessOwnership {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Attached => "attached",
            Self::Owned => "owned",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "attached" => Some(Self::Attached),
            "owned" => Some(Self::Owned),
            _ => None,
        }
    }
}

/// The target lifecycle state requested by the placement authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredHarnessState {
    Running,
    Stopped,
}

impl DesiredHarnessState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopped => "stopped",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "running" => Some(Self::Running),
            "stopped" => Some(Self::Stopped),
            _ => None,
        }
    }
}

/// The last durable observation. `PortIntent` is deliberately not an identity
/// observation: a crash there must be reconciled, never blindly respawned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedHarnessState {
    Stopped,
    PortIntent,
    /// A stdio adapter's durable spawn intent. It has no endpoint allocation,
    /// but still precedes the process effect and must be reconciled on boot.
    StdioSpawnIntent,
    IdentityPersisted,
    Ready,
    Dead,
    Stopping,
    GiveUp,
    Orphaned,
}

impl ObservedHarnessState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stopped => "stopped",
            Self::PortIntent => "port_intent",
            Self::StdioSpawnIntent => "stdio_spawn_intent",
            Self::IdentityPersisted => "identity_persisted",
            Self::Ready => "ready",
            Self::Dead => "dead",
            Self::Stopping => "stopping",
            Self::GiveUp => "give_up",
            Self::Orphaned => "orphaned",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "stopped" => Some(Self::Stopped),
            "port_intent" => Some(Self::PortIntent),
            "stdio_spawn_intent" => Some(Self::StdioSpawnIntent),
            "identity_persisted" => Some(Self::IdentityPersisted),
            "ready" => Some(Self::Ready),
            "dead" => Some(Self::Dead),
            "stopping" => Some(Self::Stopping),
            "give_up" => Some(Self::GiveUp),
            "orphaned" => Some(Self::Orphaned),
            _ => None,
        }
    }
}

/// The effect represented by a stable operation identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleOperationKind {
    Spawn,
    Restart,
    Stop,
}

impl LifecycleOperationKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Spawn => "spawn",
            Self::Restart => "restart",
            Self::Stop => "stop",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "spawn" => Some(Self::Spawn),
            "restart" => Some(Self::Restart),
            "stop" => Some(Self::Stop),
            _ => None,
        }
    }
}

/// A durable operation identity. Repeating an operation with this identity is a
/// re-entry, not permission to create another external effect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleOperation {
    pub operation_id: String,
    pub kind: LifecycleOperationKind,
    pub generation: u64,
    pub recorded_at_ms: i64,
}

/// The allocation recorded before a child can be spawned. It does not assert that
/// a child ever bound the port or that a process identity has been verified.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PortIntent {
    pub port: u16,
    pub recorded_at_ms: i64,
}

/// The complete pre-traffic process identity. The executor may only report this
/// after it verifies the PID, command line digest, and process start time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    /// Present only for adapters that bind a TCP listener. Stdio adapters retain
    /// absence rather than inventing a sentinel endpoint or port zero.
    pub endpoint_host: Option<String>,
    pub endpoint_port: Option<u16>,
    pub pid: u32,
    pub spawn_time_ms: i64,
    /// Opaque digest bytes, kept as bytes so the store preserves the executor's
    /// exact digest representation rather than re-encoding it.
    pub cmdline_digest: Vec<u8>,
    pub persisted_at_ms: i64,
}

/// Optional session provenance. Pi requires it in v1; the machine-scoped
/// OpenCode worker leaves it absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessSessionScope {
    pub session_id: String,
    pub directory_ref: String,
}

/// Failure phases are part of the exact same-signature comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessFailurePhase {
    PortAllocation,
    /// A raced parent-side ephemeral-port allocation. This is retriable but is
    /// not process-crash evidence and must not contribute to a signature strike.
    BindConflict,
    Spawn,
    Identity,
    Readiness,
    HealthProbe,
    Recovery,
    Stop,
}

impl HarnessFailurePhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PortAllocation => "port_allocation",
            Self::BindConflict => "bind_conflict",
            Self::Spawn => "spawn",
            Self::Identity => "identity",
            Self::Readiness => "readiness",
            Self::HealthProbe => "health_probe",
            Self::Recovery => "recovery",
            Self::Stop => "stop",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "port_allocation" => Some(Self::PortAllocation),
            "bind_conflict" => Some(Self::BindConflict),
            "spawn" => Some(Self::Spawn),
            "identity" => Some(Self::Identity),
            "readiness" => Some(Self::Readiness),
            "health_probe" => Some(Self::HealthProbe),
            "recovery" => Some(Self::Recovery),
            "stop" => Some(Self::Stop),
            _ => None,
        }
    }
}

/// The boot-breaker-compatible byte prefix used in a failure signature.
pub const FAILURE_ERROR_PREFIX_BYTES: usize = 120;
/// A race while binding an automatically assigned (port 0) ephemeral port gets
/// a fresh allocation at most three times before the executor reports a typed
/// terminal outcome.
pub const BIND_CONFLICT_RETRY_LIMIT: u32 = 3;

/// Three consecutive unsuccessful observations make the current generation
/// dead. A healthy observation resets this progression.
pub const HEALTH_PROBE_MISS_THRESHOLD: u32 = 3;

/// Preserve the same UTF-8-safe prefix boundary as the boot breaker. Keeping
/// this helper in the pure core lets lifecycle storage and the module's boot
/// breaker share one byte-for-byte signature discipline without a crate cycle.
pub fn error_prefix_text(error: &str) -> &str {
    let mut end = error.len().min(FAILURE_ERROR_PREFIX_BYTES);
    while !error.is_char_boundary(end) {
        end -= 1;
    }
    &error[..end]
}

/// The durable failure signature stores the exact bytes selected by the shared
/// boot-breaker prefix discipline.
pub fn error_prefix(error: &str) -> Vec<u8> {
    error_prefix_text(error).as_bytes().to_vec()
}

/// The existing terminate-or-orphan policy's selected disposition. The executor
/// receives this from the prefrontal authority; it does not derive new process
/// ownership criteria from an identity mismatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileDisposition {
    Orphan,
    Terminate,
}

impl ReconcileDisposition {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Orphan => "orphan",
            Self::Terminate => "terminate",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "orphan" => Some(Self::Orphan),
            "terminate" => Some(Self::Terminate),
            _ => None,
        }
    }
}

/// One independently checked identity condition used to verify that an existing
/// process belongs to the requested lifecycle generation without child cooperation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdoptionIdentityLeg {
    PidLiveness,
    CommandLinePort,
    CommandLineDigest,
    WorkingDirectory,
    ProcessStartTime,
    AdapterIdentity,
}

impl AdoptionIdentityLeg {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PidLiveness => "pid_liveness",
            Self::CommandLinePort => "command_line_port",
            Self::CommandLineDigest => "command_line_digest",
            Self::WorkingDirectory => "working_directory",
            Self::ProcessStartTime => "process_start_time",
            Self::AdapterIdentity => "adapter_identity",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pid_liveness" => Some(Self::PidLiveness),
            "command_line_port" => Some(Self::CommandLinePort),
            "command_line_digest" => Some(Self::CommandLineDigest),
            "working_directory" => Some(Self::WorkingDirectory),
            "process_start_time" => Some(Self::ProcessStartTime),
            "adapter_identity" => Some(Self::AdapterIdentity),
            _ => None,
        }
    }
}

/// Durable evidence for a failed process adoption. `policy_source` records the
/// caller-selected terminate-or-orphan policy that supplied `applied_disposition`;
/// lifecycle reconciliation does not invent a disposition from the failed check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdoptionRefusalEvidence {
    pub policy_source: String,
    pub failed_leg: AdoptionIdentityLeg,
    pub applied_disposition: ReconcileDisposition,
}

/// Retained evidence and the exact signature material for a lifecycle failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessFailureEvidence {
    pub phase: HarnessFailurePhase,
    pub error_prefix: Vec<u8>,
    /// This must already be scrubbed by the effect boundary; lifecycle records
    /// never need credentials to reconcile a process.
    pub detail: String,
    pub observed_at_ms: i64,
}

impl HarnessFailureEvidence {
    pub fn from_detail(phase: HarnessFailurePhase, detail: String, observed_at_ms: i64) -> Self {
        Self {
            phase,
            error_prefix: error_prefix(&detail),
            detail,
            observed_at_ms,
        }
    }
}

/// Restart and cooldown state that must survive a prefrontal restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessRestartLedger {
    pub restart_count: u64,
    /// Bind allocation races are kept apart from process-crash restarts.
    pub bind_conflict_count: u32,
    /// Misses are durable so a module restart cannot turn three missed probes
    /// into three fresh grace periods.
    pub consecutive_probe_misses: u32,
    /// The successful or failed observation that starts the next 15-second
    /// cadence window for this generation.
    pub last_probe_at_ms: Option<i64>,
    pub same_signature_failures: u32,
    pub last_signature: Option<(HarnessFailurePhase, Vec<u8>)>,
    /// The linked router-cooldown identity. It is an opaque key because routing
    /// owns the actual route state and may change its row layout independently.
    pub cooldown_key: Option<String>,
    /// Number of prior give-ups in the current failure progression.
    pub cooldown_level: u32,
    pub cooldown_until_ms: Option<i64>,
}

/// The complete durable row consumed by discovery, routing, and boot recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessInstanceRecord {
    pub instance_id: String,
    pub harness: LifecycleHarness,
    pub adapter_class: HarnessAdapterClass,
    pub ownership: HarnessOwnership,
    pub machine_id: String,
    pub work_directory: String,
    pub session_scope: Option<HarnessSessionScope>,
    pub desired_state: DesiredHarnessState,
    pub observed_state: ObservedHarnessState,
    pub generation: u64,
    pub operation: Option<LifecycleOperation>,
    pub port_intent: Option<PortIntent>,
    pub process_identity: Option<ProcessIdentity>,
    pub restart_ledger: HarnessRestartLedger,
    pub last_failure: Option<HarnessFailureEvidence>,
    /// Retains which adoption proof leg failed and the existing policy's
    /// disposition for the live mismatched process.
    pub last_adoption_refusal: Option<AdoptionRefusalEvidence>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub row_version: u64,
}

/// Immutable coordinates for a newly registered lifecycle record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateHarnessInstanceInput {
    pub instance_id: String,
    pub harness: LifecycleHarness,
    pub adapter_class: HarnessAdapterClass,
    pub ownership: HarnessOwnership,
    pub machine_id: String,
    pub work_directory: String,
    pub session_scope: Option<HarnessSessionScope>,
    pub cooldown_key: Option<String>,
    pub created_at_ms: i64,
}

/// Persist the before-spawn allocation and a stable spawn/restart identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordPortIntentInput {
    pub instance_id: String,
    /// Generation before the next spawn/restart generation is minted.
    pub expected_generation: u64,
    pub operation_id: String,
    pub operation_kind: LifecycleOperationKind,
    pub port: u16,
    pub recorded_at_ms: i64,
}

/// Persist a stdio child intent before spawning. The port-intent transition is
/// intentionally unavailable here because a stdio adapter has no listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordStdioSpawnIntentInput {
    pub instance_id: String,
    /// Generation before the next spawn/restart generation is minted.
    pub expected_generation: u64,
    pub operation_id: String,
    pub operation_kind: LifecycleOperationKind,
    pub recorded_at_ms: i64,
}

/// Persist the complete before-traffic identity barrier after the executor has
/// performed a process observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordProcessIdentityInput {
    pub instance_id: String,
    pub expected_generation: u64,
    pub operation_id: String,
    pub identity: ProcessIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkHarnessHealthyInput {
    pub instance_id: String,
    pub expected_generation: u64,
    pub operation_id: String,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordHarnessFailureInput {
    pub instance_id: String,
    pub expected_generation: u64,
    pub operation_id: String,
    pub phase: HarnessFailurePhase,
    /// Scrub credentials before handing the error to durable lifecycle storage.
    pub detail: String,
    pub observed_at_ms: i64,
    /// The failure cannot clear on a retry (for example the executable does
    /// not exist), so the instance gives up on this first failure instead of
    /// waiting for a second one with the same signature.
    #[serde(default)]
    pub terminal: bool,
}

/// Persist a missed health observation before the executor decides whether the
/// current generation has reached the dead threshold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordHarnessProbeMissInput {
    pub instance_id: String,
    pub expected_generation: u64,
    pub operation_id: String,
    pub detail: String,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordStopIntentInput {
    pub instance_id: String,
    pub expected_generation: u64,
    pub operation_id: String,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordStoppedInput {
    pub instance_id: String,
    pub expected_generation: u64,
    pub operation_id: String,
    pub observed_at_ms: i64,
}

/// An executor's terminal answer after inspecting a durable boot-recovery row.
/// No variant requests a spawn: reconciliation first proves an existing effect,
/// converges to absence, or records an explicit refusal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RecoveryObservation {
    Adopted {
        identity: ProcessIdentity,
    },
    Absent,
    Refused {
        reason: String,
    },
    /// A live process failed an adoption identity leg. The supplied disposition
    /// is the existing caller-owned policy decision, not a lifecycle heuristic.
    AdoptionRefused {
        reason: String,
        evidence: AdoptionRefusalEvidence,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordRecoveryObservationInput {
    pub instance_id: String,
    pub expected_generation: u64,
    pub operation_id: String,
    pub observation: RecoveryObservation,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessInstanceWriteOutcome {
    Applied(HarnessInstanceRecord),
    Existing(HarnessInstanceRecord),
}

impl HarnessInstanceWriteOutcome {
    pub fn record(&self) -> &HarnessInstanceRecord {
        match self {
            Self::Applied(record) | Self::Existing(record) => record,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessFailureOutcome {
    RetryScheduled(HarnessInstanceWriteOutcome),
    GaveUp(HarnessInstanceWriteOutcome),
}

impl HarnessFailureOutcome {
    pub fn record(&self) -> &HarnessInstanceRecord {
        match self {
            Self::RetryScheduled(outcome) | Self::GaveUp(outcome) => outcome.record(),
        }
    }
}

/// The durable result of boot reconciliation. `Refused` is a terminal typed
/// answer: callers must follow terminate-or-orphan policy, never turn it into a
/// fresh spawn request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessRecoveryOutcome {
    Adopted(HarnessInstanceWriteOutcome),
    Absent(HarnessInstanceWriteOutcome),
    Refused(HarnessInstanceWriteOutcome),
}

impl HarnessRecoveryOutcome {
    pub fn record(&self) -> &HarnessInstanceRecord {
        match self {
            Self::Adopted(outcome) | Self::Absent(outcome) | Self::Refused(outcome) => {
                outcome.record()
            }
        }
    }
}

/// Typed refusals are intentionally distinct from storage errors so callers do
/// not turn uncertainty into another spawn attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessLifecycleStoreError {
    NotFound {
        instance_id: String,
    },
    InvalidInput {
        reason: String,
    },
    GenerationMismatch {
        expected: u64,
        current: u64,
    },
    OperationConflict {
        operation_id: String,
    },
    InvalidTransition {
        from: ObservedHarnessState,
        action: &'static str,
    },
    IdentityMismatch {
        reason: String,
    },
    CoolingDown {
        until_ms: i64,
    },
    Storage(String),
}

impl std::fmt::Display for HarnessLifecycleStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound { instance_id } => {
                write!(f, "harness instance not found: {instance_id}")
            }
            Self::InvalidInput { reason } => write!(f, "invalid harness lifecycle input: {reason}"),
            Self::GenerationMismatch { expected, current } => {
                write!(
                    f,
                    "harness generation mismatch: expected {expected}, current {current}"
                )
            }
            Self::OperationConflict { operation_id } => {
                write!(f, "harness lifecycle operation conflict: {operation_id}")
            }
            Self::InvalidTransition { from, action } => {
                write!(f, "cannot {action} from harness state {}", from.as_str())
            }
            Self::IdentityMismatch { reason } => write!(f, "harness identity mismatch: {reason}"),
            Self::CoolingDown { until_ms } => {
                write!(f, "harness lifecycle is cooling down until {until_ms}")
            }
            Self::Storage(message) => write!(f, "harness lifecycle storage: {message}"),
        }
    }
}

impl std::error::Error for HarnessLifecycleStoreError {}

pub type HarnessLifecycleStoreResult<T> = Result<T, HarnessLifecycleStoreError>;

/// Backend-agnostic contract for prefrontal-owned lifecycle state.
pub trait HarnessLifecycleStore {
    fn create_harness_instance(
        &self,
        input: &CreateHarnessInstanceInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome>;
    fn harness_instance(
        &self,
        instance_id: &str,
    ) -> HarnessLifecycleStoreResult<Option<HarnessInstanceRecord>>;
    /// Boot reads every incomplete owned lifecycle operation before it considers
    /// any fresh spawn. Persisted stop intent is included so boot replay cannot
    /// leave a formerly owned process untracked at the stop boundary.
    fn list_owned_harness_instances_for_recovery(
        &self,
    ) -> HarnessLifecycleStoreResult<Vec<HarnessInstanceRecord>>;
    /// Discovery and routing use this query, which is narrower than an observed
    /// state check and enforces the complete persisted identity barrier.
    fn list_ready_owned_harness_instances(
        &self,
        machine_id: &str,
        harness: LifecycleHarness,
    ) -> HarnessLifecycleStoreResult<Vec<HarnessInstanceRecord>>;
    fn record_port_intent(
        &self,
        input: &RecordPortIntentInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome>;
    fn record_stdio_spawn_intent(
        &self,
        input: &RecordStdioSpawnIntentInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome>;
    fn record_process_identity(
        &self,
        input: &RecordProcessIdentityInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome>;
    fn mark_harness_healthy(
        &self,
        input: &MarkHarnessHealthyInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome>;
    fn record_harness_probe_miss(
        &self,
        input: &RecordHarnessProbeMissInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome>;
    fn record_harness_failure(
        &self,
        input: &RecordHarnessFailureInput,
    ) -> HarnessLifecycleStoreResult<HarnessFailureOutcome>;
    fn record_stop_intent(
        &self,
        input: &RecordStopIntentInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome>;
    fn record_stopped(
        &self,
        input: &RecordStoppedInput,
    ) -> HarnessLifecycleStoreResult<HarnessInstanceWriteOutcome>;
    fn record_recovery_observation(
        &self,
        input: &RecordRecoveryObservationInput,
    ) -> HarnessLifecycleStoreResult<HarnessRecoveryOutcome>;
}
