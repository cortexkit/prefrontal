//! The worker task domain: a task's record, its lifecycle, and the pure decisions
//! about a running worker. Nothing here reads a runner or the clock; the callers in
//! `prefrontal-base` do that and pass the facts in.

pub mod candidacy;
pub mod canonical;
pub mod completion_gate;
pub mod error_classifier;
pub mod provider_policy;
mod provider_refusals;
pub mod rate_limit;
pub mod repeated_calls;
pub mod runner_causes;
pub mod safety_filter;
pub mod session_status;
pub mod store;
pub mod substrate;
pub mod task_record;
pub mod task_state;
pub mod worker_output;

pub use candidacy::{
    apply_event_to_candidacy, is_completion_candidate, CandidateReason, SessionCandidacy,
    FIRST_PROMPT_GRACE_MS,
};
pub use canonical::{
    CanonicalEvent, CanonicalMessage, CanonicalPart, CanonicalTodoItem, CanonicalTodos, StopReason,
};
pub use completion_gate::{decide_completion, CompletionDecision, CompletionSignals};
pub use error_classifier::{is_deliberate_stop, is_transient_connection_error};
pub use rate_limit::{classify_rate_limit_error, RateLimitKind, RateLimitSignalInput};
pub use repeated_calls::{RepeatedCalls, ReportedCall, STUCK_AFTER};
pub use session_status::{CanonicalStatus, TerminalKind, WaitingOn};
pub use store::{
    ManagerStoreError, ManagerStoreResult, ManagerTaskListOrder, ManagerTaskListStatus,
    ManagerTaskPage, ManagerTaskPageQuery, ManagerTaskStore, PrimarySessionEvidence,
    ReservedWorktreePoolSlot, TaskCasOutcome, TaskStateUpdate, WorktreePoolAdoptionOutcome,
    WorktreePoolCasOutcome, WorktreePoolRecord, WorktreePoolState,
};
pub use substrate::{
    is_substrate_owner, SubstrateKind, WorkerSubstrate, BROCA_SUBSTRATE_OWNER, PI_SUBSTRATE_OWNER,
};
pub use task_record::{
    ManagerTaskRecord, RecordTaskEvaluationInput, RecordTaskInput, SnapshotTaskResultInput,
    TaskEvaluationRecord, TaskResultRecord,
};
pub use task_state::{
    apply_task_transition, parse_state_token, public_status_token, state_token, transition_token,
    CanonicalTaskState, PublicTaskStatus, ResumeHost, TaskTransitionEvent, TaskTransitionResult,
    TransitionTokens,
};

pub const SPEND_CONTINUATION_MODEL_UNAVAILABLE: &str = "spend_continuation_model_unavailable";
