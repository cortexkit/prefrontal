//! The background-task lifecycle state machine. This is the
//! manager's transition authority. Pure: every `(state, event) -> state?` edge is
//! total and side-effect-free, so tests can check the whole lifecycle without I/O.
//!
//! The state set distinguishes the in-flight phases (pending -> starting -> running
//! -> completing), the detached phases a crash/clean-shutdown parks a task in
//! (detached_pending / detached_running, the only resumable states), and the four
//! terminal states (completed / error / cancelled / interrupt). Terminal states
//! accept no events (a late event against a terminalized task is an illegal
//! transition, surfaced rather than silently absorbed).

/// The full canonical lifecycle state (internal; richer than the public status).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CanonicalTaskState {
    Pending,
    Starting,
    Running,
    Completing,
    DetachedPending,
    DetachedRunning,
    Completed,
    Error,
    Cancelled,
    Interrupt,
}

/// The public status the canonical state projects onto (the contract the tools +
/// ledger expose). Several internal states collapse onto one public status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicTaskStatus {
    Pending,
    Running,
    Completed,
    Error,
    Cancelled,
    Interrupt,
}

/// The host disposition observed when an explicit resume is applied to a detached
/// task (the manager probes the host session before resuming).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeHost {
    Requeue,
    Promptable,
    AlreadyFinished,
    Terminal,
    Missing,
}

/// A lifecycle event. Carries the minimal extra signal each transition needs
/// (whether a host session existed at shutdown; the host disposition on resume).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskTransitionEvent {
    SchedulerAcquiredSlot,
    SessionCreatedAndPrompted,
    CrashRecovery {
        has_session: bool,
    },
    CleanDetachShutdown {
        has_session: bool,
    },
    CleanAbortShutdown {
        has_session: bool,
    },
    CompletionDetected,
    SnapshotCommitted,
    SnapshotFailed,
    FallbackRetry,
    /// A `create_session` dispatch provably did NOT leave the module (`NotSent`): roll the
    /// task back Starting→Pending so the promote pass re-dispatches a clean create.
    CreateNotSentRollback,
    SessionError,
    StaleTimeout,
    SessionMissing,
    CancelTask,
    /// The host reported the session was DELETED. Unlike the heuristic drains (StaleTimeout /
    /// CircuitBreakerTrip) which are FENCED from `completing`, this is AUTHORITATIVE: the session
    /// is provably gone and can produce nothing more, so it resolves `completing` immediately
    /// (to Cancelled) instead of stranding the row until the ~15-min recovery deadline fails it
    /// with the wrong reason. It races the completion finalizer's SnapshotCommitted via the CAS;
    /// either winner is a correct terminal (completed-just-in-time vs cancelled-session-gone).
    SessionDeleted,
    CircuitBreakerTrip,
    HostInterrupted,
    ManagerShutdownAbort,
    ExplicitResume {
        host: ResumeHost,
    },
}

/// The result of applying a transition: the next state, or an illegal-transition
/// error carrying the rejected pair (so the caller surfaces it, never guesses).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskTransitionResult {
    Ok {
        previous: CanonicalTaskState,
        next: CanonicalTaskState,
    },
    Illegal {
        previous: CanonicalTaskState,
        error: String,
    },
}

impl CanonicalTaskState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            CanonicalTaskState::Completed
                | CanonicalTaskState::Error
                | CanonicalTaskState::Cancelled
                | CanonicalTaskState::Interrupt
        )
    }

    pub fn is_detached(self) -> bool {
        matches!(
            self,
            CanonicalTaskState::DetachedPending | CanonicalTaskState::DetachedRunning
        )
    }

    /// Only detached tasks may be explicitly resumed.
    pub fn resume_allowed(self) -> bool {
        self.is_detached()
    }

    pub fn public_status(self) -> PublicTaskStatus {
        match self {
            CanonicalTaskState::Pending
            | CanonicalTaskState::Starting
            | CanonicalTaskState::DetachedPending => PublicTaskStatus::Pending,
            CanonicalTaskState::Running
            | CanonicalTaskState::Completing
            | CanonicalTaskState::DetachedRunning => PublicTaskStatus::Running,
            CanonicalTaskState::Completed => PublicTaskStatus::Completed,
            CanonicalTaskState::Error => PublicTaskStatus::Error,
            CanonicalTaskState::Cancelled => PublicTaskStatus::Cancelled,
            CanonicalTaskState::Interrupt => PublicTaskStatus::Interrupt,
        }
    }

    /// Stable token for an event, used in the illegal-transition message.
    fn event_token(event: TaskTransitionEvent) -> &'static str {
        match event {
            TaskTransitionEvent::SchedulerAcquiredSlot => "SCHEDULER_ACQUIRED_SLOT",
            TaskTransitionEvent::SessionCreatedAndPrompted => "SESSION_CREATED_AND_PROMPTED",
            TaskTransitionEvent::CrashRecovery { .. } => "CRASH_RECOVERY",
            TaskTransitionEvent::CleanDetachShutdown { .. } => "CLEAN_DETACH_SHUTDOWN",
            TaskTransitionEvent::CleanAbortShutdown { .. } => "CLEAN_ABORT_SHUTDOWN",
            TaskTransitionEvent::CompletionDetected => "COMPLETION_DETECTED",
            TaskTransitionEvent::SnapshotCommitted => "SNAPSHOT_COMMITTED",
            TaskTransitionEvent::SnapshotFailed => "SNAPSHOT_FAILED",
            TaskTransitionEvent::FallbackRetry => "FALLBACK_RETRY",
            TaskTransitionEvent::CreateNotSentRollback => "CREATE_NOT_SENT_ROLLBACK",
            TaskTransitionEvent::SessionError => "SESSION_ERROR",
            TaskTransitionEvent::StaleTimeout => "STALE_TIMEOUT",
            TaskTransitionEvent::SessionMissing => "SESSION_MISSING",
            TaskTransitionEvent::CancelTask => "CANCEL_TASK",
            TaskTransitionEvent::SessionDeleted => "SESSION_DELETED",
            TaskTransitionEvent::CircuitBreakerTrip => "CIRCUIT_BREAKER_TRIP",
            TaskTransitionEvent::HostInterrupted => "HOST_INTERRUPTED",
            TaskTransitionEvent::ManagerShutdownAbort => "MANAGER_SHUTDOWN_ABORT",
            TaskTransitionEvent::ExplicitResume { .. } => "EXPLICIT_RESUME",
        }
    }
}

/// Apply a lifecycle transition. Returns the next state or an illegal-transition
/// result.
pub fn apply_task_transition(
    previous: CanonicalTaskState,
    event: TaskTransitionEvent,
) -> TaskTransitionResult {
    match next_task_state(previous, event) {
        Some(next) => TaskTransitionResult::Ok { previous, next },
        None => TaskTransitionResult::Illegal {
            previous,
            error: format!(
                "Illegal task transition: {} + {}",
                state_token(previous),
                CanonicalTaskState::event_token(event)
            ),
        },
    }
}

fn next_task_state(
    previous: CanonicalTaskState,
    event: TaskTransitionEvent,
) -> Option<CanonicalTaskState> {
    if previous.is_terminal() {
        return None;
    }
    match previous {
        CanonicalTaskState::Pending => from_pending(event),
        CanonicalTaskState::Starting => from_starting(event),
        CanonicalTaskState::Running => from_running(event),
        CanonicalTaskState::Completing => from_completing(event),
        CanonicalTaskState::DetachedPending => from_detached_pending(event),
        CanonicalTaskState::DetachedRunning => from_detached_running(event),
        // terminal states handled by the guard above.
        _ => None,
    }
}

fn from_pending(event: TaskTransitionEvent) -> Option<CanonicalTaskState> {
    use CanonicalTaskState as S;
    use TaskTransitionEvent as E;
    match event {
        E::SchedulerAcquiredSlot => Some(S::Starting),
        E::CrashRecovery { .. } | E::CleanDetachShutdown { .. } => Some(S::DetachedPending),
        E::CleanAbortShutdown { .. } | E::CancelTask | E::SessionDeleted | E::StaleTimeout => {
            Some(S::Cancelled)
        }
        // A task can still be canonically pending when a failure surfaces: a
        // fallback/router relaunch resets to pending and re-queues, and an async
        // prompt/session error can arrive against that pending task before it
        // re-acquires a slot. Terminalize to error rather than throwing (which would
        // skip startTask's cleanup).
        E::SessionError | E::SessionMissing | E::SnapshotFailed => Some(S::Error),
        _ => None,
    }
}

fn from_starting(event: TaskTransitionEvent) -> Option<CanonicalTaskState> {
    use CanonicalTaskState as S;
    use TaskTransitionEvent as E;
    match event {
        E::SessionCreatedAndPrompted => Some(S::Running),
        // A bound session can finish after its initial prompt landed but before the manager persisted
        // the Running stamp. Durable transcript completion is stronger evidence than that missing
        // intermediate write, so recovery may claim it through the ordinary completing fence.
        E::CompletionDetected => Some(S::Completing),
        // A provably-not-sent create rolls back to pending so the promote pass re-dispatches.
        E::CreateNotSentRollback => Some(S::Pending),
        E::CleanDetachShutdown { .. } | E::CrashRecovery { .. } => Some(S::DetachedPending),
        E::CleanAbortShutdown { has_session } => Some(if has_session {
            S::Interrupt
        } else {
            S::Cancelled
        }),
        E::SessionError | E::SessionMissing | E::SnapshotFailed => Some(S::Error),
        E::CancelTask | E::SessionDeleted => Some(S::Cancelled),
        _ => None,
    }
}

fn from_running(event: TaskTransitionEvent) -> Option<CanonicalTaskState> {
    use CanonicalTaskState as S;
    use TaskTransitionEvent as E;
    match event {
        E::CompletionDetected => Some(S::Completing),
        E::FallbackRetry => Some(S::Starting),
        // A tripped circuit breaker is the worker misbehaving, which the parent can correct
        // with a follow-up prompt: it fails the task (promptable) rather than cancelling it
        // (unpromptable, and reads as an operator's decision).
        E::SessionError | E::SessionMissing | E::CircuitBreakerTrip => Some(S::Error),
        E::StaleTimeout | E::CancelTask | E::SessionDeleted => Some(S::Cancelled),
        E::HostInterrupted | E::ManagerShutdownAbort | E::CleanAbortShutdown { .. } => {
            Some(S::Interrupt)
        }
        E::CrashRecovery { .. } | E::CleanDetachShutdown { .. } => Some(S::DetachedRunning),
        _ => None,
    }
}

fn from_completing(event: TaskTransitionEvent) -> Option<CanonicalTaskState> {
    use CanonicalTaskState as S;
    use TaskTransitionEvent as E;
    match event {
        // The completion finalizer (or its recovery) owns a `completing` row: only its own
        // outcomes resolve it.
        E::SnapshotCommitted => Some(S::Completed),
        E::SnapshotFailed => Some(S::Error),
        // FENCE: the drains (StaleTimeout/CancelTask/CircuitBreakerTrip) and the
        // HostInterrupted cascade do NOT resolve completing; they would hijack the row and
        // drop the completion's notify. They are illegal from completing (the caller treats
        // Illegal{completing} as benign and leaves the completion to finish).
        //   E::StaleTimeout | E::CancelTask | E::CircuitBreakerTrip | E::HostInterrupted => None
        // AUTHORITATIVE session-gone (the host DELETED the session) DOES resolve completing: the
        // session can produce nothing more, so there is no live completion to drop: racing the
        // finalizer's SnapshotCommitted via the CAS, either winner is a correct terminal. Without
        // this, a deleted-mid-completing row strands until the ~15-min recovery deadline.
        // ACCEPTED TRADEOFF: if a `session.deleted` lands in the tiny window between
        // the running→completing claim and the result snapshot, this CAS can WIN over a finalizer
        // that already built a result (no result row exists yet, so forbid_if_result protects
        // nothing) → the just-finished work is reported `cancelled`/session_deleted and its text is
        // dropped. This is WON'T-FIX by design: closing it needs a pre-claim snapshot, but the
        // snapshot is write-once + gated on task_state='completing' (the claim IS the ownership
        // token), so it cannot be written before the claim without breaking that invariant. A user
        // deleting a session mid-completion is an explicit destructive act, and voiding the
        // completion is a defensible outcome over stranding the row for 15 minutes.
        E::SessionDeleted => Some(S::Cancelled),
        // A DELIBERATE process teardown still resolves completing: the manager is stopping, so
        // no concurrent completion is racing (nothing to drop).
        E::CleanAbortShutdown { .. } | E::ManagerShutdownAbort => Some(S::Interrupt),
        E::CleanDetachShutdown { .. } => Some(S::DetachedRunning),
        // A crash mid-snapshot stays completing (recovery re-attempts the snapshot).
        E::CrashRecovery { .. } => Some(S::Completing),
        _ => None,
    }
}

fn from_detached_pending(event: TaskTransitionEvent) -> Option<CanonicalTaskState> {
    use CanonicalTaskState as S;
    use TaskTransitionEvent as E;
    match event {
        E::ExplicitResume { host } => match host {
            ResumeHost::Requeue => Some(S::Pending),
            ResumeHost::Promptable => Some(S::Running),
            _ => None,
        },
        // SessionDeleted legal here too (same reason as from_detached_running): a detached_pending
        // child of a deleted parent must terminalize, not strand.
        E::CleanAbortShutdown { .. } | E::CancelTask | E::SessionDeleted => Some(S::Cancelled),
        _ => None,
    }
}

fn from_detached_running(event: TaskTransitionEvent) -> Option<CanonicalTaskState> {
    use CanonicalTaskState as S;
    use TaskTransitionEvent as E;
    match event {
        E::ExplicitResume { host } => match host {
            ResumeHost::Promptable => Some(S::Running),
            ResumeHost::AlreadyFinished => Some(S::Completing),
            ResumeHost::Terminal => Some(S::Interrupt),
            ResumeHost::Missing => Some(S::Error),
            ResumeHost::Requeue => None,
        },
        // SessionDeleted legal here too (NOT just CancelTask): the handle_session_deleted cascade
        // terminalizes a deleted parent's children via SessionDeleted, and a detached_running child
        // whose parent is GONE can never receive its resume/answer → terminalize, never strand (no
        // cadence loop drives detached tasks, and the deleted parent can never resume it).
        E::CleanAbortShutdown { .. } | E::CancelTask | E::SessionDeleted => Some(S::Cancelled),
        _ => None,
    }
}

/// Stable token for a state, used in the illegal-transition message (matches the TS
/// state strings).
/// The canonical state's persisted token (the `task_state` column value). Public so the
/// module persists exactly what the state machine names.
pub fn state_token(state: CanonicalTaskState) -> &'static str {
    match state {
        CanonicalTaskState::Pending => "pending",
        CanonicalTaskState::Starting => "starting",
        CanonicalTaskState::Running => "running",
        CanonicalTaskState::Completing => "completing",
        CanonicalTaskState::DetachedPending => "detached_pending",
        CanonicalTaskState::DetachedRunning => "detached_running",
        CanonicalTaskState::Completed => "completed",
        CanonicalTaskState::Error => "error",
        CanonicalTaskState::Cancelled => "cancelled",
        CanonicalTaskState::Interrupt => "interrupt",
    }
}

/// Parse a persisted `task_state` token back into the canonical state. `None` for an
/// unknown token (a corrupted/foreign row the module surfaces rather than guesses).
pub fn parse_state_token(token: &str) -> Option<CanonicalTaskState> {
    Some(match token {
        "pending" => CanonicalTaskState::Pending,
        "starting" => CanonicalTaskState::Starting,
        "running" => CanonicalTaskState::Running,
        "completing" => CanonicalTaskState::Completing,
        "detached_pending" => CanonicalTaskState::DetachedPending,
        "detached_running" => CanonicalTaskState::DetachedRunning,
        "completed" => CanonicalTaskState::Completed,
        "error" => CanonicalTaskState::Error,
        "cancelled" => CanonicalTaskState::Cancelled,
        "interrupt" => CanonicalTaskState::Interrupt,
        _ => return None,
    })
}

/// The module's transition seam: given the CURRENT persisted token and an event, return
/// the next token + its public status string, or an `Err` describing the illegal/unknown
/// transition (surfaced, never guessed). This is the single place the module derives the
/// next state, so every state write is state-machine-validated.
pub fn transition_token(
    current_token: &str,
    event: TaskTransitionEvent,
) -> Result<TransitionTokens, String> {
    let previous = parse_state_token(current_token)
        .ok_or_else(|| format!("unknown task_state token: {current_token}"))?;
    match apply_task_transition(previous, event) {
        TaskTransitionResult::Ok { next, .. } => Ok(TransitionTokens {
            task_state: state_token(next),
            public_status: public_status_token(next.public_status()),
            is_terminal: next.is_terminal(),
        }),
        TaskTransitionResult::Illegal { error, .. } => Err(error),
    }
}

/// The token outputs of a validated transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransitionTokens {
    pub task_state: &'static str,
    pub public_status: &'static str,
    pub is_terminal: bool,
}

/// The public status token (the `status_snapshot` column value).
pub fn public_status_token(status: PublicTaskStatus) -> &'static str {
    match status {
        PublicTaskStatus::Pending => "pending",
        PublicTaskStatus::Running => "running",
        PublicTaskStatus::Completed => "completed",
        PublicTaskStatus::Error => "error",
        PublicTaskStatus::Cancelled => "cancelled",
        PublicTaskStatus::Interrupt => "interrupt",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CanonicalTaskState as S;
    use ResumeHost as H;
    use TaskTransitionEvent as E;

    fn ok(previous: S, next: S) -> TaskTransitionResult {
        TaskTransitionResult::Ok { previous, next }
    }

    #[test]
    fn models_the_happy_path_through_completion_snapshot() {
        assert_eq!(
            apply_task_transition(S::Pending, E::SchedulerAcquiredSlot),
            ok(S::Pending, S::Starting)
        );
        assert_eq!(
            apply_task_transition(S::Starting, E::SessionCreatedAndPrompted),
            ok(S::Starting, S::Running)
        );
        assert_eq!(
            apply_task_transition(S::Starting, E::CompletionDetected),
            ok(S::Starting, S::Completing)
        );
        assert_eq!(
            apply_task_transition(S::Running, E::CompletionDetected),
            ok(S::Running, S::Completing)
        );
        assert_eq!(
            apply_task_transition(S::Completing, E::SnapshotCommitted),
            ok(S::Completing, S::Completed)
        );
    }

    #[test]
    fn distinguishes_detached_pending_from_detached_running_during_recovery() {
        assert_eq!(
            apply_task_transition(S::Pending, E::CrashRecovery { has_session: false }),
            ok(S::Pending, S::DetachedPending)
        );
        assert_eq!(
            apply_task_transition(S::Starting, E::CrashRecovery { has_session: false }),
            ok(S::Starting, S::DetachedPending)
        );
        assert_eq!(
            apply_task_transition(S::Starting, E::CrashRecovery { has_session: true }),
            ok(S::Starting, S::DetachedPending)
        );
        assert_eq!(
            apply_task_transition(S::Running, E::CrashRecovery { has_session: true }),
            ok(S::Running, S::DetachedRunning)
        );
        assert_eq!(
            apply_task_transition(S::Completing, E::CrashRecovery { has_session: true }),
            ok(S::Completing, S::Completing)
        );
    }

    #[test]
    fn models_explicit_resume_outcomes() {
        assert_eq!(
            apply_task_transition(S::DetachedPending, E::ExplicitResume { host: H::Requeue }),
            ok(S::DetachedPending, S::Pending)
        );
        assert_eq!(
            apply_task_transition(
                S::DetachedPending,
                E::ExplicitResume {
                    host: H::Promptable
                }
            ),
            ok(S::DetachedPending, S::Running)
        );
        assert_eq!(
            apply_task_transition(
                S::DetachedRunning,
                E::ExplicitResume {
                    host: H::Promptable
                }
            ),
            ok(S::DetachedRunning, S::Running)
        );
        assert_eq!(
            apply_task_transition(
                S::DetachedRunning,
                E::ExplicitResume {
                    host: H::AlreadyFinished
                }
            ),
            ok(S::DetachedRunning, S::Completing)
        );
        assert_eq!(
            apply_task_transition(S::DetachedRunning, E::ExplicitResume { host: H::Terminal }),
            ok(S::DetachedRunning, S::Interrupt)
        );
        assert_eq!(
            apply_task_transition(S::DetachedRunning, E::ExplicitResume { host: H::Missing }),
            ok(S::DetachedRunning, S::Error)
        );
    }

    #[test]
    fn terminalizes_a_pending_task_on_a_failure_event() {
        // The relaunch-race regression: a pending task hit by an async failure must
        // terminalize to error, not throw illegal-transition.
        assert_eq!(
            apply_task_transition(S::Pending, E::SessionError),
            ok(S::Pending, S::Error)
        );
        assert_eq!(
            apply_task_transition(S::Pending, E::SessionMissing),
            ok(S::Pending, S::Error)
        );
        assert_eq!(
            apply_task_transition(S::Pending, E::SnapshotFailed),
            ok(S::Pending, S::Error)
        );
    }

    #[test]
    fn a_tripped_circuit_breaker_fails_a_running_task_so_it_stays_promptable() {
        // Error is the terminal state a follow-up prompt can revive; Cancelled is not.
        assert_eq!(
            apply_task_transition(S::Running, E::CircuitBreakerTrip),
            ok(S::Running, S::Error)
        );
    }

    #[test]
    fn completing_is_fenced_against_drains_but_resolves_deliberate_shutdown() {
        // fence: a `completing` row is owned by the completion finalizer (or its recovery).
        // The drains + a deleted-session/interrupt cascade must NOT hijack it (that would
        // drop the completion's notify). They are ILLEGAL from completing: the caller treats
        // Illegal{completing} as benign ("completion owns this row") and does nothing.
        assert!(matches!(
            apply_task_transition(S::Completing, E::CancelTask),
            TaskTransitionResult::Illegal {
                previous: S::Completing,
                ..
            }
        ));
        assert!(matches!(
            apply_task_transition(S::Completing, E::StaleTimeout),
            TaskTransitionResult::Illegal {
                previous: S::Completing,
                ..
            }
        ));
        assert!(matches!(
            apply_task_transition(S::Completing, E::CircuitBreakerTrip),
            TaskTransitionResult::Illegal {
                previous: S::Completing,
                ..
            }
        ));
        assert!(matches!(
            apply_task_transition(S::Completing, E::HostInterrupted),
            TaskTransitionResult::Illegal {
                previous: S::Completing,
                ..
            }
        ));
        // A DELIBERATE process teardown (clean shutdown/detach) still resolves completing: no
        // concurrent completion is racing it (the manager is stopping), so there is no notify
        // to drop. The completion finalizer + SnapshotCommitted/SnapshotFailed remain legal.
        assert_eq!(
            apply_task_transition(S::Completing, E::SnapshotCommitted),
            ok(S::Completing, S::Completed)
        );
        assert_eq!(
            apply_task_transition(S::Completing, E::CleanAbortShutdown { has_session: true }),
            ok(S::Completing, S::Interrupt)
        );
        assert_eq!(
            apply_task_transition(S::Completing, E::CleanDetachShutdown { has_session: true }),
            ok(S::Completing, S::DetachedRunning)
        );
    }

    #[test]
    fn a_not_sent_create_rolls_starting_back_to_pending() {
        // a provably-not-sent create rolls back to pending (the promote pass
        // re-dispatches a clean create), instead of stranding in starting with a held slot.
        assert_eq!(
            apply_task_transition(S::Starting, E::CreateNotSentRollback),
            ok(S::Starting, S::Pending)
        );
        // It is NOT legal from running (only a starting create can roll back).
        assert!(matches!(
            apply_task_transition(S::Running, E::CreateNotSentRollback),
            TaskTransitionResult::Illegal { .. }
        ));
    }

    #[test]
    fn rejects_illegal_transitions_from_terminal_states() {
        assert_eq!(
            apply_task_transition(
                S::Completed,
                E::ExplicitResume {
                    host: H::Promptable
                }
            ),
            TaskTransitionResult::Illegal {
                previous: S::Completed,
                error: "Illegal task transition: completed + EXPLICIT_RESUME".to_string(),
            }
        );
    }

    #[test]
    fn projects_canonical_state_into_public_status() {
        assert_eq!(
            S::DetachedPending.public_status(),
            PublicTaskStatus::Pending
        );
        assert_eq!(
            S::DetachedRunning.public_status(),
            PublicTaskStatus::Running
        );
        assert_eq!(S::Completing.public_status(), PublicTaskStatus::Running);
        assert_eq!(S::Interrupt.public_status(), PublicTaskStatus::Interrupt);
    }

    #[test]
    fn classifies_terminal_detached_and_resumable_states() {
        assert!(S::Completed.is_terminal());
        assert!(!S::Running.is_terminal());
        assert!(S::DetachedRunning.is_detached());
        assert!(!S::Running.is_detached());
        assert!(S::DetachedPending.resume_allowed());
        assert!(!S::Completed.resume_allowed());
    }
}
