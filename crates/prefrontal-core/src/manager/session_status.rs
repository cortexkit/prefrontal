//! Canonical session status + the pure predicates the scheduler/poller decide over.
//!
//! The module NEVER classifies a specific harness's raw status STRINGS, because a list of
//! one harness's words is useless to another's adapter. The ADAPTER maps its raw status into `CanonicalStatus`
//! (OpenCode: `busy`/`retry`/`running`→Active, `idle`→Idle, `interrupted`/`deleted`→
//! Terminal; Pi: `isIdle()`+lifecycle; a spawned worker: its `status.json`), and the
//! module decides POLICY over the canonical set. So there is no "unknown status" at the
//! module level: the canonical set is exhaustive; an unmappable raw status is the
//! adapter's error to surface, not a string the module silently mishandles.

use serde::{Deserialize, Serialize};

/// A session's canonical execution state. Applies to BOTH a host session and a spawned
/// worker. `Idle` is the clean RESTING state (turn done, not terminal); `Terminal` is a
/// real end-of-life. Wire shape (adapter-produced): `{"state":"active"}`,
/// `{"state":"idle"}`, `{"state":"terminal","kind":"interrupted"}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum CanonicalStatus {
    /// Streaming / executing a turn.
    Active,
    /// Resting: the turn finished cleanly and the runner is idle. NOT terminal.
    Idle,
    /// The run still owns the session but is NOT generating: it is parked until something
    /// outside it changes (`on` names what). Neither busy nor a completion candidate, and not
    /// terminal either, because the same run continues once the thing it waits on returns.
    /// Wire shape: `{"state":"waiting","on":"auth_required"}`.
    Waiting { on: WaitingOn },
    /// End of life. `kind` distinguishes the cause.
    Terminal { kind: TerminalKind },
}

/// What a `Waiting` run is parked on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitingOn {
    /// The runner cannot reach the request transform the run needs; the run continues when
    /// the transform comes back, and a person cannot usually speed that up.
    TransformUnavailable,
    /// The provider credential expired or was revoked; a person has to re-authenticate, after
    /// which the same run resumes.
    AuthRequired,
    /// A graceful runner restart resumes the same run without a caller send.
    Restart,
    /// The runner paused the run for a reason this build does not name.
    Paused,
}

impl WaitingOn {
    /// Stable snake_case name, used as the terminal reason when the wait is given up on.
    pub fn as_str(self) -> &'static str {
        match self {
            WaitingOn::TransformUnavailable => "transform_unavailable",
            WaitingOn::AuthRequired => "auth_required",
            WaitingOn::Restart => "restart",
            WaitingOn::Paused => "paused",
        }
    }

    /// Whether a person has to act before the run can continue.
    pub fn needs_person(self) -> bool {
        matches!(self, WaitingOn::AuthRequired)
    }
}

/// Why a session reached `Terminal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalKind {
    /// The run was interrupted/aborted (the old `interrupted`).
    Interrupted,
    /// The session was deleted out from under us.
    Deleted,
    /// The session vanished without a clean end (silent crash).
    Crashed,
}

impl CanonicalStatus {
    /// Still doing work (the scheduler's "do not complete / do not watchdog" signal).
    pub fn is_active(self) -> bool {
        matches!(self, CanonicalStatus::Active)
    }

    /// Parked, not generating, not finished (see [`CanonicalStatus::Waiting`]).
    pub fn is_waiting(self) -> bool {
        matches!(self, CanonicalStatus::Waiting { .. })
    }

    /// The clean resting state: a completion CANDIDATE (the completion gate decides), NOT a
    /// completion itself and NOT a terminal error.
    pub fn is_idle(self) -> bool {
        matches!(self, CanonicalStatus::Idle)
    }

    /// A real end-of-life (any `TerminalKind`). `Idle` is deliberately NOT terminal.
    pub fn is_terminal(self) -> bool {
        matches!(self, CanonicalStatus::Terminal { .. })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_is_active_only() {
        let s = CanonicalStatus::Active;
        assert!(s.is_active());
        assert!(!s.is_idle());
        assert!(!s.is_terminal());
    }

    #[test]
    fn idle_is_resting_not_active_not_terminal() {
        let s = CanonicalStatus::Idle;
        assert!(!s.is_active());
        assert!(s.is_idle());
        assert!(
            !s.is_terminal(),
            "idle is the clean resting state, never terminal"
        );
    }

    #[test]
    fn terminal_kinds_are_terminal_not_active_not_idle() {
        for kind in [
            TerminalKind::Interrupted,
            TerminalKind::Deleted,
            TerminalKind::Crashed,
        ] {
            let s = CanonicalStatus::Terminal { kind };
            assert!(s.is_terminal());
            assert!(!s.is_active());
            assert!(!s.is_idle());
        }
    }

    #[test]
    fn waiting_is_neither_active_nor_idle_nor_terminal() {
        for on in [
            WaitingOn::TransformUnavailable,
            WaitingOn::AuthRequired,
            WaitingOn::Restart,
            WaitingOn::Paused,
        ] {
            let s = CanonicalStatus::Waiting { on };
            assert!(s.is_waiting());
            assert!(!s.is_active(), "a parked run is not progressing");
            assert!(!s.is_idle(), "a parked run is not a completion candidate");
            assert!(
                !s.is_terminal(),
                "a parked run resumes under the same run id"
            );
        }
        assert!(!WaitingOn::TransformUnavailable.needs_person());
        assert!(WaitingOn::AuthRequired.needs_person());
    }

    #[test]
    fn wire_shape_round_trips() {
        let cases = [
            (CanonicalStatus::Active, r#"{"state":"active"}"#),
            (CanonicalStatus::Idle, r#"{"state":"idle"}"#),
            (
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Interrupted,
                },
                r#"{"state":"terminal","kind":"interrupted"}"#,
            ),
            (
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed,
                },
                r#"{"state":"terminal","kind":"crashed"}"#,
            ),
            (
                CanonicalStatus::Waiting {
                    on: WaitingOn::AuthRequired,
                },
                r#"{"state":"waiting","on":"auth_required"}"#,
            ),
        ];
        for (status, json) in cases {
            assert_eq!(serde_json::to_string(&status).unwrap(), json);
            assert_eq!(
                serde_json::from_str::<CanonicalStatus>(json).unwrap(),
                status
            );
        }
    }
}
