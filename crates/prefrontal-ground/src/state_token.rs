//! One reading of the state tokens stored on a task row.
//!
//! Core writes a task row's `task_state` from the state machine's own tokens and its
//! `status_snapshot` from the public status tokens (plus `stalled_suspect`, the public face of
//! a running row whose liveness is being probed). The task-lifecycle checks that ask "is this
//! row finished" (`is_terminal_state_token`) or "did it fail" (the work list's error class)
//! read the token through here, so those replies and lists cannot disagree about a row. A
//! token core never writes is reported as unknown, never guessed into a known state.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

use prefrontal_core::manager::task_state::{parse_state_token, CanonicalTaskState};

/// The public status core writes to `status_snapshot` while a running worker's liveness is
/// being probed; the row's lifecycle state stays `running`.
const STALLED_SUSPECT: &str = "stalled_suspect";

/// The canonical state a stored token means, or `None` for a token core never writes. An
/// unknown token is logged the first time this process sees it.
pub fn stored_state(token: &str) -> Option<CanonicalTaskState> {
    if token == STALLED_SUSPECT {
        return Some(CanonicalTaskState::Running);
    }
    let state = parse_state_token(token);
    if state.is_none() {
        report_unknown_token(token);
    }
    state
}

/// Whether a stored token names a finished task (no further transitions). An unknown token
/// is not a finished state.
pub fn is_terminal_stored_state(token: &str) -> bool {
    stored_state(token).is_some_and(CanonicalTaskState::is_terminal)
}

/// Whether a stored token names a task that finished without completing: it errored, was
/// cancelled, or was interrupted. An unknown token is not one of these.
pub fn is_unsuccessful_stored_state(token: &str) -> bool {
    matches!(
        stored_state(token),
        Some(
            CanonicalTaskState::Error
                | CanonicalTaskState::Cancelled
                | CanonicalTaskState::Interrupt
        )
    )
}

/// Log an unknown stored token once per process. Returns whether this call logged it.
pub fn report_unknown_token(token: &str) -> bool {
    static REPORTED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let mut reported = prefrontal_core::held_memory::once("state_token.unknown_log", &REPORTED)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !reported.insert(token.to_string()) {
        return false;
    }
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] WARN: task row carries unknown state token {token:?}; it is not counted as finished or failed"
    );
    true
}
