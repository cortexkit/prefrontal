//! A held Broca ask and its message fallback must never deliver the same answer.
use std::time::Duration;

// Broca's ordinary tool-call ceiling is 120 seconds. Leave time for the reply
// to traverse the route rather than letting the transport time out the ask.
pub const TOOL_WAIT_LIMIT: Duration = Duration::from_secs(110);
pub use prefrontal_core_store::held_worker_ask::CANCELLED_PROCEED_TEXT;

/// The refusal code for appending to an ask the caller did not file. The same
/// code answers an id that does not exist, so a caller cannot use the refusal
/// to learn which request ids are live.
pub const ASK_NOT_OWNER: &str = "ask_not_owner";

/// Whether `caller_session` is the session that filed `ask`: the worker
/// session of the task that asked, or the head session that filed it. Asks are
/// recorded under the bare session, while Broca opens a worker's routes as
/// `alfonso:<session>`, so both sides are compared in their bare form. An
/// empty caller never matches.
pub fn session_is_asker(
    ask: &prefrontal_core::ask::types::AskRequest,
    caller_session: &str,
) -> bool {
    let caller = crate::llm_runner_consumer::unwrap_broca_session(caller_session.trim()).trim();
    !caller.is_empty()
        && crate::llm_runner_consumer::unwrap_broca_session(ask.asker_session_id.trim()) == caller
}

pub enum WaitOutcome {
    Answer(String),
    Cancelled,
    MessageDelivery,
    StillWaiting,
}
