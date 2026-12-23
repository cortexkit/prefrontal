/// How long a wake may be held for a host before it settles undelivered. A host restart takes
/// minutes and a closed project is usually reopened within the working day; a wake held longer
/// than a day describes a state the reader has long moved past, and an unbounded hold would
/// leave a row nothing can settle.
const OWNER_HOLD_MAX_MS: i64 = 24 * 60 * 60_000;
/// The hold bound for a taskless prompt: a message a person typed (a phone send) to a session.
/// Matches the time allowed to recover an initial prompt. It covers a host restart; a person's
/// message surfacing much later is more confusing than a reported failure they can resend.
const TASKLESS_PROMPT_OWNER_HOLD_MAX_MS: i64 = 5 * 60_000;

pub(super) fn owner_hold_bound_for(effect_type: &str, task_id: Option<&str>) -> i64 {
    if effect_type == "prompt_session" && task_id.is_none() {
        TASKLESS_PROMPT_OWNER_HOLD_MAX_MS
    } else {
        OWNER_HOLD_MAX_MS
    }
}
