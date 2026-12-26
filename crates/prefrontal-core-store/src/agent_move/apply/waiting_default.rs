//! The deadline of a carried question that goes ahead by its default when nobody
//! answers in time.
//!
//! The deadline is a time on the clock of the computer that recorded it. On a
//! computer whose clock is ahead, the person would have less time left to object, or
//! none. So the package says what the old clock showed when the Fonso's data was
//! frozen, and the question gets here at least the time it had left then.

use rusqlite::Connection;
use serde_json::Value;

use super::{matches, null, Row};

#[cfg(test)]
mod tests;

/// Whether a question of the agent waits with a deadline. Only then does the package
/// need the clock. A question that waits for a supervisor stores the time it will
/// have instead of a deadline.
pub(in crate::agent_move) fn waits(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE asker_agent_id=?1
            AND recipient_kind<>'supervisor' AND answered_at IS NULL AND canceled_at IS NULL
            AND consumed_at IS NULL AND auto_proceeded_at IS NULL
            AND CASE WHEN json_valid(silence_policy_json)
                THEN json_type(silence_policy_json,'$.waitUntil')='integer' END)",
        [agent],
        |r| r.get(0),
    )
}

/// Move the deadline of a waiting question as far as the time it had left at
/// `frozen_at` on the old clock asks for, counted from `now` on this one. It never
/// becomes earlier.
pub(super) fn keep_time_left(row: &mut Row, frozen_at: i64, now: i64) {
    let Some((mut policy, deadline)) = waiting(row) else {
        return;
    };
    let here = now.saturating_add(deadline.saturating_sub(frozen_at));
    if here > deadline {
        policy["waitUntil"] = Value::from(here);
        row.insert(
            "silence_policy_json".into(),
            Value::from(policy.to_string()),
        );
    }
}

/// The silence policy of a question that `waits` counts, and its deadline.
fn waiting(row: &Row) -> Option<(Value, i64)> {
    const ENDS: [&str; 4] = [
        "answered_at",
        "canceled_at",
        "consumed_at",
        "auto_proceeded_at",
    ];
    if matches(row, "recipient_kind", "supervisor") || !ENDS.iter().all(|end| null(row, end)) {
        return None;
    }
    let policy: Value = serde_json::from_str(row.get("silence_policy_json")?.as_str()?).ok()?;
    let deadline = policy.get("waitUntil")?.as_i64()?;
    Some((policy, deadline))
}
