//! What a question keeps beside its silence policy, in the same JSON column: the countdown
//! and the note of a question kept for later, and where its current round starts in the
//! thread. `AskSilencePolicy` doesn't have these fields, so its readers don't see them. They
//! see no deadline on a kept question either, because its countdown is stored here instead.

use prefrontal_core::ask::AskSilencePolicy;
use rusqlite::{params, types::Value as SqlValue, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{json_err, parse_json};

const DEADLINE: &str = "waitUntil";
const KEPT: &str = "kept";
const EARLIER_ENTRIES: &str = "earlierThreadEntries";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Kept {
    /// The countdown that stands still, as a time and the deadline seen from it: what lies
    /// between them is left.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) countdown: Option<(i64, i64)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) note: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct StoredPolicy(Map<String, Value>);

impl StoredPolicy {
    pub(super) fn read(conn: &Connection, id: &str) -> rusqlite::Result<Self> {
        let json: Option<String> = conn
            .query_row(
                "SELECT silence_policy_json FROM ask_requests WHERE request_id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        Ok(Self(parse_json(json).unwrap_or_default()))
    }

    fn of(policy: &Option<AskSilencePolicy>) -> rusqlite::Result<Self> {
        match serde_json::to_value(policy).map_err(json_err)? {
            Value::Object(fields) => Ok(Self(fields)),
            _ => Ok(Self::default()),
        }
    }

    fn waits_for_veto(&self) -> bool {
        self.0.get("mode").is_some_and(|mode| mode == "veto_window")
    }

    /// Remove the deadline at which the default would apply, so that none does.
    pub(super) fn take_deadline(&mut self) -> Option<i64> {
        if !self.waits_for_veto() {
            return None;
        }
        let deadline = self.0.get(DEADLINE).and_then(Value::as_i64)?;
        self.0.remove(DEADLINE);
        Some(deadline)
    }

    pub(super) fn set_deadline(&mut self, at_ms: i64) {
        self.0.insert(DEADLINE.into(), at_ms.into());
    }

    pub(super) fn kept(&self) -> Kept {
        self.0
            .get(KEPT)
            .and_then(|kept| Kept::deserialize(kept).ok())
            .unwrap_or_default()
    }

    pub(super) fn set_kept(&mut self, kept: Kept) -> rusqlite::Result<()> {
        if kept == Kept::default() {
            self.0.remove(KEPT);
        } else {
            let kept = serde_json::to_value(kept).map_err(json_err)?;
            self.0.insert(KEPT.into(), kept);
        }
        Ok(())
    }

    /// How many thread entries belong to rounds before the current one.
    pub(super) fn earlier_entries(&self) -> usize {
        self.0
            .get(EARLIER_ENTRIES)
            .and_then(Value::as_u64)
            .and_then(|count| usize::try_from(count).ok())
            .unwrap_or_default()
    }

    fn set_earlier_entries(&mut self, count: usize) {
        if count > 0 {
            self.0.insert(EARLIER_ENTRIES.into(), count.into());
        }
    }

    fn json(&self) -> rusqlite::Result<SqlValue> {
        if self.0.is_empty() {
            return Ok(SqlValue::Null);
        }
        serde_json::to_string(&self.0)
            .map(SqlValue::Text)
            .map_err(json_err)
    }

    pub(super) fn write(&self, conn: &Connection, id: &str) -> rusqlite::Result<()> {
        conn.execute(
            "UPDATE ask_requests SET silence_policy_json=?2 WHERE request_id=?1",
            params![id, self.json()?],
        )?;
        Ok(())
    }
}

/// The policy column of an open question whose asker changed it at `at`. A question kept for
/// later stays kept: the countdown that the change started stands still from its beginning.
pub(super) fn updated(
    conn: &Connection,
    id: &str,
    policy: &Option<AskSilencePolicy>,
    at: i64,
) -> rusqlite::Result<SqlValue> {
    let stored = StoredPolicy::read(conn, id)?;
    let mut kept = stored.kept();
    let mut next = StoredPolicy::of(policy)?;
    next.set_earlier_entries(stored.earlier_entries());
    if super::keep_for_later::is_kept(conn, id)? {
        if let Some(deadline) = next.take_deadline() {
            kept.countdown = Some((at, deadline));
        } else if !next.waits_for_veto() {
            kept.countdown = None;
        }
    }
    next.set_kept(kept)?;
    next.json()
}

/// The policy column of a question that is asked again with a further round, after a thread
/// of `thread_entries`. It's no longer kept for later, but the person's note stays readable.
pub(super) fn asked_again(
    conn: &Connection,
    id: &str,
    policy: &Option<AskSilencePolicy>,
    thread_entries: usize,
) -> rusqlite::Result<SqlValue> {
    let mut next = StoredPolicy::of(policy)?;
    next.set_earlier_entries(thread_entries);
    next.set_kept(Kept {
        countdown: None,
        note: StoredPolicy::read(conn, id)?.kept().note,
    })?;
    next.json()
}

pub(super) fn reopened(
    policy: AskSilencePolicy,
    thread_entries: usize,
) -> rusqlite::Result<SqlValue> {
    let mut next = StoredPolicy::of(&Some(policy))?;
    next.set_earlier_entries(thread_entries);
    next.json()
}
