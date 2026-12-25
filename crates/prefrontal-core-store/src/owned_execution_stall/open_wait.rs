//! Waits that nothing says the end of. The runner reports no deadline and no
//! scheduled retry, and nobody else tells the owner about them, so the owner
//! hears of one after an hour and again every six hours while it lasts.

use rusqlite::{params, Transaction};
use serde::{Deserialize, Serialize};

use super::{
    post, prior_stall, utc, Movement, OwnedExecution, OPEN_WAIT, OPEN_WAIT_NOTICE_MS,
    OPEN_WAIT_REPEAT_MS,
};

/// A tool call the runner holds until its result arrives.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HeldCallOfWait {
    pub call_key: String,
    pub tool: String,
    /// The call ends with the owner's answer to a question.
    pub awaits_parent: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct OpenWait {
    /// None when the runner waits for something other than a tool call.
    pub call: Option<HeldCallOfWait>,
    /// The runner's own word for why it waits.
    pub reason: Option<String>,
    /// When the call was held, or when core first saw a wait without a call.
    pub started_at_ms: i64,
}

/// How the wait is kept in the task's `wait:task` movement row. The wrapper
/// tells it apart from a [`super::HeldToolWait`], which has a deadline.
#[derive(Serialize, Deserialize)]
struct Stored {
    open_wait: OpenWait,
}

impl OpenWait {
    pub(super) fn encode(&self) -> String {
        let stored = Stored {
            open_wait: self.clone(),
        };
        serde_json::to_string(&stored).expect("open wait serializes")
    }

    pub(super) fn decode(raw: &str) -> Option<Self> {
        serde_json::from_str::<Stored>(raw)
            .ok()
            .map(|stored| stored.open_wait)
    }

    /// Another call or another reason is another wait. The start isn't compared:
    /// core sees a wait without a call at a new time on every pass.
    pub(super) fn is_same(&self, other: &Self) -> bool {
        self.call == other.call && self.reason == other.reason
    }
}

impl OwnedExecution {
    /// When the hour of the current open wait began.
    fn open_wait_counted_from(&self, wait: &OpenWait) -> i64 {
        match &wait.call {
            // The owner knew about the question until it closed. The answer may
            // still be on its way to the call after that.
            Some(call) if call.awaits_parent => wait
                .started_at_ms
                .max(self.question_closed_at.unwrap_or(wait.started_at_ms)),
            Some(_) => wait.started_at_ms,
            // Without a call to name the wait, only its reason is compared. An
            // execution that moved in between waits for that reason once more.
            None => wait.started_at_ms.max(self.movement.at_ms),
        }
    }

    pub(super) fn open_wait_deadline(&self) -> Option<i64> {
        let wait = self.open_wait.as_ref()?;
        Some(
            self.open_wait_counted_from(wait)
                .saturating_add(OPEN_WAIT_NOTICE_MS),
        )
    }

    /// The notice about `wait`. `told` counts the earlier ones about the same wait.
    pub(super) fn open_wait_text(
        &self,
        wait: &OpenWait,
        label: &str,
        told: i64,
        closing: &str,
        now: i64,
    ) -> String {
        let id = &self.execution_id;
        let reason = wait.reason.as_deref().unwrap_or("not given");
        let hours = now.saturating_sub(wait.started_at_ms) / 3_600_000;
        let since = format!("{} ({hours} h)", utc(wait.started_at_ms));
        let what = match (&wait.call, told) {
            (Some(call), 0) => format!("has been held in its {} call since {since}", call.tool),
            (Some(call), _) => format!("is still held in its {} call, since {since}", call.tool),
            (None, 0) => format!("has waited for its runner since {since}, outside any tool call"),
            (None, _) => {
                format!("still waits for its runner, since {since}, outside any tool call")
            }
        };
        let why = match &wait.call {
            Some(call) if call.awaits_parent => match self.question_closed_at {
                Some(at) if at >= wait.started_at_ms => format!(
                    "Its question to you was closed at {}, but the call hasn't ended.",
                    utc(at)
                ),
                _ => "No open question to you is recorded for that call, so nothing says when it ends.".to_owned(),
            },
            Some(_) => format!("The call waits for a person (reason: {reason}), and nothing says when that ends."),
            None => format!("The runner's reason is {reason}, and nothing says when that ends."),
        };
        let repeat = if told == 0 {
            format!(
                " While it lasts, you hear of it again every {} hours.",
                OPEN_WAIT_REPEAT_MS / 3_600_000
            )
        } else {
            String::new()
        };
        format!("Your {label} {id} {what}. {why}{repeat} {closing}")
    }
}

/// What the owner can do about a call the runner holds. A message is no way out:
/// the runner hands it over only after the call.
pub(super) fn held_call_step(id: &str) -> String {
    format!(
        "Check it with work(action=\"show\", id=\"{id}\"). A message to it arrives only after the call has ended. If you don't expect that, cancel it with work(action=\"cancel\", id=\"{id}\")."
    )
}

/// Another wait took the place of the recorded one. Tell an owner who heard of
/// an open wait that it ended, unless the new wait is overdue already.
pub(super) fn settle_replaced(
    tx: &Transaction<'_>,
    execution: &OwnedExecution,
    task_run: Option<i64>,
    now: i64,
) -> rusqlite::Result<usize> {
    if execution.terminal || execution.broca_owns_notice() {
        return Ok(0);
    }
    let Some(old) = prior_stall(tx, &execution.kind, &execution.execution_id)? else {
        return Ok(0);
    };
    let told_of_open_wait = old.stall.reason == OPEN_WAIT;
    if !told_of_open_wait && execution.open_wait.is_none() {
        return Ok(0);
    }
    let mut sent = 0;
    if told_of_open_wait && execution.stall(now).is_none() {
        let mut ended = execution.clone();
        ended.movement = Movement {
            at_ms: now,
            kind: "wait_ended".into(),
        };
        sent = usize::from(post(
            tx, &ended, task_run, &old.stall, old.count, true, now,
        )?);
    }
    tx.execute(
        "DELETE FROM owned_execution_stall WHERE kind=?1 AND execution_id=?2",
        params![execution.kind, execution.execution_id],
    )?;
    Ok(sent)
}
