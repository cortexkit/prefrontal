//! Stall episodes and their owner inbox notices are committed together. Queue
//! admission and task-row maintenance never renew a movement clock.

use crate::inbox::{insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const NAMESPACE: &str = "owned_execution_stall";
pub const FAMILY: &str = "owned_execution_stall";
pub const QUIET_MS: i64 = 15 * 60_000;
pub const ENDED_MS: i64 = 5 * 60_000;
pub const QUEUED_MS: i64 = 5 * 60_000;
pub const TOOL_RUNNING_MS: i64 = 35 * 60_000;
pub const IDLE_MS: i64 = 60 * 60_000;
pub const REPEAT_MS: i64 = 60 * 60_000;
/// How long a wait without a known end lasts before the owner hears of it, and
/// how often the owner hears of it again while it stays the same wait.
pub const OPEN_WAIT_NOTICE_MS: i64 = 60 * 60_000;
pub const OPEN_WAIT_REPEAT_MS: i64 = 6 * 60 * 60_000;
const HELD_TOOL_OVERDUE: &str = "held_tool_reply_overdue";
const OPEN_WAIT: &str = "wait_without_known_end";
const ACCEPTED_SUBMISSION_PENDING: &str = "accepted_submission_pending";
/// The runner-row movement `mark_owned_run_cancelled` writes.
const CANCELLED_RUN: &str = "run_cancelled";

/// Per-run terminal states, checked against the runner consumer in prefrontal-base.
pub const TERMINAL_RUN_STATES: &[&str] = &[
    "completed",
    "max_steps",
    "budget_exhausted",
    "context_ceiling",
    "cancelled",
    "interrupted",
    "error",
    "transform_unavailable",
];

fn runner_is_ended(state: &str) -> bool {
    // The stall monitor also treats idle and legacy failed reports as not running.
    matches!(state, "idle" | "failed") || TERMINAL_RUN_STATES.contains(&state)
}

const TASK_CANDIDATES: &str = include_str!("owned_execution_stall/task_candidates.sql");
const SIDEKICK_CANDIDATES: &str = include_str!("owned_execution_stall/sidekick_candidates.sql");
const CONSULT_CANDIDATES: &str = include_str!("owned_execution_stall/consult_candidates.sql");
const CONSULT_SESSIONS: &str = "SELECT session_id FROM llm_attempt
    INDEXED BY llm_attempt_consult_session_idx WHERE consult_id=?1";

mod open_wait;
mod paused;
mod retention;
mod routing;
mod sidekick;
#[cfg(test)]
pub(crate) use retention::CONCATENATED_PAGE_SQL;

pub use open_wait::{HeldCallOfWait, OpenWait};
pub use retention::StallRowPrune;
pub(crate) use retention::{clear_finished_task_tool_wait, StallRetentionCursor};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Movement {
    pub at_ms: i64,
    pub kind: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OwnedExecution {
    pub kind: String,
    pub execution_id: String,
    pub work_item_id: Option<String>,
    pub owner: String,
    pub terminal: bool,
    pub movement: Movement,
    pub runner_state: Option<String>,
    pub runner_ended_at_ms: Option<i64>,
    #[serde(skip)]
    runner_cancel_acknowledged: bool,
    pub queued_unadmitted: Value,
    #[serde(default)]
    pub queued_at_ms: Option<i64>,
    #[serde(default)]
    pub tool_in_flight_since_ms: Option<i64>,
    #[serde(default)]
    pub has_declaration: bool,
    #[serde(skip)]
    accepted_submission_ended_at: Option<i64>,
    #[serde(default)]
    pub broca_episode_reported: bool,
    #[serde(default)]
    pub owner_parked: bool,
    #[serde(skip)]
    held_tool_wait: Option<HeldToolWait>,
    #[serde(skip)]
    open_wait: Option<OpenWait>,
    /// When the worker's latest question to its owner was answered or withdrawn.
    #[serde(skip)]
    question_closed_at: Option<i64>,
    /// An open question to the owner is the only thing that parks this execution.
    #[serde(skip)]
    parked_by_question: bool,
    #[serde(skip)]
    routing_clocks: routing::Clocks,
    #[serde(skip)]
    oldest_queued_send: Option<String>,
    #[serde(skip)]
    sidekick_tasks: Vec<sidekick::Task>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HeldToolWait {
    pub call_key: String,
    pub tool: String,
    pub started_at_ms: i64,
    pub deadline_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Stall {
    pub since_ms: i64,
    pub reason: String,
}

#[derive(Debug)]
pub struct OwnedExecutionScan {
    changes: Vec<OwnedExecution>,
    deadlines: Vec<OwnedExecution>,
    deadline_moves: Vec<(String, String, i64)>,
    removed: Vec<(String, String)>,
    /// Tasks with a due transition, a wait recorded by an earlier pass or a stall
    /// that an open question to the owner hides.
    pub task_ids: Vec<String>,
    pub probe_task_ids: Vec<String>,
    skipped_task_ids: std::collections::HashSet<String>,
    waiting_task_ids: std::collections::HashSet<String>,
    task_runs: std::collections::HashMap<String, i64>,
    held_tool_waits: std::collections::HashMap<String, HeldToolWait>,
    held_tool_updates: std::collections::HashMap<String, HeldToolWait>,
    open_waits: std::collections::HashMap<String, OpenWait>,
    open_wait_updates: std::collections::HashMap<String, OpenWait>,
    left_task_ids: std::collections::HashSet<String>,
    deferred_tasks: std::collections::HashMap<String, OwnedExecution>,
    /// The due executions whose owner already heard of their stall.
    announced: std::collections::HashSet<(String, String)>,
}

impl OwnedExecutionScan {
    /// Kind and id of the executions that are due for a first notice and began to wait
    /// before `at`.
    pub fn first_notices_from_before(&self, at: i64) -> Vec<(String, String)> {
        self.changes
            .iter()
            .filter(|execution| execution.has_clock_before(at))
            .map(|execution| (execution.kind.clone(), execution.execution_id.clone()))
            .filter(|key| !self.announced.contains(key))
            .collect()
    }

    /// Exclude a task from both the prepared candidates and the final recheck.
    /// The caller owns the reason for waiting; the store only clears stall state.
    pub fn skip_task(&mut self, id: &str) {
        self.skipped_task_ids.insert(id.into());
        if self.task_had_notice_clock(id) {
            self.recheck_task(id);
        }
    }

    /// Change nothing about a task in this pass: neither its wait nor its notices.
    pub fn leave_task(&mut self, id: &str) {
        self.left_task_ids.insert(id.into());
    }

    pub fn task_was_waiting(&self, id: &str) -> bool {
        self.waiting_task_ids.contains(id)
    }

    /// Whether the recorded wait has a time at which the owner hears of it.
    /// Any other recorded wait only silences the task.
    pub fn task_had_notice_clock(&self, id: &str) -> bool {
        self.held_tool_waits.contains_key(id) || self.task_had_open_wait(id)
    }

    pub fn task_had_open_wait(&self, id: &str) -> bool {
        self.open_waits.contains_key(id)
    }

    /// Record a wait without a known end. Seeing the recorded wait again keeps
    /// its start and its notices; any other wait starts anew.
    pub fn watch_open_wait(&mut self, id: &str, wait: OpenWait) {
        if self
            .open_waits
            .get(id)
            .is_none_or(|old| !old.is_same(&wait))
        {
            self.open_wait_updates.insert(id.into(), wait);
            self.recheck_task(id);
        }
    }

    pub fn watch_held_tool(&mut self, id: &str, wait: HeldToolWait) {
        // A plan refresh governs subsequent calls, not a call already waiting for a reply.
        if self
            .held_tool_waits
            .get(id)
            .is_none_or(|old| old.call_key != wait.call_key)
        {
            self.held_tool_updates.insert(id.into(), wait);
            self.recheck_task(id);
        }
    }

    pub fn recheck_task(&mut self, id: &str) {
        if let Some(execution) = self.deferred_tasks.remove(id) {
            self.changes.push(execution);
        }
    }
}

#[derive(Debug)]
struct PriorStall {
    stall: Stall,
    movement_at: i64,
    last_notice_at: i64,
    count: i64,
}

#[derive(Default)]
struct WorkerAskWait {
    open: bool,
    resolved_at: Option<i64>,
}

impl WorkerAskWait {
    fn read(c: &Connection, kind: &str, id: &str) -> rusqlite::Result<Self> {
        if kind != "task" {
            return Ok(Self::default());
        }
        Ok(Self {
            open: crate::ask::active_for_task_conn(c, id)?.is_some(),
            resolved_at: crate::ask::latest_resolved_ask_at_conn(c, id)?,
        })
    }

    fn apply(&self, execution: &mut OwnedExecution) {
        // The owner has an open question as its own notice, so it silences the
        // task, except while a call waits for something other than that answer.
        let other_call = execution
            .open_wait
            .as_ref()
            .and_then(|wait| wait.call.as_ref())
            .is_some_and(|call| !call.awaits_parent);
        execution.parked_by_question = self.open && !other_call && !execution.owner_parked;
        execution.owner_parked |= execution.parked_by_question;
        execution.question_closed_at = self.resolved_at;
        if let Some(at) = self.resolved_at {
            execution.resume_at(at, "ask_resolved");
        }
    }
}

fn prior_stall(c: &Connection, kind: &str, id: &str) -> rusqlite::Result<Option<PriorStall>> {
    c.query_row(
        "SELECT stalled_since_ms,movement_at_ms,last_notice_at_ms,notice_count,reason
        FROM owned_execution_stall WHERE kind=?1 AND execution_id=?2",
        params![kind, id],
        |r| {
            Ok(PriorStall {
                stall: Stall {
                    since_ms: r.get(0)?,
                    reason: r.get(4)?,
                },
                movement_at: r.get(1)?,
                last_notice_at: r.get(2)?,
                count: r.get(3)?,
            })
        },
    )
    .optional()
}

/// How long after a notice the same stall is reported again, if ever.
fn repeat_ms(reason: &str) -> Option<i64> {
    match reason {
        HELD_TOOL_OVERDUE => None,
        OPEN_WAIT => Some(OPEN_WAIT_REPEAT_MS),
        _ => Some(REPEAT_MS),
    }
}

fn change_due(execution: &OwnedExecution, previous: Option<&PriorStall>, now: i64) -> bool {
    if execution.broca_owns_notice() || execution.owner_parked {
        return previous.is_some();
    }
    if let Some(old) = previous {
        let current = execution.stall(now);
        if execution.clears_stall(old, current.as_ref()) {
            return true;
        }
        current.is_some_and(|current| {
            current != old.stall
                || repeat_ms(&current.reason)
                    .is_some_and(|repeat| now.saturating_sub(old.last_notice_at) >= repeat)
        })
    } else {
        execution.stall(now).is_some()
    }
}

impl OwnedExecution {
    fn clears_stall(&self, old: &PriorStall, current: Option<&Stall>) -> bool {
        self.terminal
            || (current.is_none()
                && (self.movement.at_ms > old.movement_at
                    || self.kind == "sidekick"
                    || self.routing_clocks.baseline(&old.stall.reason).is_some()
                    || (self.has_declaration && old.stall.reason == "idle_without_declaration")))
    }

    fn resume_at(&mut self, at: i64, event: &str) {
        if at > self.movement.at_ms {
            self.movement = Movement {
                at_ms: at,
                kind: event.into(),
            };
        }
        // A resolved wait restarts every deadline, even if its source facts
        // still describe the tool, queued send or ended run from before it.
        for start in [
            &mut self.runner_ended_at_ms,
            &mut self.accepted_submission_ended_at,
            &mut self.queued_at_ms,
            &mut self.tool_in_flight_since_ms,
        ]
        .into_iter()
        .flatten()
        {
            *start = (*start).max(at);
        }
    }

    /// Whether [`Self::resume_at`] would move any of the clocks.
    fn has_clock_before(&self, at: i64) -> bool {
        self.movement.at_ms < at
            || [
                self.runner_ended_at_ms,
                self.accepted_submission_ended_at,
                self.queued_at_ms,
                self.tool_in_flight_since_ms,
            ]
            .into_iter()
            .flatten()
            .any(|start| start < at)
    }

    // A reported Broca episode owns notices until Broca removes brocaStall from
    // progress_json. Broca confirms a non-stalled status over a short window;
    // resolvedAt only starts that confirmation and does not close the episode.
    fn broca_owns_notice(&self) -> bool {
        self.broca_episode_reported
    }

    fn wait_deadline(&self) -> Option<Stall> {
        if self.terminal || self.broca_owns_notice() || self.owner_parked {
            return None;
        }
        if !self.sidekick_tasks.is_empty() {
            // Report the request only once none of its unfinished tasks are moving.
            return self
                .sidekick_tasks
                .iter()
                .filter_map(|task| task.deadline.as_ref())
                .max_by_key(|stall| stall.since_ms)
                .cloned();
        }
        // No other reason may be reported beside a wait without a known end.
        if let Some(since_ms) = self.open_wait_deadline() {
            return Some(Stall {
                since_ms,
                reason: OPEN_WAIT.into(),
            });
        }
        if let Some(at) = self.accepted_submission_ended_at {
            return Some(Stall {
                since_ms: at.saturating_add(ENDED_MS),
                reason: ACCEPTED_SUBMISSION_PENDING.into(),
            });
        }
        if let Some(wait) = &self.held_tool_wait {
            return Some(Stall {
                since_ms: wait.deadline_ms,
                reason: HELD_TOOL_OVERDUE.into(),
            });
        }
        // A queued message waits normally while a run is working: the runner
        // admits it when the turn ends. Once no run is active, an unadmitted send
        // owns the wait, and its admission clock takes precedence over the longer
        // idle grace.
        let run_ended = self.runner_state.as_deref().is_some_and(runner_is_ended);
        let (at, limit, reason) = if run_ended
            && self
                .queued_unadmitted
                .as_array()
                .is_some_and(|sends| !sends.is_empty())
        {
            (
                self.queued_at_ms.unwrap_or(self.movement.at_ms),
                QUEUED_MS,
                "queued_send_not_admitted",
            )
        } else {
            match self.runner_state.as_deref() {
                Some("idle" | "completed") => {
                    if self.has_declaration {
                        return None;
                    }
                    (
                        self.runner_ended_at_ms.unwrap_or(self.movement.at_ms),
                        IDLE_MS,
                        "idle_without_declaration",
                    )
                }
                // Acknowledging a cancel is not a runner report that work has
                // stopped. Keep the movement clock so the ack cannot pause an
                // existing stall. Queued sends can still own the wait above.
                _ if run_ended && !self.runner_cancel_acknowledged => (
                    self.runner_ended_at_ms.unwrap_or(self.movement.at_ms),
                    ENDED_MS,
                    "runner_ended_without_new_run",
                ),
                _ => match self.tool_in_flight_since_ms {
                    Some(at) => (at, TOOL_RUNNING_MS, "tool_call_running_long"),
                    None => (self.movement.at_ms, QUIET_MS, "no_movement"),
                },
            }
        };
        let at = self
            .routing_clocks
            .baseline(reason)
            .map_or(at, |retry| at.max(retry));
        Some(Stall {
            since_ms: at.saturating_add(limit),
            reason: reason.into(),
        })
    }

    /// Whether this execution would be stalled if its question were closed. A call
    /// beside the question can wait for something else, which only the runner knows.
    fn question_hides_stall(&self, now: i64) -> bool {
        self.parked_by_question && {
            let mut unparked = self.clone();
            unparked.owner_parked = false;
            unparked.stall(now).is_some()
        }
    }

    pub fn stall(&self, now: i64) -> Option<Stall> {
        self.wait_deadline().filter(|stall| now >= stall.since_ms)
    }
}

fn movement(c: &Connection, kind: &str, id: &str, initial: Movement) -> rusqlite::Result<Movement> {
    let recorded = c.query_row(
        "SELECT moved_at_ms,movement FROM owned_execution_movement WHERE kind=?1 AND execution_id=?2",
        params![kind,id], |r| Ok(Movement { at_ms:r.get(0)?,kind:r.get(1)? }),
    ).optional()?;
    Ok(recorded
        .filter(|m| m.at_ms > initial.at_ms)
        .unwrap_or(initial))
}

fn clock_reset_kind(kind: &str) -> String {
    format!("clock_reset:{kind}")
}

fn wait_kind(kind: &str) -> String {
    format!("wait:{kind}")
}

fn record_wait(c: &Connection, kind: &str, id: &str, at: i64, wait: &str) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO owned_execution_movement(kind,execution_id,moved_at_ms,movement)
        VALUES(?1,?2,?3,?4) ON CONFLICT(kind,execution_id) DO UPDATE SET
        moved_at_ms=excluded.moved_at_ms,movement=excluded.movement
        WHERE movement!=excluded.movement",
        params![wait_kind(kind), id, at, wait],
    )?;
    Ok(())
}

pub(crate) fn record_movement(
    c: &Connection,
    kind: &str,
    id: &str,
    at: i64,
    event: &str,
) -> rusqlite::Result<()> {
    c.prepare_cached(include_str!("owned_execution_stall/movement_write.sql"))?
        .execute(params![kind, id, at, event, throttled(event)])?;
    Ok(())
}

/// The head reads these notices, so kinds and times are spelled the way the
/// work tool names them rather than as store codes and epoch milliseconds.
fn kind_label(kind: &str) -> &str {
    match kind {
        "task" => "worker",
        "consult" => "Athena consult",
        "sidekick" => "sidekick task",
        other => other,
    }
}

fn movement_label(kind: &str) -> &str {
    match kind {
        "created" => "its launch",
        "runner_progress" => "model output",
        // The last record from the provider, keep-alives and a retry's first records included.
        "runner_step" => "activity at its model provider (this can be a retry, without output yet)",
        "tool_call" => "a tool call",
        "tool_result" => "a tool result",
        "ask_resolved" => "the end of its wait on a question to you",
        "commit" => "a commit",
        "wait_ended" => "the end of its wait",
        other => other,
    }
}

fn utc(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| ms.to_string())
}

fn next_step(id: &str) -> String {
    format!(
        "Check it with work(action=\"show\", id=\"{id}\"), then nudge it with work(action=\"prompt\", id=\"{id}\") or cancel it."
    )
}

/// Whether the consult is a review that a Fonso started with the athena tool. A campaign is one, too,
/// in the store, but its owner steers it with the work tool.
fn is_review(tx: &Transaction<'_>, consult_id: &str) -> rusqlite::Result<bool> {
    Ok(tx
        .prepare_cached("SELECT consult_kind='verdict' FROM consult WHERE consult_id=?1")?
        .query_row([consult_id], |row| row.get(0))
        .optional()?
        .unwrap_or(false))
}

/// The closing for a consult (an Athena consult or a spec campaign). Core refuses
/// work(action="prompt") for one unless it has a pending owner ask, so without
/// such an ask the notice offers show and cancel instead of a nudge.
fn consult_next_step(
    tx: &Transaction<'_>,
    consult_id: &str,
    show_id: &str,
) -> rusqlite::Result<String> {
    Ok(
        if crate::ask::has_pending_consult_owner_ask_conn(tx, consult_id)? {
            next_step(show_id)
        } else if is_review(tx, consult_id)? {
            format!(
                "Check it with athena(action=\"show\", consult_id=\"{show_id}\"): it names each reviewer, its model and what it is doing. Or cancel it with athena(action=\"cancel\", consult_id=\"{show_id}\"). A single reviewer can't be cancelled or nudged."
            )
        } else {
            format!(
                "Check it with work(action=\"show\", id=\"{show_id}\"), or cancel it with work(action=\"cancel\", id=\"{show_id}\"). It takes work(action=\"prompt\") only while it waits on your answer."
            )
        },
    )
}

/// A consult seat (`llm_attempt`) whose message the runner has not admitted.
struct WaitingSeat {
    attempt_id: String,
    queued_at_ms: i64,
}

/// The seat behind the unadmitted message whose stall deadline came first.
/// If attempts reuse a session, the attempt with the matching send id wins.
fn waiting_seat(
    tx: &Transaction<'_>,
    consult_id: &str,
    send_id: Option<&str>,
) -> rusqlite::Result<Option<WaitingSeat>> {
    tx.query_row(
        "SELECT a.attempt_id,p.queued_at_ms FROM llm_attempt a
        JOIN owned_execution_pending_send p ON p.session_id=a.session_id
         WHERE a.consult_id=?1 AND (?2 IS NULL OR p.send_id=?2)
         ORDER BY p.queued_at_ms,a.send_id=p.send_id DESC,a.created_at DESC LIMIT 1",
        params![consult_id, send_id],
        |r| {
            Ok(WaitingSeat {
                attempt_id: r.get(0)?,
                queued_at_ms: r.get(1)?,
            })
        },
    )
    .optional()
}

fn throttled(event: &str) -> bool {
    matches!(event, "runner_progress" | "runner_step" | "tool_call")
}

fn post(
    tx: &Transaction<'_>,
    execution: &OwnedExecution,
    task_run: Option<i64>,
    stall: &Stall,
    count: i64,
    moving: bool,
    now: i64,
) -> rusqlite::Result<bool> {
    if !moving
        && execution.kind == "task"
        && !matches!(
            stall.reason.as_str(),
            ACCEPTED_SUBMISSION_PENDING | OPEN_WAIT
        )
        && crate::awaited_work::holds::reminders_held_conn(tx, &execution.execution_id, now)?
    {
        return Ok(false);
    }
    let mut facts = json!({"work_item_id":execution.work_item_id,"execution_id":execution.execution_id,
        "kind":execution.kind,"last_movement":execution.movement,"runner_last_run_state":execution.runner_state,
        "runner_ended_at_ms":execution.runner_ended_at_ms,"queued_at_ms":execution.queued_at_ms,
        "tool_in_flight_since_ms":execution.tool_in_flight_since_ms,"has_declaration":execution.has_declaration,
        "queued_unadmitted":execution.queued_unadmitted,"stalled_since_ms":stall.since_ms,"reason":stall.reason});
    let kind = &execution.kind;
    let id = &execution.execution_id;
    let since = stall.since_ms;
    let reason = &stall.reason;
    let held_tool = execution
        .held_tool_wait
        .as_ref()
        .filter(|_| reason == HELD_TOOL_OVERDUE && !moving);
    if let Some(wait) = held_tool {
        facts["held_tool"] = json!(wait);
    }
    let open_wait = execution
        .open_wait
        .as_ref()
        .filter(|_| reason == OPEN_WAIT && !moving);
    if let Some(wait) = open_wait {
        facts["open_wait"] = json!(wait);
    }
    let movement = &execution.movement.kind;
    let at = execution.movement.at_ms;
    // Spec campaigns are stored as consult rows, but the agent reading this
    // notice manages them through the work tool as campaigns, so name them so.
    let spec_campaign = kind == "consult"
        && tx
            .query_row(
                "SELECT consult_kind='spec' FROM consult WHERE consult_id=?1",
                [id],
                |row| row.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false);
    let label = if spec_campaign {
        "spec campaign"
    } else {
        kind_label(kind)
    };
    let show_id = execution.work_item_id.as_deref().unwrap_or(id);
    // A consult runs one seat per model, each with its own runner run, so the
    // campaign-wide run state and opening describe the wrong seat when one
    // seat's message waits; name that seat instead.
    let consult = kind == "consult";
    let sidekick = kind == "sidekick";
    let sidekick_context = if sidekick {
        crate::awaited_work::sidekick::sidekick_request_context(tx, id)?
    } else {
        None
    };
    let asker = sidekick_context
        .as_ref()
        .map_or("", |context| context.asker.as_str());
    let closing = if sidekick {
        sidekick::next_step(show_id, asker)
    } else if consult {
        consult_next_step(tx, id, show_id)?
    } else if open_wait.is_some_and(|wait| wait.call.is_some()) {
        open_wait::held_call_step(show_id)
    } else {
        next_step(show_id)
    };
    let seat = if consult && !moving && reason == "queued_send_not_admitted" {
        waiting_seat(tx, id, execution.oldest_queued_send.as_deref())?
    } else {
        None
    };
    let text = if moving {
        format!(
            "Your {label} {id} is moving again: {} at {}. It had been stalled since {}.",
            movement_label(movement),
            utc(at),
            utc(since)
        )
    } else if let Some(wait) = open_wait {
        execution.open_wait_text(wait, label, count, &closing, now)
    } else if let Some(seat) = seat {
        let mut sentences = vec![format!(
            "Your {label} {id} has a seat that hasn't started: {} has waited since {} for the runner to admit its message, over 5 minutes.",
            seat.attempt_id,
            utc(seat.queued_at_ms)
        )];
        sentences
            .push("It keeps waiting while its runner is expected back, with no time limit.".into());
        sentences.push(closing.clone());
        sentences.join(" ")
    } else if sidekick {
        sidekick::render(
            tx,
            execution,
            stall,
            asker,
            sidekick_context
                .as_ref()
                .and_then(|context| context.question.as_deref()),
            &closing,
            &mut facts,
        )?
    } else {
        let opening = format!(
            "Your {label} {id} looks stalled since {}. Its last movement was {} at {}.",
            utc(since),
            movement_label(movement),
            utc(at)
        );
        let mut sentences = vec![opening];
        sentences.push(match reason.as_str() {
            "queued_send_not_admitted" => format!(
                "A message to it has waited without being admitted since {}, over 5 minutes.",
                utc(execution.queued_at_ms.unwrap_or(at))
            ),
            "runner_ended_without_new_run" => {
                "Its last run was cut off and no new run has started for 5 minutes.".to_owned()
            }
            "tool_call_running_long" => format!(
                "One tool call has been running since {}, over 35 minutes.",
                utc(execution.tool_in_flight_since_ms.unwrap_or(at))
            ),
            "idle_without_declaration" => format!(
                "Its turn ended at {} and it has not reported done or blocked for 60 minutes.",
                utc(execution.runner_ended_at_ms.unwrap_or(at))
            ),
            ACCEPTED_SUBMISSION_PENDING => {
                let waits = crate::awaited_work::holds::worker_completion_waits_conn(tx, id, 5)?;
                if waits.is_empty() {
                    "Its submit_result was accepted, but prefrontal has not finished recording the delivery.".to_owned()
                } else {
                    format!(
                        "Its submit_result was accepted, but the delivery is held until each of these is finished and its result handed to the worker: {}.",
                        waits.join(", ")
                    )
                }
            }
            _ => match held_tool {
                Some(wait) => format!(
                    "It has been blocked in one {} call since {}, past the {} minutes that call is allowed, so the call is probably lost.",
                    wait.tool,
                    utc(wait.started_at_ms),
                    (wait.deadline_ms - wait.started_at_ms) / 60_000
                ),
                None => "No model output, tool call or result has arrived for 15 minutes.".to_owned(),
            },
        });
        if let Some(state) = execution.runner_state.as_ref().filter(|_| !consult) {
            sentences.push(format!("The runner reports its last run as {state}."));
        }
        let n = execution.queued_unadmitted.as_array().map_or(0, Vec::len);
        if n == 1 {
            sentences.push("1 message to it is queued and not yet admitted.".to_owned());
        } else if n > 1 {
            sentences.push(format!(
                "{n} messages to it are queued and not yet admitted."
            ));
        }
        if kind == "task" && !execution.has_declaration {
            let results = crate::awaited_work::holds::stranded_worker_results_conn(tx, id, now)?;
            if !results.is_empty() {
                sentences.push(format!(
                    "It never received a finished result it was waiting on: {}. Nudging it delivers the result.",
                    results.join(", ")
                ));
            }
        }
        sentences.push(closing.clone());
        sentences.join(" ")
    };
    let mut source = json!({"owned_execution":facts,"moving_again":moving});
    if let Some(run) = task_run {
        source["task_run"] = json!(run);
    }
    let notice = CoreNotice {
        family: FAMILY,
        idempotency_key: if let Some(wait) = held_tool {
            format!("{kind}:{id}:held-tool:{}", wait.call_key)
        } else if open_wait.is_some() {
            // The stall row commits with the notice and decides when the next one
            // is due. A key that repeats would swallow a notice that is due.
            format!("{kind}:{id}:open-wait:{since}:{now}")
        } else {
            format!("{kind}:{id}:{since}:{at}:{count}:{moving}")
        },
        text,
        read_more: closing,
        source,
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    Ok(matches!(
        insert_core_notice_tx(
            tx,
            &InboxTarget::Head(execution.owner.clone()),
            &notice,
            now
        )?,
        CoreNoticeOutcome::Inserted { .. }
    ))
}

fn observe(
    tx: &Transaction<'_>,
    execution: &OwnedExecution,
    task_run: Option<i64>,
    now: i64,
) -> rusqlite::Result<usize> {
    if execution.broca_owns_notice()
        || execution.owner_parked
        || (execution.kind == "task" && execution.terminal)
    {
        tx.execute(
            "DELETE FROM owned_execution_stall WHERE kind=?1 AND execution_id=?2",
            params![execution.kind, execution.execution_id],
        )?;
        return Ok(0);
    }
    let previous = prior_stall(tx, &execution.kind, &execution.execution_id)?;
    // Fresh activity does not clear a wait that is still overdue. Recover only
    // once the execution no longer meets a stall rule.
    let current = execution.stall(now);
    let mut sent = 0;
    let mut previous = previous;
    if let Some(old) = &previous {
        if execution.clears_stall(old, current.as_ref()) {
            // A notice waits while the worker waits for a result of its own. If none
            // of this stall's notices has reached the head, "moving again" would be
            // news about something the head never heard of.
            let unheard = if execution.kind == "task" {
                let (head, task) = (&execution.owner, &execution.execution_id);
                crate::inbox::retire_pending_task_stalls(tx, head, task, now)?
            } else {
                0
            };
            if execution.movement.at_ms > old.movement_at && (unheard as i64) < old.count {
                if !post(tx, execution, task_run, &old.stall, old.count, true, now)? {
                    return Ok(0);
                }
                sent += 1;
            }
            tx.execute(
                "DELETE FROM owned_execution_stall WHERE kind=?1 AND execution_id=?2",
                params![execution.kind, execution.execution_id],
            )?;
            previous = None;
        }
    }
    let Some(stall) = current else {
        return Ok(sent);
    };
    let count = match previous {
        Some(_) if stall.reason == HELD_TOOL_OVERDUE => 0,
        Some(old) if stall.reason == OPEN_WAIT && old.stall.reason != OPEN_WAIT => 0,
        // The earlier idle notice told the owner there was no declaration. An
        // accepted submission changes what the owner needs to know immediately.
        Some(old)
            if stall.reason == ACCEPTED_SUBMISSION_PENDING && old.stall.reason != stall.reason =>
        {
            old.count
        }
        Some(old)
            if repeat_ms(&stall.reason)
                .is_some_and(|repeat| now.saturating_sub(old.last_notice_at) < repeat) =>
        {
            if old.stall != stall {
                tx.execute("UPDATE owned_execution_stall SET stalled_since_ms=?3,reason=?4 WHERE kind=?1 AND execution_id=?2",
                    params![execution.kind,execution.execution_id,stall.since_ms,stall.reason])?;
            }
            return Ok(sent);
        }
        Some(old) => old.count,
        None => 0,
    };
    if post(tx, execution, task_run, &stall, count, false, now)? {
        tx.execute("INSERT INTO owned_execution_stall(kind,execution_id,owner,stalled_since_ms,movement_at_ms,last_notice_at_ms,notice_count,reason)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(kind,execution_id) DO UPDATE SET
            owner=excluded.owner,stalled_since_ms=excluded.stalled_since_ms,movement_at_ms=excluded.movement_at_ms,
            last_notice_at_ms=excluded.last_notice_at_ms,notice_count=excluded.notice_count,reason=excluded.reason",
            params![execution.kind,execution.execution_id,execution.owner,stall.since_ms,execution.movement.at_ms,now,count+1,stall.reason])?;
        sent += 1;
    }
    Ok(sent)
}

const UPSERT_DEADLINE_SQL: &str =
    "INSERT INTO owned_execution_deadline(kind,execution_id,due_at_ms) VALUES(?1,?2,?3)
     ON CONFLICT(kind,execution_id) DO UPDATE SET due_at_ms=excluded.due_at_ms
     WHERE due_at_ms IS NOT excluded.due_at_ms";

fn store_deadline(c: &Connection, execution: &OwnedExecution) -> rusqlite::Result<()> {
    if let Some(deadline) = execution.wait_deadline() {
        c.execute(
            UPSERT_DEADLINE_SQL,
            params![execution.kind, execution.execution_id, deadline.since_ms],
        )?;
    } else {
        c.execute(
            "DELETE FROM owned_execution_deadline WHERE kind=?1 AND execution_id=?2",
            params![execution.kind, execution.execution_id],
        )?;
    }
    Ok(())
}

fn latest_tool(c: &Connection, session: &str, initial: Movement) -> rusqlite::Result<Movement> {
    let (call, result): (Option<i64>, Option<i64>) = c.query_row(
        "SELECT max(admitted_at_ms),max(settled_at_ms) FROM worker_tool_call WHERE session_id=?1",
        [session],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok([(call, "tool_call"), (result, "tool_result")]
        .into_iter()
        .fold(initial, |old, (at, kind)| {
            at.filter(|at| *at > old.at_ms)
                .map_or(old, |at_ms| Movement {
                    at_ms,
                    kind: kind.into(),
                })
        }))
}

fn session_facts(
    c: &Connection,
    execution: &mut OwnedExecution,
    source: &routing::Session,
) -> rusqlite::Result<Option<String>> {
    let session = &source.id;
    execution.movement = latest_tool(
        c,
        session,
        movement(c, "session", session, execution.movement.clone())?,
    )?;
    let runner = c.query_row("SELECT run_id,state,ended_at_ms,moved_at_ms,movement FROM owned_execution_runner WHERE session_id=?1",[session],
        |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<i64>>(2)?,Movement{at_ms:r.get(3)?,kind:r.get(4)?}))).optional()?;
    let current_run = runner.as_ref().map(|r| r.0.as_str());
    let tool=c.query_row("SELECT run_id,tool_in_flight_since_ms FROM owned_execution_tool_wait WHERE session_id=?1",[session],
        |r|Ok((r.get::<_,Option<String>>(0)?,r.get::<_,Option<i64>>(1)?))).optional()?;
    if let Some((run, Some(at))) = tool {
        if run
            .as_deref()
            .is_none_or(|run| current_run.is_none_or(|current| current == run))
        {
            execution.tool_in_flight_since_ms = Some(
                execution
                    .tool_in_flight_since_ms
                    .map_or(at, |old| old.min(at)),
            );
            if at > execution.movement.at_ms {
                execution.movement = Movement {
                    at_ms: at,
                    kind: "tool_call".into(),
                };
            }
        }
    }
    let current_run = if let Some((run, state, ended, last)) = runner {
        // `mark_owned_run_cancelled` stamps the row `run_cancelled` when the
        // runner acknowledges a cancel the owner asked for, so later reports of
        // that run are ignored. The cancel is not the execution moving: counting
        // it would tell the owner a worker it just cancelled is moving again.
        execution.runner_cancel_acknowledged = last.kind == CANCELLED_RUN;
        if !execution.runner_cancel_acknowledged && last.at_ms > execution.movement.at_ms {
            execution.movement = last;
        }
        let prior_ended = execution.runner_ended_at_ms;
        execution.routing_clocks.runner = source.retry_at;
        execution.runner_state = Some(state);
        execution.runner_ended_at_ms = if execution.kind == "task" {
            ended.map(|at| prior_ended.map_or(at, |old| old.min(at)))
        } else {
            ended
        };
        Some(run)
    } else {
        None
    };
    let mut stmt = c.prepare(
        "SELECT p.send_id,r.refusal_json,p.queued_at_ms FROM owned_execution_pending_send p
        LEFT JOIN owned_execution_send_refusal r USING(session_id,send_id) WHERE p.session_id=?1",
    )?;
    let sends = stmt
        .query_map([session], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (send, refusal, at) in sends {
        let baseline = |at: i64, retry_at: Option<i64>| at.max(retry_at.unwrap_or(at));
        if execution.queued_at_ms.is_none_or(|old| {
            baseline(at, source.retry_at) < baseline(old, execution.routing_clocks.queued)
        }) {
            execution.queued_at_ms = Some(at);
            execution.routing_clocks.queued = source.retry_at;
            execution.oldest_queued_send = Some(send.clone());
        }
        let queued = execution
            .queued_unadmitted
            .as_array_mut()
            .expect("queued sends array");
        if !queued.iter().any(|s| s["send_id"] == send) {
            queued.push(json!({"send_id":send,"admission":"unconfirmed","queued_at_ms":at,"refusal":refusal.and_then(|s|serde_json::from_str::<Value>(&s).ok())}));
        }
    }
    Ok(current_run)
}

fn execution_owner(
    c: &Connection,
    kind: &str,
    owner: Option<String>,
    work_item_id: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    let mut owner_session = None;
    if kind == "task" {
        // A slice's parent can be the campaign controller, not the head that
        // owns the campaign. Prefer durable campaign ownership over that parent.
        let campaign = c
            .query_row(
                "SELECT o.agent_id,c.caller_session FROM work_items w
             LEFT JOIN work_owner o ON o.kind='consult' AND o.id=w.campaign_id
             LEFT JOIN consult c ON c.consult_id=w.campaign_id
             WHERE w.id=?1 AND w.campaign_id IS NOT NULL",
                [work_item_id],
                |r| {
                    Ok((
                        r.get::<_, Option<String>>(0)?,
                        r.get::<_, Option<String>>(1)?,
                    ))
                },
            )
            .optional()?;
        if let Some((agent, session)) = campaign {
            if agent.is_some() {
                return Ok(agent);
            }
            let Some(session) = session else {
                return Ok(None);
            };
            owner_session = Some(session);
        }
    }
    if let Some(session) = owner_session {
        // Campaigns record the head's session. Use the same session-to-head
        // resolver as their decision notices, without falling back to a controller.
        return Ok(
            match crate::inbox::resolve_session_target_tx(c, None, &session)? {
                Ok(crate::inbox::InboxTarget::Head(agent)) => Some(agent),
                _ => None,
            },
        );
    }
    Ok(owner)
}

const TASK_NOTICE_FACTS_SQL: &str = "SELECT COALESCE(t.started_at,t.time_created),
            t.finalized_at IS NOT NULL OR t.recovery_state IS 'terminal'
            OR COALESCE(t.task_state,t.status_snapshot) IN ('completed','error','cancelled','timeout','interrupt')
            OR EXISTS(SELECT 1 FROM work_item_executions x
                       WHERE x.background_task_id=t.background_task_id AND x.terminal_state IS NOT NULL)
         FROM manager_task t WHERE t.background_task_id=?1";

const TASK_NOTICE_OWNER_SQL: &str =
    "SELECT (SELECT agent_id FROM work_owner WHERE kind='task' AND id=?1),
    (SELECT work_item_id FROM work_item_executions
     WHERE background_task_id=?1 ORDER BY created_at DESC LIMIT 1)";

pub(crate) fn task_notice_facts(
    c: &Connection,
    task: &str,
) -> rusqlite::Result<Option<(i64, bool)>> {
    c.prepare_cached(TASK_NOTICE_FACTS_SQL)?
        .query_row([task], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()
}

pub(crate) fn clear_task_stall(c: &Connection, task: &str) -> rusqlite::Result<()> {
    c.execute(
        "DELETE FROM owned_execution_stall WHERE kind='task' AND execution_id=?1",
        [task],
    )?;
    c.execute(
        "DELETE FROM owned_execution_deadline WHERE kind='task' AND execution_id=?1",
        [task],
    )?;
    Ok(())
}

pub(crate) fn settle_finished_task_stall(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> rusqlite::Result<()> {
    if !matches!(task_notice_facts(tx, task)?, Some((_, true))) {
        return Ok(());
    }
    clear_task_stall(tx, task)?;
    let (owner, work_item): (Option<String>, Option<String>) = tx
        .prepare_cached(TASK_NOTICE_OWNER_SQL)?
        .query_row([task], |r| Ok((r.get(0)?, r.get(1)?)))?;
    if let Some(head) = execution_owner(tx, "task", owner, work_item.as_deref())? {
        crate::inbox::retire_pending_task_stalls(tx, &head, task, now)?;
    }
    Ok(())
}

fn execution(
    c: &Connection,
    kind: &str,
    id: &str,
    initial: Option<Movement>,
    read_progress: bool,
    now: i64,
) -> rusqlite::Result<Option<OwnedExecution>> {
    let sql = match kind {
        "task" => include_str!("owned_execution_stall/task_source.sql"),
        "sidekick" => include_str!("owned_execution_stall/sidekick_source.sql"),
        "consult" => include_str!("owned_execution_stall/consult_source.sql"),
        _ => return Ok(None),
    };
    let source = |sql: &str| {
        c.query_row(sql, [id], |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, bool>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<String>>(4)?,
            ))
        })
        .optional()
    };
    let mut row = source(sql)?;
    if row.is_none() && kind == "task" {
        // The task index covers unfinalized tasks only.
        row = source(include_str!(
            "owned_execution_stall/task_source_finalized.sql"
        ))?;
    }
    let Some((owner, created, terminal, session, work_item_id)) = row else {
        return Ok(None);
    };
    let Some(owner) = execution_owner(c, kind, owner, work_item_id.as_deref())? else {
        return Ok(None);
    };
    let mut base = Movement {
        at_ms: created,
        kind: "created".into(),
    };
    if let Some(initial) = initial.filter(|m| m.at_ms > base.at_ms) {
        base = initial;
    }
    // Silent runner waits, held tool deadlines and waits without a known end use
    // the same wait row.
    let wait: Option<String> = if kind == "task" {
        c.query_row(
            "SELECT movement FROM owned_execution_movement WHERE kind=?1 AND execution_id=?2",
            params![wait_kind(kind), id],
            |r| r.get(0),
        )
        .optional()?
    } else {
        None
    };
    let held_tool_wait: Option<HeldToolWait> = wait
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());
    let open_wait = wait.as_deref().and_then(OpenWait::decode);
    let (consult_retry, review_model_hold) = if kind == "consult" && !terminal {
        routing::consult_retry(c, id)?
    } else {
        (None, false)
    };
    let mut execution = OwnedExecution {
        kind: kind.into(),
        execution_id: id.into(),
        owner,
        work_item_id,
        terminal,
        movement: movement(c, kind, id, base)?,
        runner_state: None,
        runner_ended_at_ms: None,
        runner_cancel_acknowledged: false,
        queued_unadmitted: json!([]),
        queued_at_ms: None,
        tool_in_flight_since_ms: None,
        has_declaration: false,
        accepted_submission_ended_at: None,
        broca_episode_reported: false,
        owner_parked: (kind == "consult"
            && (crate::spec_decision::spec_owner_park_wait_conn(c, id)?.is_some()
                || review_model_hold
                || consult_retry.is_some_and(|at| at > now)))
            // Silent runner waits suppress on-demand stall reads. The other waits
            // instead supply a deadline that remains visible until the wait ends.
            || (wait.is_some() && held_tool_wait.is_none() && open_wait.is_none()),
        held_tool_wait,
        open_wait,
        question_closed_at: None,
        parked_by_question: false,
        routing_clocks: routing::Clocks {
            whole_execution: consult_retry,
            ..Default::default()
        },
        oldest_queued_send: None,
        sidekick_tasks: Vec::new(),
    };
    if kind == "task" {
        (
            execution.has_declaration,
            execution.accepted_submission_ended_at,
        ) = c.query_row(
            include_str!("owned_execution_stall/task_has_declaration.sql"),
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if read_progress && !terminal {
            let raw: Option<String> = c.query_row(
                "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
                [id],
                |r| r.get(0),
            )?;
            let progress: Value = raw
                .and_then(|raw| serde_json::from_str(&raw).ok())
                .unwrap_or(Value::Null);
            let episode = &progress["brocaStall"];
            execution.broca_episode_reported = episode.is_object()
                && episode["since"].as_i64().is_some()
                && episode["notified"].as_bool() == Some(true);
            for (at, event) in [
                (progress.get("lastMessageAt"), "runner_progress"),
                (progress.get("lastToolAt"), "tool_call"),
                (
                    progress.pointer("/silentStall/lastGeneratedAt"),
                    "runner_step",
                ),
                (
                    progress.pointer("/revivalGenerationCheck/lastGeneratedAt"),
                    "runner_step",
                ),
            ] {
                if let Some(at) = at
                    .and_then(Value::as_i64)
                    .filter(|at| *at > execution.movement.at_ms)
                {
                    execution.movement = Movement {
                        at_ms: at,
                        kind: event.into(),
                    };
                }
            }
        } else {
            execution.broca_episode_reported = c.query_row(
                include_str!("owned_execution_stall/broca_episode_reported.sql"),
                [id],
                |r| r.get(0),
            )?;
        }
        if execution.broca_owns_notice() {
            return Ok(Some(execution));
        }
        let content: Option<i64> = c.query_row("SELECT last_model_content_at FROM manager_task_run_heartbeat WHERE background_task_id=?1",[id],|r|r.get(0)).optional()?.flatten();
        if let Some(at) = content.filter(|at| *at > execution.movement.at_ms) {
            execution.movement = Movement {
                at_ms: at,
                kind: "runner_progress".into(),
            };
        }
    }
    let reset_at: Option<i64> = c
        .query_row(
            "SELECT moved_at_ms FROM owned_execution_movement WHERE kind=?1 AND execution_id=?2",
            params![clock_reset_kind(kind), id],
            |r| r.get(0),
        )
        .optional()?;
    if kind == "sidekick" {
        sidekick::task_facts(c, &mut execution, session, created, reset_at)?;
    } else {
        let has_session = session.is_some();
        let current_run = if kind == "consult" {
            let sessions = routing::consult_sessions(c, id, &mut execution.routing_clocks)?;
            ordered_session_facts(c, &mut execution, sessions)?;
            None
        } else if let Some(session) = session {
            session_facts(c, &mut execution, &session.into())?
        } else {
            None
        };
        if kind == "task"
            && !terminal
            && execution
                .runner_state
                .as_deref()
                .is_none_or(runner_is_ended)
        {
            let launch = if has_session {
                None
            } else {
                routing::mason_launch_retry(c, id)?
            };
            execution.routing_clocks.whole_execution = match launch {
                Some(at) => Some(at),
                None => routing::mason_retry(
                    c,
                    id,
                    execution.runner_ended_at_ms,
                    current_run.as_deref(),
                )?,
            };
        }
        if execution
            .runner_state
            .as_deref()
            .is_some_and(|s| !runner_is_ended(s))
        {
            execution.routing_clocks.unstarted = None;
        }
    }
    let held_call_at = execution
        .held_tool_wait
        .as_ref()
        .map(|wait| wait.started_at_ms)
        .or_else(|| {
            let wait = execution.open_wait.as_ref()?;
            wait.call.as_ref().map(|_| wait.started_at_ms)
        });
    if let Some(at_ms) = held_call_at {
        if at_ms > execution.movement.at_ms {
            execution.movement = Movement {
                at_ms,
                kind: "tool_call".into(),
            };
        }
    }
    if let Some(at) = reset_at {
        execution.resume_at(at, "wait_ended");
    }
    if read_progress {
        WorkerAskWait::read(c, kind, id)?.apply(&mut execution);
    }
    Ok(Some(execution))
}

fn ordered_session_facts(
    c: &Connection,
    execution: &mut OwnedExecution,
    sessions: Vec<impl Into<routing::Session>>,
) -> rusqlite::Result<()> {
    let mut sessions = sessions.into_iter().map(|session| {
        let session = session.into();
        let at = c.query_row("SELECT max(moved_at_ms,COALESCE(ended_at_ms,moved_at_ms)) FROM owned_execution_runner WHERE session_id=?1",
            [&session.id],|r|r.get::<_,i64>(0)).optional()?.unwrap_or(0);
        Ok((at,session))
    }).collect::<rusqlite::Result<Vec<_>>>()?;
    sessions.sort_by(|(a, x), (b, y)| (a, &x.id).cmp(&(b, &y.id)));
    for (_, session) in sessions {
        session_facts(c, execution, &session)?;
    }
    Ok(())
}

fn snapshots(c: &Connection, now: i64) -> rusqlite::Result<Vec<OwnedExecution>> {
    let mut executions = Vec::new();
    for (kind, sql) in [
        ("task", TASK_CANDIDATES),
        ("sidekick", SIDEKICK_CANDIDATES),
        ("consult", CONSULT_CANDIDATES),
    ] {
        let ids = c
            .prepare(&format!(
                "{sql} UNION SELECT execution_id FROM owned_execution_deadline WHERE kind=?1"
            ))?
            .query_map([kind], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for id in ids {
            if let Some(execution) = execution(c, kind, &id, None, true, now)? {
                executions.push(execution);
            }
        }
    }
    Ok(executions)
}

fn current_or_new_run(c: &Connection, session: &str, run: &str) -> rusqlite::Result<bool> {
    let stale: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM owned_execution_seen_run h
        JOIN owned_execution_runner r USING(session_id) WHERE h.session_id=?1 AND h.run_id=?2 AND r.run_id!=?2)",
        params![session,run],|r|r.get(0))?;
    if stale {
        return Ok(false);
    }
    c.execute(
        "INSERT OR IGNORE INTO owned_execution_seen_run VALUES(?1,?2)",
        params![session, run],
    )?;
    Ok(true)
}

fn tool_run_is_current(
    c: &Connection,
    session: &str,
    run: Option<&str>,
    task_run: Option<(&str, Option<i64>)>,
) -> rusqlite::Result<bool> {
    let (current, task_fenced) = retention::tool_wait_run_fence(c, session, task_run)?;
    if task_fenced {
        return Ok(false);
    }
    Ok(match (run, current.as_deref()) {
        (Some(run), Some(current)) => run == current,
        (None, Some(_)) => false,
        _ => true,
    })
}

impl AlfonsoCoreStore {
    /// Core's admission ledger omits external-provider tools. Persist the
    /// watchdog's current-call observation separately, fenced to its run.
    /// A newly observed result moves the work once, never on repeated reads.
    pub fn record_owned_tool_wait(
        &self,
        session: &str,
        run: Option<&str>,
        since: Option<i64>,
        finished_at: Option<i64>,
    ) -> Result<(), CoreStoreError> {
        self.record_owned_tool_wait_observed(session, run, since, finished_at, None)
            .map(|_| ())
    }

    /// The write outcome lets the watchdog distinguish a run fence from a successful
    /// observation; repeated observations still stay on the read connection.
    /// `task_run` carries the observed task id and start time, so a watchdog
    /// snapshot from before a follow-up cannot change the new run's marker.
    pub fn record_owned_tool_wait_observed(
        &self,
        session: &str,
        run: Option<&str>,
        since: Option<i64>,
        finished_at: Option<i64>,
        task_run: Option<(&str, Option<i64>)>,
    ) -> Result<&'static str, CoreStoreError> {
        let due=self.with_read(|c| {
            if !tool_run_is_current(c,session,run,task_run)? {return Ok("run_fenced");}
            c.query_row("SELECT run_id IS NOT ?2 OR tool_in_flight_since_ms IS NOT ?3 FROM owned_execution_tool_wait WHERE session_id=?1",
                params![session,run,since],|r|r.get::<_,bool>(0)).optional().map(|old|if old.unwrap_or(since.is_some()) {"write_due"} else {"unchanged"})
        })?;
        if due != "write_due" {
            return Ok(due);
        }
        self.with_conn(|c| {
            let tx=Transaction::new_unchecked(c,TransactionBehavior::Immediate)?;
            if !tool_run_is_current(&tx,session,run,task_run)? {return Ok("run_fenced");}
            let previous=tx.query_row("SELECT tool_in_flight_since_ms FROM owned_execution_tool_wait WHERE session_id=?1",[session],|r|r.get::<_,Option<i64>>(0)).optional()?.flatten();
            if since.is_none() && finished_at.zip(previous).is_some_and(|(finished,started)|finished<started) {return Ok("stale_result");}
            let changed=tx.execute("INSERT INTO owned_execution_tool_wait(session_id,run_id,tool_in_flight_since_ms) VALUES(?1,?2,?3)
                ON CONFLICT(session_id) DO UPDATE SET run_id=excluded.run_id,tool_in_flight_since_ms=excluded.tool_in_flight_since_ms
                WHERE run_id IS NOT excluded.run_id OR tool_in_flight_since_ms IS NOT excluded.tool_in_flight_since_ms",
                params![session,run,since])?;
            if changed>0 && previous.is_some() && since.is_none() {
                if let Some(at)=finished_at {record_movement(&tx,"session",session,at,"tool_result")?;}
            }
            tx.commit()?;Ok(if changed > 0 {"recorded"} else {"unchanged"})
        })
    }
    pub fn owned_execution_probe_input(
        &self,
        id: &str,
    ) -> Result<Option<(String, String)>, CoreStoreError> {
        self.with_read(|c|c.query_row("SELECT json_extract(worktree_json,'$.path'),json_extract(worktree_json,'$.baseSha')
            FROM manager_task WHERE background_task_id=?1 AND worktree_json IS NOT NULL",[id],|r|Ok(r.get::<_,Option<String>>(0)?.zip(r.get::<_,Option<String>>(1)?))).optional().map(Option::flatten))
    }
    pub fn task_has_stall_owner(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_owner WHERE kind='task' AND id=?1)",
                [id],
                |r| r.get(0),
            )
        })
    }
    pub fn record_owned_run_start(
        &self,
        session: &str,
        run: &str,
        at: i64,
    ) -> Result<(), CoreStoreError> {
        if !self.with_read(|c| c.query_row("SELECT run_id!=?2 OR state!='active' FROM owned_execution_runner WHERE session_id=?1",
            params![session,run],|r|r.get::<_,bool>(0)).optional().map(|r|r.unwrap_or(true)))? {return Ok(());}
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c,TransactionBehavior::Immediate)?;
            if !current_or_new_run(&tx,session,run)? { return Ok(()); }
            tx.execute("INSERT INTO owned_execution_runner(session_id,run_id,state,moved_at_ms,movement)
                VALUES(?1,?2,'active',?3,'run_started') ON CONFLICT(session_id) DO UPDATE SET
                run_id=excluded.run_id,state='active',ended_at_ms=NULL,moved_at_ms=excluded.moved_at_ms,movement='run_started'
                 WHERE run_id!=excluded.run_id OR (state!='active' AND movement!='run_cancelled')",params![session,run,at])?;
            tx.execute(
                "UPDATE manager_task_mason_recovery SET accepted_submission_run_id=NULL
                 WHERE background_task_id IN (SELECT background_task_id FROM manager_task WHERE session_id=?1)
                   AND accepted_submission_run_id IS NOT NULL
                   AND accepted_submission_run_id!=?2",
                params![session,run],
            )?;
            tx.execute("DELETE FROM owned_execution_tool_wait WHERE session_id=?1 AND run_id IS NOT ?2",params![session,run])?;
            tx.commit()?;
            Ok(())
        })
    }
    /// Repeated polls stay on the reader. The SQL also fences races between the
    /// read-side eligibility check and a concurrent run or movement update.
    pub fn observe_owned_runner(
        &self,
        session: &str,
        run: &str,
        state: &str,
        step_at: Option<i64>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let baseline = self.with_read(|c| {
            let due = c.query_row(
                "SELECT run_id!=?2 OR state!=?3 OR COALESCE(?4-moved_at_ms>=60000,0)
            FROM owned_execution_runner WHERE session_id=?1",
                params![session, run, state, step_at],
                |r| r.get::<_, bool>(0),
            )
            .optional()
            ?;
            if due == Some(false) {
                return Ok(None);
            }
            let stale: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM owned_execution_seen_run h
                JOIN owned_execution_runner r USING(session_id) WHERE h.session_id=?1 AND h.run_id=?2 AND r.run_id!=?2)",
                params![session, run], |r| r.get(0))?;
            if stale {
                return Ok(None);
            }
            // Baseline discovery can scan another owner's history. It must not
            // occupy the writer, even when a new runner row is being inserted.
            let baseline = c.query_row("SELECT COALESCE(
                    (SELECT COALESCE(first_started_at,time_created) FROM manager_task WHERE session_id=?1),
                    (SELECT created_at FROM llm_attempt WHERE session_id=?1 LIMIT 1),
                    (SELECT s.started_at_ms FROM agent_sidekick_work s JOIN agent_sidekick_task_session t USING(request_id) WHERE t.session_id=?1 LIMIT 1),0)",
                    [session], |r| r.get::<_, i64>(0))?;
            Ok(Some(baseline))
        })?;
        let Some(baseline) = baseline else {
            return Ok(());
        };
        let ended_at_ms = runner_is_ended(state).then_some(now);
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if !current_or_new_run(&tx, session, run)? {
                return Ok(());
            }
            tx.execute(
                include_str!("owned_execution_stall/runner_write.sql"),
                params![session, run, state, step_at, ended_at_ms, baseline],
            )?;
            tx.commit()?;
            Ok(())
        })
    }
    /// Read all candidates without the writer; only due transitions enter a
    /// short per-execution transaction, where movement and cadence are rechecked.
    pub fn scan_owned_execution_stalls(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.finish_owned_execution_stall_scan(self.prepare_owned_execution_stall_scan(now)?, now)
    }

    pub fn prepare_owned_execution_stall_scan(
        &self,
        now: i64,
    ) -> Result<OwnedExecutionScan, CoreStoreError> {
        self.with_read(|c| {
            let mut scan = OwnedExecutionScan {
                changes: Vec::new(),
                deadlines: Vec::new(),
                deadline_moves: Vec::new(),
                removed: Vec::new(),
                task_ids: Vec::new(),
                probe_task_ids: Vec::new(),
                skipped_task_ids: Default::default(),
                task_runs: Default::default(),
                waiting_task_ids: c
                    .prepare("SELECT execution_id FROM owned_execution_movement WHERE kind=?1")?
                    .query_map([wait_kind("task")], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?,
                held_tool_waits: Default::default(),
                held_tool_updates: Default::default(),
                open_waits: Default::default(),
                open_wait_updates: Default::default(),
                left_task_ids: Default::default(),
                deferred_tasks: Default::default(),
                announced: Default::default(),
            };
            let mut deadlines = c
                .prepare("SELECT kind,execution_id,due_at_ms FROM owned_execution_deadline")?
                .query_map([], |r| {
                    Ok((
                        (r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                        r.get::<_, i64>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<std::collections::BTreeMap<_, _>>>()?;
            for execution in snapshots(c, now)? {
                let stored_deadline =
                    deadlines.remove(&(execution.kind.clone(), execution.execution_id.clone()));
                let deadline = execution.wait_deadline().map(|stall| stall.since_ms);
                let previous = prior_stall(c, &execution.kind, &execution.execution_id)?;
                let due = change_due(&execution, previous.as_ref(), now);
                let watch_task = execution.kind == "task"
                    && !execution.terminal
                    && (due
                        || scan.task_was_waiting(&execution.execution_id)
                        || execution.question_hides_stall(now));
                if watch_task {
                    scan.task_ids.push(execution.execution_id.clone());
                    if let Some(wait) = &execution.held_tool_wait {
                        scan.held_tool_waits
                            .insert(execution.execution_id.clone(), wait.clone());
                    }
                    if let Some(wait) = &execution.open_wait {
                        scan.open_waits
                            .insert(execution.execution_id.clone(), wait.clone());
                    }
                }
                let probe_task = execution.kind == "task"
                    && !execution.terminal
                    && !execution.broca_owns_notice()
                    && !execution.owner_parked
                    && (deadline.is_some_and(|at| now >= at.saturating_sub(120_000))
                        || previous.is_some());
                if probe_task {
                    scan.probe_task_ids.push(execution.execution_id.clone());
                }
                if execution.kind == "task" && (due || watch_task || stored_deadline != deadline) {
                    if let Some((run, _)) = task_notice_facts(c, &execution.execution_id)? {
                        scan.task_runs.insert(execution.execution_id.clone(), run);
                    }
                }
                // Runner waits and worktree probes can change the inputs after the read.
                // Only a move to a later, not-yet-due deadline can skip that recheck.
                if due {
                    if previous.is_some() {
                        scan.announced
                            .insert((execution.kind.clone(), execution.execution_id.clone()));
                    }
                    scan.changes.push(execution);
                } else if stored_deadline != deadline {
                    if let Some(new) = deadline.filter(|&new| {
                        !watch_task
                            && !probe_task
                            && new > now
                            && stored_deadline.is_some_and(|old| new > old)
                    }) {
                        scan.deadline_moves
                            .push((execution.kind, execution.execution_id, new));
                    } else {
                        scan.deadlines.push(execution);
                    }
                } else if watch_task {
                    // Wait transitions can become due after the status read. Reuse the
                    // prepared row only when that observation changed.
                    scan.deferred_tasks
                        .insert(execution.execution_id.clone(), execution);
                }
            }
            scan.removed = deadlines.into_keys().collect();
            Ok(scan)
        })
    }

    pub fn finish_owned_execution_stall_scan(
        &self,
        scan: OwnedExecutionScan,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        let mut sent = 0;
        for candidate in scan.changes.into_iter().chain(scan.deadlines) {
            if candidate.kind == "task" && scan.left_task_ids.contains(&candidate.execution_id) {
                continue;
            }
            // Ask predicates belong on a read connection, not inside the writer
            // transaction used to recheck movement and publish a stall notice.
            let ask_wait = self
                .with_read(|c| WorkerAskWait::read(c, &candidate.kind, &candidate.execution_id))?;
            sent += self.with_conn(|c| {
                let tx = crate::board_generations::transaction_with_behavior(
                    c,
                    TransactionBehavior::Immediate,
                )?;
                let task_run = if candidate.kind == "task" {
                    let Some((run, finished)) = task_notice_facts(&tx, &candidate.execution_id)?
                    else {
                        clear_task_stall(&tx, &candidate.execution_id)?;
                        tx.commit_input()?;
                        return Ok(0);
                    };
                    if scan.task_runs.get(&candidate.execution_id) != Some(&run) {
                        return Ok(0);
                    }
                    // The run can finish while the caller probes its worktree.
                    // No movement or held-tool observation from that probe is
                    // relevant to the finished run.
                    if finished {
                        settle_finished_task_stall(&tx, &candidate.execution_id, now)?;
                        tx.commit_input()?;
                        return Ok(0);
                    }
                    Some(run)
                } else {
                    None
                };
                let held_update = if candidate.kind == "task" {
                    scan.held_tool_updates.get(&candidate.execution_id)
                } else {
                    None
                };
                if let Some(wait) = held_update {
                    record_wait(
                        &tx,
                        "task",
                        &candidate.execution_id,
                        wait.started_at_ms,
                        &serde_json::to_string(wait).expect("held tool wait serializes"),
                    )?;
                }
                let open_update = if candidate.kind == "task" {
                    scan.open_wait_updates.get(&candidate.execution_id)
                } else {
                    None
                };
                if let Some(wait) = open_update {
                    record_wait(
                        &tx,
                        "task",
                        &candidate.execution_id,
                        wait.started_at_ms,
                        &wait.encode(),
                    )?;
                }
                let fresh = execution(
                    &tx,
                    &candidate.kind,
                    &candidate.execution_id,
                    Some(candidate.movement.clone()),
                    false,
                    now,
                )?;
                let count = if let Some(mut fresh) = fresh {
                    ask_wait.apply(&mut fresh);
                    fresh.owner_parked |=
                        fresh.kind == "task" && scan.skipped_task_ids.contains(&fresh.execution_id);
                    store_deadline(&tx, &fresh)?;
                    let ended = if held_update.is_some() || open_update.is_some() {
                        open_wait::settle_replaced(&tx, &fresh, task_run, now)?
                    } else {
                        0
                    };
                    let previous = prior_stall(&tx, &fresh.kind, &fresh.execution_id)?;
                    if change_due(&fresh, previous.as_ref(), now)
                        || (held_update.is_some() && fresh.stall(now).is_some())
                    {
                        ended + observe(&tx, &fresh, task_run, now)?
                    } else {
                        ended
                    }
                } else {
                    tx.execute(
                        "DELETE FROM owned_execution_deadline WHERE kind=?1 AND execution_id=?2",
                        params![candidate.kind, candidate.execution_id],
                    )?;
                    tx.execute(
                        "DELETE FROM owned_execution_stall WHERE kind=?1 AND execution_id=?2",
                        params![candidate.kind, candidate.execution_id],
                    )?;
                    0
                };
                tx.commit_input()?;
                Ok(count)
            })?;
        }
        if !scan.deadline_moves.is_empty() {
            // Committing the moves together invalidates each affected board once.
            self.with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                {
                    let mut upsert = tx.prepare(UPSERT_DEADLINE_SQL)?;
                    for (kind, id, deadline) in scan.deadline_moves {
                        if kind == "task"
                            && !matches!(task_notice_facts(&tx, &id)?, Some((run, false)) if scan.task_runs.get(&id) == Some(&run))
                        {
                            continue;
                        }
                        upsert.execute(params![kind, id, deadline])?;
                    }
                }
                tx.commit_input()
            })?;
        }
        for (kind, id) in scan.removed {
            self.with_conn(|c| {
                let tx = crate::board_generations::transaction_with_behavior(
                    c,
                    TransactionBehavior::Immediate,
                )?;
                if execution(&tx, &kind, &id, None, false, now)?.is_none() {
                    tx.execute(
                        "DELETE FROM owned_execution_deadline WHERE kind=?1 AND execution_id=?2",
                        params![kind, id],
                    )?;
                }
                tx.commit_input()
            })?;
        }
        Ok(sent + self.scan_paused_worker_reminders(now)?)
    }

    pub fn owned_task_stall(&self, id: &str, now: i64) -> Result<Option<Stall>, CoreStoreError> {
        self.with_read(
            |c| Ok(execution(c, "task", id, None, true, now)?.and_then(|e| e.stall(now))),
        )
    }

    pub fn owned_execution_stalls_for_ids(
        &self,
        ids: &[String],
    ) -> Result<std::collections::BTreeMap<String, Stall>, CoreStoreError> {
        self.with_read(|c| {
            let mut result=std::collections::BTreeMap::new();
            for ids in ids.chunks(500) {
                let marks=std::iter::repeat_n("?",ids.len()).collect::<Vec<_>>().join(",");
                let sql=format!("SELECT execution_id,stalled_since_ms,reason FROM owned_execution_stall WHERE execution_id IN ({marks})");
                for row in c.prepare(&sql)?.query_map(rusqlite::params_from_iter(ids),|r|Ok((r.get::<_,String>(0)?,Stall{since_ms:r.get(1)?,reason:r.get(2)?})))? {
                    let (id,stall)=row?;result.insert(id,stall);
                }
            }
            Ok(result)
        })
    }

    /// Remember a wait without reading or updating the execution's source row.
    pub fn record_owned_execution_wait(
        &self,
        kind: &str,
        id: &str,
        at: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| record_wait(c, kind, id, at, "wait_started"))
    }

    /// Resume an execution after a legitimate wait. Keep its deadline baseline
    /// separate from ordinary movement so a later event cannot erase the reset.
    pub fn reset_owned_execution_stall_clock(
        &self,
        kind: &str,
        id: &str,
        at: i64,
    ) -> Result<(), CoreStoreError> {
        let reset_kind = clock_reset_kind(kind);
        let due = self.with_read(|c| {
            c.query_row(
            "SELECT moved_at_ms<?3 FROM owned_execution_movement WHERE kind=?1 AND execution_id=?2",
            params![reset_kind, id, at], |r| r.get::<_, bool>(0),
        ).optional().map(|due| due.unwrap_or(true))
        })?;
        if !due {
            return Ok(());
        }
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            record_movement(&tx, kind, id, at, "wait_ended")?;
            record_movement(&tx, &reset_kind, id, at, "wait_ended")?;
            tx.execute(
                "DELETE FROM owned_execution_movement WHERE kind=?1 AND execution_id=?2",
                params![wait_kind(kind), id],
            )?;
            tx.commit()?;
            Ok(())
        })
    }

    pub fn record_owned_execution_movement(
        &self,
        kind: &str,
        id: &str,
        at: i64,
        event: &str,
    ) -> Result<(), CoreStoreError> {
        let due = self.with_read(|c| {
            c.prepare_cached("SELECT ?3>moved_at_ms AND (?4=0 OR ?3-moved_at_ms>=60000) FROM owned_execution_movement WHERE kind=?1 AND execution_id=?2")?
                .query_row(params![kind, id, at, throttled(event)], |r| r.get::<_, bool>(0))
                .optional()
        })?;
        if due == Some(false) {
            return Ok(());
        }
        self.with_conn(|c| record_movement(c, kind, id, at, event))
    }

    pub fn record_owned_send_refusal(
        &self,
        session: &str,
        send: &str,
        refusal: &Value,
    ) -> Result<(), CoreStoreError> {
        let refusal = refusal.to_string();
        if self.with_read(|c|c.query_row("SELECT EXISTS(SELECT 1 FROM owned_execution_pending_send WHERE session_id=?1 AND send_id=?2)
            AND EXISTS(SELECT 1 FROM owned_execution_send_refusal WHERE session_id=?1 AND send_id=?2 AND refusal_json=?3)",
            params![session,send,refusal],|r|r.get::<_,bool>(0)))? {return Ok(());}
        self.with_conn(|c| {
            let tx=Transaction::new_unchecked(c,TransactionBehavior::Immediate)?;
            tx.execute("INSERT INTO owned_execution_send_refusal(session_id,send_id,refusal_json) VALUES(?1,?2,?3)
                ON CONFLICT(session_id,send_id) DO UPDATE SET refusal_json=excluded.refusal_json
                WHERE refusal_json!=excluded.refusal_json",params![session,send,refusal])?;
            tx.execute("INSERT OR IGNORE INTO owned_execution_pending_send(session_id,send_id,queued_at_ms) VALUES(?1,?2,?3)",params![session,send,crate::now_ms()])?;
            tx.commit()?;
            Ok(())
        })
    }

    pub fn record_owned_send_receipt(
        &self,
        session: &str,
        send: &str,
        pending: bool,
    ) -> Result<(), CoreStoreError> {
        let (stored,refused)=self.with_read(|c|c.query_row("SELECT EXISTS(SELECT 1 FROM owned_execution_pending_send WHERE session_id=?1 AND send_id=?2),
            EXISTS(SELECT 1 FROM owned_execution_send_refusal WHERE session_id=?1 AND send_id=?2)",params![session,send],|r|Ok((r.get::<_,bool>(0)?,r.get::<_,bool>(1)?))))?;
        let unchanged = if pending { stored } else { !stored && !refused };
        if unchanged {
            return Ok(());
        }
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if pending {
                tx.execute(
                    "INSERT OR IGNORE INTO owned_execution_pending_send(session_id,send_id,queued_at_ms) VALUES(?1,?2,?3)",
                    params![session, send,crate::now_ms()],
                )?;
            } else {
                tx.execute(
                    "DELETE FROM owned_execution_pending_send WHERE session_id=?1 AND send_id=?2",
                    params![session, send],
                )?;
                tx.execute(
                    "DELETE FROM owned_execution_send_refusal WHERE session_id=?1 AND send_id=?2",
                    params![session, send],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
