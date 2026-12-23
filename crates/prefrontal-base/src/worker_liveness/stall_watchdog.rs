//! The stall watchdog: notices a running worker that is stuck inside one tool call, or that has
//! shown no worker or worktree activity for hours, and tells its parent once, with evidence.
//!
//! The silent-stall detector deliberately leaves a worker alone while one of its tool calls is
//! in flight, because a long build looks just like a hang. A tool call that never returns would
//! therefore stay invisible, with `work show` reporting the worker as active. This watchdog covers that gap without acting on
//! the worker: it never kills a process or cancels a task, it only reports, and the parent
//! decides.
//!
//! Two rules, both configurable under `workers.stall` in the alfonso config:
//! - one tool call has been running for at least `tool_call_minutes` (default 30);
//! - a task with a worktree has had no tool/model activity, commit or file change
//!   for at least `no_progress_minutes` (default 120).
//! A live Broca model step replaces the second clock: it gets 30 minutes before
//! first content on each attempt, then ten minutes between content records.
//!
//! When a rule trips, the evidence is gathered once: the tool and its command, the process tree
//! running it (CPU, elapsed time, children, whether its output file grew recently), the last
//! worker activity, commit and file change. A process waiting for a compile slot is reported as waiting,
//! not as stalled. This file holds the rules, the evidence probes and the notice text; the
//! runtime pass that reads transcripts and sends the notice lives with the other liveness passes.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// `progress_json` key holding the watchdog's durable state for a task.
pub const STALL_WATCH_KEY: &str = "stallWatch";

/// Cleanup writes can refresh a settled row's `time_updated`; they are not worker
/// activity. Only an unfinalized, mechanically live running task can be stalled.
pub fn stall_watch_eligible(task: &prefrontal_core::manager::ManagerTaskRecord) -> bool {
    task.task_state.as_deref() == Some("running")
        && task.recovery_state != "terminal"
        && task.finalized_at.is_none()
}

/// How often the watchdog looks at every running worker.
pub const STALL_WATCHDOG_PASS_INTERVAL_MS: i64 = 60_000;

#[cfg(target_os = "macos")]
const PS: &str = "/bin/ps";
#[cfg(target_os = "linux")]
const PS: &str = "ps";
/// Without `a`, `ps` leaves out the processes of other people on this computer, whose
/// command lines are none of our business.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const OWN_PROCESSES: &str = "-xo";
/// Output written within this window counts as "still producing output".
pub const OUTPUT_QUIET_MS: i64 = 10 * 60_000;
/// Backstop for refreshing status when events have not reported a change.
const STATUS_PROBE_INTERVAL_MS: i64 = 5 * 60_000;
/// How often the cached commit and bounded tracked-file sample runs per task.
pub const PROGRESS_PROBE_INTERVAL_MS: i64 = 10 * 60_000;
/// A call the harness gave no start time is timed from the watchdog's first sighting. That
/// sighting is written to the task row once the call has been watched this long, so a core
/// restart does not reset the clock of a call that is already long.
pub const FIRST_SIGHTING_PERSIST_AFTER_MS: i64 = 5 * 60_000;
/// How often a call reported as waiting for a compile slot is looked at again.
pub const COMPILE_SLOT_RECHECK_MS: i64 = 10 * 60_000;
/// A full five minutes without holder CPU time advancing is a blocked build service, not
/// healthy backpressure. Cumulative CPU time, rather than ps's rounded %CPU, proves progress.
#[cfg(any(target_os = "linux", target_os = "macos", test))]
const BUILD_SLOT_IDLE_MS: i64 = 5 * 60_000;
/// Longest tool argument text kept in evidence and notices.
const ARGUMENT_SUMMARY_CHARS: usize = 160;
/// The compile-slot launcher's executable name; a process still running under this name has
/// not been given a slot yet.
const BUILD_SLOT_LAUNCHER: &str = "prefrontal-build-slot";
/// Most notice records kept per task.
const NOTICE_RECORDS_MAX: usize = 16;

/// Thresholds for the two stall rules and the re-notice interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StallWatchdogConfig {
    pub tool_call_ms: i64,
    pub no_progress_ms: i64,
    pub renotify_ms: i64,
}

impl Default for StallWatchdogConfig {
    fn default() -> Self {
        Self {
            tool_call_ms: 30 * 60_000,
            no_progress_ms: 120 * 60_000,
            renotify_ms: 120 * 60_000,
        }
    }
}

/// Longest threshold the config accepts, in minutes (one week).
const MAX_CONFIG_MINUTES: u64 = 7 * 24 * 60;

impl StallWatchdogConfig {
    /// Refresh status even when progress events carry no step or tool timestamps.
    /// Keep at least one watchdog tick between probes.
    pub fn broca_probe_interval_ms(self) -> i64 {
        STATUS_PROBE_INTERVAL_MS
            .min(self.tool_call_ms)
            .min(self.no_progress_ms)
            .max(STALL_WATCHDOG_PASS_INTERVAL_MS)
    }

    /// Apply the `workers.stall` block of one alfonso config document over `self`. A key that
    /// is absent keeps its current value; a key that is not a whole number of minutes from 1 to
    /// a week is reported and also keeps its current value, so one typo cannot switch the
    /// watchdog off.
    pub fn overlay(mut self, document: &Value, source: &str) -> Self {
        let Some(block) = document.pointer("/workers/stall") else {
            return self;
        };
        for (key, slot) in [
            ("tool_call_minutes", &mut self.tool_call_ms),
            ("no_progress_minutes", &mut self.no_progress_ms),
            ("renotify_minutes", &mut self.renotify_ms),
        ] {
            let Some(value) = block.get(key) else {
                continue;
            };
            match value.as_u64() {
                Some(minutes) if (1..=MAX_CONFIG_MINUTES).contains(&minutes) => {
                    *slot = minutes as i64 * 60_000;
                }
                _ => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: {source}: workers.stall.{key} must be a whole number of minutes from 1 to {MAX_CONFIG_MINUTES}; keeping {} min",
                    *slot / 60_000
                ),
            }
        }
        self
    }
}

/// Which rule a stall tripped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StallKind {
    /// One tool call has run past the tool-call threshold.
    ToolCall,
    /// No worker activity, commit or worktree change past the no-progress threshold.
    NoProgress,
}

impl StallKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ToolCall => "tool_call",
            Self::NoProgress => "no_progress",
        }
    }
}

/// The tool call a worker is currently inside.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InFlightTool {
    /// Stable identity of this call across reads: the harness call id when there is one.
    pub key: String,
    pub name: String,
    /// When the harness says the call began. `None` means the watchdog times it from its own
    /// first sighting. An empty pending part instead times the unfinished argument stream
    /// from its message's creation, not from an execution that never started.
    pub started_at: Option<i64>,
    /// The call's command or arguments, cut to a readable length.
    pub arguments: Option<String>,
    /// The call's shell command, when it has one, used to find the process running it.
    pub command: Option<String>,
    /// The host never advanced this empty argument stream from pending to running.
    pub pending_empty_input: bool,
}

/// Tools that block on the parent by design. A worker inside one is waiting for an answer,
/// not stalled.
pub fn tool_waits_on_parent(name: &str) -> bool {
    matches!(name.to_ascii_lowercase().as_str(), "ask" | "question")
}

/// The unfinished tool call in the worker's newest assistant message, if any. If a read marks
/// any call in flight, pick the oldest of those calls. Otherwise, fall back to the oldest call
/// that is not closed by its state or a matching result.
pub fn in_flight_tool(messages: &[CanonicalMessage]) -> Option<InFlightTool> {
    transcript_in_flight_tool(messages, false)
}

/// Visibility includes worker calls waiting for the head to answer a question. Those calls
/// need an age in work views even though waiting for an answer is not a watchdog stall.
pub fn visible_in_flight_tool(messages: &[CanonicalMessage]) -> Option<InFlightTool> {
    transcript_in_flight_tool(messages, true)
}

pub(crate) fn has_marked_in_flight_tool(message: &CanonicalMessage) -> bool {
    message.parts.iter().any(|part| {
        matches!(
            part,
            CanonicalPart::ToolCall {
                in_flight: Some(true),
                ..
            }
        )
    })
}

fn transcript_in_flight_tool(
    messages: &[CanonicalMessage],
    include_parent_waits: bool,
) -> Option<InFlightTool> {
    let order = prefrontal_core::manager::canonical::TranscriptOrder::new(messages);
    let (message_index, message) = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| !message.is_compaction && message.role == "assistant")
        .max_by(|left, right| order.cmp(*left, *right))?;
    // A read can withhold a whole step's result row until the last call finishes.
    // A positive mark identifies which calls are still open. False marks alone do not
    // prove the calls have finished: older reads can report false before a result appears.
    let marked = has_marked_in_flight_tool(message);
    message
        .parts
        .iter()
        .enumerate()
        .filter_map(|(part_index, part)| {
            let CanonicalPart::ToolCall {
                name,
                input,
                state,
                in_flight,
                call_id,
                started_at,
            } = part
            else {
                return None;
            };
            if marked && *in_flight != Some(true) {
                return None;
            }
            if name.eq_ignore_ascii_case("notify")
                || (!include_parent_waits && tool_waits_on_parent(name))
            {
                return None;
            }
            let answers_call = |part: &CanonicalPart| match part {
                CanonicalPart::ToolResult {
                    call_id: result_id, ..
                } => match (call_id.as_deref(), result_id.as_deref()) {
                    (Some(call), Some(result)) => call == result,
                    // Older adapters omit IDs; retain their positional closing rule.
                    _ => true,
                },
                _ => false,
            };
            // A parallel sibling's result cannot close this call. A matching result is
            // stronger evidence than a stale pending/running state in its call part.
            let answered = messages.iter().enumerate().any(|(index, candidate)| {
                !candidate.is_compaction
                    && order
                        .cmp((index, candidate), (message_index, message))
                        .is_gt()
                    && candidate.parts.iter().any(answers_call)
            }) || message.parts.iter().skip(part_index + 1).any(answers_call);
            if state.is_some_and(|state| state.is_finished()) || answered {
                return None;
            }
            let key = call_id.clone().unwrap_or_else(|| {
                format!(
                    "{}#{part_index}",
                    message
                        .identity()
                        .unwrap_or_else(|| message.created_at.to_string())
                )
            });
            let pending_empty_input = !marked
                && matches!(
                    state,
                    Some(prefrontal_core::manager::canonical::ToolCallState::Pending)
                )
                && (input.is_null()
                    || input.as_object().is_some_and(|input| input.is_empty())
                    || input.as_str().is_some_and(|input| input.trim().is_empty()));
            Some(InFlightTool {
                key,
                name: name.clone(),
                started_at: started_at
                    .filter(|at| *at > 0)
                    .or_else(|| pending_empty_input.then_some(message.created_at)),
                arguments: arguments_summary(input),
                command: command_of(input),
                pending_empty_input,
            })
        })
        // An executing call takes precedence over a model's unfinished proposal.
        // The oldest executing call owns the clock.
        .min_by_key(|tool| {
            (
                tool.pending_empty_input,
                tool.started_at.unwrap_or(message.created_at),
            )
        })
}

fn command_of(input: &Value) -> Option<String> {
    ["command", "cmd", "script"]
        .into_iter()
        .find_map(|key| input.get(key).and_then(Value::as_str))
        .map(str::trim)
        .filter(|command| !command.is_empty())
        .map(str::to_string)
}

fn arguments_summary(input: &Value) -> Option<String> {
    let text = match command_of(input) {
        Some(command) => command,
        None => match input {
            Value::Object(map) if !map.is_empty() => input.to_string(),
            _ => return None,
        },
    };
    Some(truncate_chars(
        &text.split_whitespace().collect::<Vec<_>>().join(" "),
        ARGUMENT_SUMMARY_CHARS,
    ))
}

fn truncate_chars(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let mut cut: String = text.chars().take(max.saturating_sub(1)).collect();
    cut.push('…');
    cut
}

/// The rules a worker currently trips. `tool_started_at` is when the in-flight call began (or
/// was first seen); `progress_anchor` includes worker activity as well as the run's start,
/// last commit and last worktree change, and is `None` without a readable worktree probe.
pub fn tripped_kinds(
    config: &StallWatchdogConfig,
    now: i64,
    tool_started_at: Option<i64>,
    progress_anchor: Option<i64>,
) -> Vec<StallKind> {
    let mut kinds = Vec::new();
    if tool_started_at.is_some_and(|started| now.saturating_sub(started) >= config.tool_call_ms) {
        kinds.push(StallKind::ToolCall);
    }
    if progress_anchor.is_some_and(|anchor| now.saturating_sub(anchor) >= config.no_progress_ms) {
        kinds.push(StallKind::NoProgress);
    }
    kinds
}

/// Historical evidence for a notice, not a persisted live step or a clock for future passes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelSilence {
    pub attempt: u64,
    pub since: i64,
}

/// The at-most-once identity of one notice: the task, the tool call, and the rule. The
/// no-progress rule is about the whole task, not one call, so its key carries no call id.
pub fn notice_key(task_id: &str, tool_key: Option<&str>, kind: StallKind) -> String {
    let tool = match kind {
        StallKind::ToolCall => tool_key.unwrap_or("-"),
        StallKind::NoProgress => "-",
    };
    format!("{task_id}:{tool}:{}", kind.as_str())
}

/// One notice already sent, by key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoticeRecord {
    pub key: String,
    pub at: i64,
    pub count: u32,
}

/// The tripped rules whose notice is due: never sent for this key, or sent at least the
/// re-notice interval ago.
pub fn due_notice_kinds(
    notices: &[NoticeRecord],
    task_id: &str,
    tool_key: Option<&str>,
    kinds: &[StallKind],
    now: i64,
    renotify_ms: i64,
) -> Vec<StallKind> {
    kinds
        .iter()
        .copied()
        .filter(|kind| {
            let key = notice_key(task_id, tool_key, *kind);
            notices
                .iter()
                .find(|record| record.key == key)
                .is_none_or(|record| now.saturating_sub(record.at) >= renotify_ms)
        })
        .collect()
}

/// The effect id of the notice for `due` kinds. Each key contributes its own generation
/// (how many notices it has had), so the same notice retried after a failed send reuses its
/// id and is recorded once, while a re-notice two hours later gets a new one.
pub fn notice_effect_id(
    notices: &[NoticeRecord],
    task_id: &str,
    tool_key: Option<&str>,
    due: &[StallKind],
) -> String {
    let parts = due
        .iter()
        .map(|kind| {
            let key = notice_key(task_id, tool_key, *kind);
            let generation = notices
                .iter()
                .find(|record| record.key == key)
                .map_or(1, |record| record.count + 1);
            format!(
                "{}.{generation}",
                key.trim_start_matches(&format!("{task_id}:"))
            )
        })
        .collect::<Vec<_>>();
    format!("worker-stall-{task_id}-{}", parts.join("+"))
}

/// Record that the notice for `due` kinds was sent at `now`.
pub fn record_notices(
    notices: &mut Vec<NoticeRecord>,
    task_id: &str,
    tool_key: Option<&str>,
    due: &[StallKind],
    now: i64,
) {
    for kind in due {
        let key = notice_key(task_id, tool_key, *kind);
        match notices.iter_mut().find(|record| record.key == key) {
            Some(record) => {
                record.at = now;
                record.count = record.count.saturating_add(1);
            }
            None => notices.push(NoticeRecord {
                key,
                at: now,
                count: 1,
            }),
        }
    }
    if notices.len() > NOTICE_RECORDS_MAX {
        notices.sort_by_key(|record| std::cmp::Reverse(record.at));
        notices.truncate(NOTICE_RECORDS_MAX);
    }
}

/// The last commit on a task's branch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitStamp {
    pub at: i64,
    pub subject: String,
}

/// What the commit and worktree probe found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProgressProbe {
    /// False when the worktree is not on disk; the no-progress rule then does not apply.
    pub worktree_present: bool,
    /// The newest commit made on the branch since its base, if any.
    pub last_commit: Option<CommitStamp>,
    /// The newest modification time in the worktree, outside build output and dependencies.
    pub last_file_change_at: Option<i64>,
    /// Why the probe has no answer, e.g. "worktree probe timed out after 10 s". The
    /// no-progress rule cannot be judged then: a probe that never finished is not evidence
    /// that nothing changed.
    pub unavailable: Option<String>,
}

impl ProgressProbe {
    /// The probe as read by [`crate::task_lifecycle::worker_visibility::worktree_activity`], the
    /// same reading `work show` prints, so the no-progress rule and the worktree line agree.
    /// `None` (the worktree is not on disk) switches the rule off.
    pub fn from_read(
        read: crate::task_lifecycle::worker_visibility::WorktreeActivityRead,
        bound: std::time::Duration,
    ) -> Self {
        use crate::task_lifecycle::worker_visibility::WorktreeActivityRead;
        let activity = match read {
            WorktreeActivityRead::Missing => return Self::default(),
            WorktreeActivityRead::TimedOut => return Self::timed_out(bound),
            WorktreeActivityRead::Read(activity) => activity,
        };
        Self {
            worktree_present: true,
            last_commit: activity.last_commit_ms.flatten().map(|at| CommitStamp {
                at,
                subject: activity.last_commit_subject.clone().unwrap_or_default(),
            }),
            last_file_change_at: activity.last_file_change_ms,
            unavailable: None,
        }
    }

    /// A probe that did not finish within `bound`.
    pub fn timed_out(bound: std::time::Duration) -> Self {
        Self {
            worktree_present: true,
            unavailable: Some(format!(
                "worktree probe timed out after {}",
                describe_bound(bound)
            )),
            ..Self::default()
        }
    }

    /// The newest moment the task is known to have made progress, or `None` when the rule
    /// cannot apply (no worktree on disk, or the probe has no answer).
    pub fn anchor(&self, run_started_at: i64) -> Option<i64> {
        (self.worktree_present && self.unavailable.is_none()).then(|| {
            run_started_at
                .max(self.last_commit.as_ref().map_or(0, |commit| commit.at))
                .max(self.last_file_change_at.unwrap_or(0))
        })
    }
}

/// What the process running a tool call is doing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessEvidence {
    /// The deepest non-wrapper process under the call.
    pub pid: u32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    pub cpu_percent: f64,
    pub elapsed_ms: i64,
    pub has_children: bool,
    /// Newest write to the call's stdout or stderr file, when those are files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_written_at: Option<i64>,
    /// A compile under the call is waiting for a machine build slot. Holder health decides
    /// whether that is a progressing queue, an unconfirmed wait or a blocked build service.
    #[serde(default)]
    pub waiting_for_compile_slot: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_slots: Option<BuildSlotObservation>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildSlotDepth {
    pub waiters: usize,
    pub holders: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuildSlotHealth {
    Progressing,
    Observing,
    Idle,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildSlotHolder {
    pub pid: u32,
    pub command: String,
    pub cpu_time_ms: i64,
    pub elapsed_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildSlotObservation {
    pub depth: Option<BuildSlotDepth>,
    pub holders: Vec<BuildSlotHolder>,
    pub health: BuildSlotHealth,
    pub idle_since: Option<i64>,
    pub gap: Option<String>,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl BuildSlotObservation {
    fn unavailable(gap: &str) -> Self {
        Self {
            depth: None,
            holders: Vec::new(),
            health: BuildSlotHealth::Observing,
            idle_since: None,
            gap: Some(gap.into()),
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos", test))]
#[derive(Default)]
struct BuildSlotHistory {
    previous: Vec<BuildSlotHolder>,
    idle_since: Option<i64>,
    cached: Option<(i64, BuildSlotObservation)>,
}

#[cfg(any(target_os = "linux", target_os = "macos", test))]
impl BuildSlotHistory {
    fn observe(
        &mut self,
        now: i64,
        depth: BuildSlotDepth,
        holders: Vec<BuildSlotHolder>,
    ) -> BuildSlotObservation {
        // Short compiles can replace every holder between checks. CPU time in a process born
        // after the previous sample is also CPU used within that interval, not an idle queue.
        let advanced = holders.iter().any(|holder| {
            self.previous.iter().any(|old| {
                old.pid == holder.pid
                    && holder.elapsed_ms >= old.elapsed_ms
                    && holder.cpu_time_ms > old.cpu_time_ms
            }) || (holder.cpu_time_ms > 0
                && self
                    .cached
                    .as_ref()
                    .is_some_and(|(at, _)| holder.elapsed_ms < now.saturating_sub(*at))
                && !self
                    .previous
                    .iter()
                    .any(|old| old.pid == holder.pid && holder.elapsed_ms >= old.elapsed_ms))
        });
        let changed = holders.len() != self.previous.len()
            || holders.iter().any(|holder| {
                !self.previous.iter().any(|old| {
                    old.pid == holder.pid
                        && holder.elapsed_ms >= old.elapsed_ms
                        && holder.cpu_time_ms >= old.cpu_time_ms
                })
            });
        let health = if holders.is_empty() {
            self.idle_since = None;
            BuildSlotHealth::Observing
        } else if advanced {
            self.idle_since = None;
            BuildSlotHealth::Progressing
        } else {
            if changed {
                self.idle_since = Some(now);
            }
            let since = *self.idle_since.get_or_insert(now);
            if now.saturating_sub(since) >= BUILD_SLOT_IDLE_MS {
                BuildSlotHealth::Idle
            } else {
                BuildSlotHealth::Observing
            }
        };
        self.previous = holders.clone();
        let observation = BuildSlotObservation {
            depth: Some(depth),
            holders,
            health,
            idle_since: self.idle_since,
            gap: self
                .previous
                .is_empty()
                .then(|| "no readable slot holders".into()),
        };
        self.cached = Some((now, observation.clone()));
        observation
    }
}

/// What the process probe found for a tool call.
#[derive(Debug, Clone, PartialEq)]
pub enum ProcessProbe {
    Found(ProcessEvidence),
    /// The probe ran and no process could be matched to the call.
    NotFound,
    /// The probe has no answer, and why: it timed out, or it was skipped because earlier
    /// killed probes have not exited.
    Unavailable(String),
}

/// `10 s` for whole seconds, `300 ms` below a second.
pub fn describe_bound(bound: std::time::Duration) -> String {
    if bound.as_millis() % 1000 == 0 && bound.as_secs() > 0 {
        format!("{} s", bound.as_secs())
    } else {
        format!("{} ms", bound.as_millis())
    }
}

/// Everything the watchdog knows about one stall, gathered when a rule trips.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StallEvidence {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_silence: Option<ModelSilence>,
    /// Newest model step, tool start/result or host activity; read-only work counts too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_worker_activity_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_stream_activity_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tool_call_cut_off: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_arguments: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_started_at: Option<i64>,
    /// True when the tool's start is the watchdog's first sighting, not a harness timestamp.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tool_start_observed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process: Option<ProcessEvidence>,
    /// Why there is no process evidence when the probe had no answer (timed out, skipped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_probe_unavailable: Option<String>,
    /// Why there are no commit and file-change times when the worktree probe had no answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_probe_unavailable: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_commit: Option<CommitStamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_file_change_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_started_at: Option<i64>,
}

impl StallEvidence {
    pub fn waiting_for_compile_slot(&self) -> bool {
        self.process
            .as_ref()
            .is_some_and(|process| process.waiting_for_compile_slot)
    }
}

/// A stall, live progress, or a build-slot wait qualified by the holders' observed CPU progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerdictStatus {
    PossiblyStalled,
    WaitingForCompileSlot,
    Progressing,
    CheckingBuildSlots,
    BuildSlotsIdle,
    ToolCallCutOff,
}

/// The watchdog's current finding for a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StallVerdict {
    pub status: VerdictStatus,
    pub kinds: Vec<StallKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_key: Option<String>,
    /// When the watchdog first held this verdict.
    pub since: i64,
    /// When the evidence was gathered.
    pub observed_at: i64,
    pub evidence: StallEvidence,
    /// One line describing the finding as of `observed_at`, for readers that display
    /// the stored verdict without recomputing it.
    pub summary: String,
}

/// The first time the watchdog saw a call the harness gave no start time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolSighting {
    pub key: String,
    pub at: i64,
}

/// The watchdog's durable per-task state, kept under [`STALL_WATCH_KEY`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StallWatchState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_sighting: Option<ToolSighting>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<StallVerdict>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notices: Vec<NoticeRecord>,
}

impl StallWatchState {
    pub fn rekey_legacy(&mut self, task_id: &str, messages: &[CanonicalMessage]) {
        for message in messages {
            let (Some(mid), Some(seq)) = (message.message_id.as_deref(), message.seq.as_ref())
            else {
                continue;
            };
            for (index, part) in message.parts.iter().enumerate() {
                if !matches!(part, CanonicalPart::ToolCall { call_id: None, .. }) {
                    continue;
                }
                let old = format!("{seq}#{index}");
                let new = format!("{mid}#{index}");
                if let Some(sighting) = self
                    .first_sighting
                    .as_mut()
                    .filter(|sighting| sighting.key == old)
                {
                    sighting.key = new.clone();
                }
                if let Some(verdict) = self
                    .verdict
                    .as_mut()
                    .filter(|verdict| verdict.tool_key.as_deref() == Some(&old))
                {
                    verdict.tool_key = Some(new.clone());
                }
                let old_notice = notice_key(task_id, Some(&old), StallKind::ToolCall);
                for notice in self
                    .notices
                    .iter_mut()
                    .filter(|notice| notice.key == old_notice)
                {
                    notice.key = notice_key(task_id, Some(&new), StallKind::ToolCall);
                }
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.first_sighting.is_none() && self.verdict.is_none() && self.notices.is_empty()
    }
}

pub fn stall_watch_state(progress_json: Option<&str>) -> StallWatchState {
    let progress = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    stall_watch_state_from(progress.as_ref())
}

fn stall_watch_state_from(progress: Option<&Value>) -> StallWatchState {
    progress
        .and_then(|root| root.get(STALL_WATCH_KEY).cloned())
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default()
}

pub fn write_stall_watch_state(progress_json: Option<&str>, state: &StallWatchState) -> String {
    let mut root = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| Value::Object(Default::default()));
    let object = root.as_object_mut().expect("progress root is an object");
    if state.is_empty() {
        object.remove(STALL_WATCH_KEY);
    } else {
        object.insert(
            STALL_WATCH_KEY.to_string(),
            serde_json::to_value(state).expect("stall watch state serializes"),
        );
    }
    root.to_string()
}

/// Reads the facts the watchdog needs from the machine. Tests replace it with fixed facts.
/// Each call runs on a blocking thread and must stop its own children by `deadline`; the
/// caller also stops waiting for it at that bound whatever it does.
pub trait StallProbe: Send + Sync {
    /// The last commit on the branch since `base_sha` and the newest worktree change.
    fn progress(
        &self,
        worktree: &Path,
        base_sha: &str,
        deadline: std::time::Instant,
    ) -> ProgressProbe;
    /// A bounded sample proves activity, never inactivity. Confirm all eligible paths before
    /// an actionable verdict so edits outside the sample (including new files) cannot stall.
    fn confirm_progress(
        &self,
        worktree: &Path,
        base_sha: &str,
        deadline: std::time::Instant,
    ) -> ProgressProbe {
        self.progress(worktree, base_sha, deadline)
    }
    /// The process running `tool`, if one can be identified.
    fn process(
        &self,
        tool: &InFlightTool,
        worktree: Option<&Path>,
        now: i64,
        deadline: std::time::Instant,
    ) -> ProcessProbe;
}

/// Longest the watchdog waits for one process probe.
pub const PROCESS_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Longest the watchdog waits for one worktree probe.
pub const PROGRESS_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Longest the watchdog waits for one worker's transcript.
pub const TRANSCRIPT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
/// Most bytes of `ps` output read; far more than any process table.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const PS_OUTPUT_CAP: usize = 16 * 1024 * 1024;

#[cfg(any(target_os = "linux", target_os = "macos", test))]
fn complete_ps_output(
    output: crate::bounded_process::BoundedOutput,
) -> Result<Vec<u8>, crate::bounded_process::BoundedOutput> {
    match output {
        crate::bounded_process::BoundedOutput::Exited {
            success: true,
            stdout,
            truncated: false,
        } => Ok(stdout),
        other => Err(other),
    }
}

/// The watchdog's in-memory state, shared by every pass.
pub struct StallWatchdogRuntime {
    last_pass_at: AtomicI64,
    /// True while a pass runs; a pass is never started over a running one.
    pass_running: std::sync::atomic::AtomicBool,
    /// `(process, worktree)` probe bounds; tests shorten them.
    probe_timeouts: Mutex<(std::time::Duration, std::time::Duration)>,
    probe: Mutex<Arc<dyn StallProbe>>,
    /// Commit and worktree probe results by task, with the time each was taken.
    progress_cache: Mutex<HashMap<String, (i64, ProgressProbe)>>,
    process_cache: Mutex<HashMap<String, (i64, String, ProcessProbe)>>,
    /// First sightings not yet written to the task row, by task.
    sightings: Mutex<HashMap<String, ToolSighting>>,
    /// When this watchdog last read each Broca task's `run.status` itself.
    status_reads: Mutex<HashMap<String, (i64, u128)>>,
    pub tool_wait_diagnostics: super::tool_wait_diagnostics::ToolWaitDiagnostics,
    /// Thresholds that replace the alfonso config (tests).
    config_override: Mutex<Option<StallWatchdogConfig>>,
    /// Whether the parent is in quiet hours, replacing the config read (tests).
    #[cfg(any(test, feature = "test-support"))]
    pub quiet_hours_override: Mutex<Option<bool>>,
}

impl Default for StallWatchdogRuntime {
    fn default() -> Self {
        Self {
            last_pass_at: AtomicI64::new(i64::MIN),
            pass_running: std::sync::atomic::AtomicBool::new(false),
            probe_timeouts: Mutex::new((PROCESS_PROBE_TIMEOUT, PROGRESS_PROBE_TIMEOUT)),
            probe: Mutex::new(Arc::new(SystemStallProbe::default())),
            progress_cache: Mutex::new(HashMap::new()),
            process_cache: Mutex::new(HashMap::new()),
            sightings: Mutex::new(HashMap::new()),
            status_reads: Mutex::new(HashMap::new()),
            tool_wait_diagnostics: Default::default(),
            config_override: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            quiet_hours_override: Mutex::new(None),
        }
    }
}

impl StallWatchdogRuntime {
    /// Claim the pass due at `now`: at most once per pass interval, and never while an
    /// earlier pass is still running. The returned guard marks the pass running until dropped.
    pub fn claim_pass(&self, now: i64) -> Option<StallPassGuard<'_>> {
        let last = self.last_pass_at.load(Ordering::Acquire);
        if last != i64::MIN
            && now.saturating_sub(last) < STALL_WATCHDOG_PASS_INTERVAL_MS
            && now >= last
        {
            return None;
        }
        if self
            .pass_running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return None;
        }
        if self
            .last_pass_at
            .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            self.pass_running.store(false, Ordering::Release);
            return None;
        }
        Some(StallPassGuard {
            running: &self.pass_running,
        })
    }

    /// Whether a pass is running now.
    pub fn pass_running(&self) -> bool {
        self.pass_running.load(Ordering::Acquire)
    }

    pub fn probe_timeouts(&self) -> (std::time::Duration, std::time::Duration) {
        *self
            .probe_timeouts
            .lock()
            .expect("stall probe timeouts poisoned")
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_probe_timeouts(&self, process: std::time::Duration, worktree: std::time::Duration) {
        *self
            .probe_timeouts
            .lock()
            .expect("stall probe timeouts poisoned") = (process, worktree);
    }

    pub fn probe(&self) -> Arc<dyn StallProbe> {
        Arc::clone(&self.probe.lock().expect("stall probe poisoned"))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_probe(&self, probe: Arc<dyn StallProbe>) {
        *self.probe.lock().expect("stall probe poisoned") = probe;
    }

    pub fn config_override(&self) -> Option<StallWatchdogConfig> {
        *self.config_override.lock().expect("stall config poisoned")
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_config_override(&self, config: Option<StallWatchdogConfig>) {
        *self.config_override.lock().expect("stall config poisoned") = config;
    }

    /// The cached progress probe for a task, when taken less than the probe interval ago.
    pub fn cached_progress(&self, task_id: &str, now: i64) -> Option<ProgressProbe> {
        self.progress_cache
            .lock()
            .expect("stall progress cache poisoned")
            .get(task_id)
            .filter(|(at, _)| now.saturating_sub(*at) < PROGRESS_PROBE_INTERVAL_MS && now >= *at)
            .map(|(_, probe)| probe.clone())
    }

    pub fn store_progress(&self, task_id: &str, now: i64, probe: ProgressProbe) {
        self.progress_cache
            .lock()
            .expect("stall progress cache poisoned")
            .insert(task_id.to_string(), (now, probe));
    }

    pub fn cached_process(&self, task_id: &str, tool_key: &str, now: i64) -> Option<ProcessProbe> {
        self.process_cache
            .lock()
            .expect("process cache poisoned")
            .get(task_id)
            .filter(|(at, _, _)| now.saturating_sub(*at) < STALL_WATCHDOG_PASS_INTERVAL_MS)
            .map(|(_, key, probe)| {
                if key == tool_key {
                    probe.clone()
                } else {
                    ProcessProbe::Unavailable(
                        "process probe deferred until the next watchdog period: tool changed"
                            .into(),
                    )
                }
            })
    }

    pub fn store_process(&self, task_id: &str, tool_key: &str, now: i64, probe: ProcessProbe) {
        self.process_cache
            .lock()
            .expect("process cache poisoned")
            .insert(task_id.to_string(), (now, tool_key.to_string(), probe));
    }

    /// The first sighting of `key` for a task: the durable one when it names the same call,
    /// else the in-memory one, else `now`.
    pub fn sighting(
        &self,
        task_id: &str,
        key: &str,
        durable: Option<&ToolSighting>,
        now: i64,
    ) -> ToolSighting {
        if let Some(durable) = durable.filter(|sighting| sighting.key == key) {
            return durable.clone();
        }
        let mut sightings = self.sightings.lock().expect("stall sightings poisoned");
        let entry = sightings
            .entry(task_id.to_string())
            .or_insert_with(|| ToolSighting {
                key: key.to_string(),
                at: now,
            });
        if entry.key != key {
            *entry = ToolSighting {
                key: key.to_string(),
                at: now,
            };
        }
        entry.clone()
    }

    /// Whether this watchdog read the task's `run.status` within its probe interval.
    pub fn status_read_recently(
        &self,
        task_id: &str,
        event_count: u128,
        now: i64,
        interval_ms: i64,
    ) -> bool {
        self.status_reads
            .lock()
            .expect("stall status reads poisoned")
            .get(task_id)
            .is_some_and(|(at, count)| {
                *count == event_count && now >= *at && now.saturating_sub(*at) < interval_ms
            })
    }

    pub fn note_status_read(&self, task_id: &str, event_count: u128, now: i64) {
        self.status_reads
            .lock()
            .expect("stall status reads poisoned")
            .insert(task_id.to_string(), (now, event_count));
    }

    /// Drop the in-memory state of tasks no longer running.
    pub fn retain_tasks(&self, running: &std::collections::HashSet<String>) {
        self.tool_wait_diagnostics.retain_tasks(running);
        self.status_reads
            .lock()
            .expect("stall status reads poisoned")
            .retain(|task, _| running.contains(task));
        self.process_cache
            .lock()
            .expect("process cache poisoned")
            .retain(|task_id, _| running.contains(task_id));
        self.progress_cache
            .lock()
            .expect("stall progress cache poisoned")
            .retain(|task, _| running.contains(task));
        self.sightings
            .lock()
            .expect("stall sightings poisoned")
            .retain(|task, _| running.contains(task));
    }
}

/// Marks a watchdog pass running for as long as it lives.
pub struct StallPassGuard<'a> {
    running: &'a std::sync::atomic::AtomicBool,
}

impl Drop for StallPassGuard<'_> {
    fn drop(&mut self) {
        self.running.store(false, Ordering::Release);
    }
}

/// The real-machine probe: cached tracked-file samples for positive progress, a complete
/// worktree activity confirmation before verdicts, and ps plus native cwd/stdout lookups.
#[derive(Default)]
pub struct SystemStallProbe {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    build_slots: Mutex<BuildSlotHistory>,
    pub(super) progress_files: Mutex<super::progress_files::ProgressFiles>,
}

impl StallProbe for SystemStallProbe {
    fn progress(
        &self,
        worktree: &Path,
        base_sha: &str,
        deadline: std::time::Instant,
    ) -> ProgressProbe {
        use crate::task_lifecycle::worker_visibility::{last_task_commit, ProbeTimedOut};
        let bound = deadline.saturating_duration_since(std::time::Instant::now());
        if !worktree.is_dir() {
            return ProgressProbe::default();
        }
        let commit = match last_task_commit(worktree, base_sha, deadline) {
            Ok(commit) => commit
                .flatten()
                .map(|(at, subject)| CommitStamp { at, subject }),
            Err(ProbeTimedOut) => return ProgressProbe::timed_out(bound),
        };
        let changed = match self
            .progress_files
            .lock()
            .expect("progress files poisoned")
            .sample(worktree, deadline)
        {
            Ok(changed) => changed,
            Err(ProbeTimedOut) => return ProgressProbe::timed_out(bound),
        };
        ProgressProbe {
            worktree_present: true,
            last_commit: commit,
            last_file_change_at: changed,
            unavailable: None,
        }
    }

    fn confirm_progress(
        &self,
        worktree: &Path,
        base_sha: &str,
        deadline: std::time::Instant,
    ) -> ProgressProbe {
        let bound = deadline.saturating_duration_since(std::time::Instant::now());
        ProgressProbe::from_read(
            crate::task_lifecycle::worker_visibility::worktree_activity_until(
                &worktree.to_string_lossy(),
                base_sha,
                deadline,
            ),
            bound,
        )
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn process(
        &self,
        tool: &InFlightTool,
        worktree: Option<&Path>,
        now: i64,
        deadline: std::time::Instant,
    ) -> ProcessProbe {
        use crate::bounded_process::{run_bounded, unreaped_children, BoundedOutput};
        let bound = deadline.saturating_duration_since(std::time::Instant::now());
        // A `ps` that ignored SIGKILL means the process table itself is wedged; starting more
        // would only pile up stuck processes.
        let stuck = unreaped_children();
        if stuck > 0 {
            return ProcessProbe::Unavailable(format!(
                "process probe skipped: {stuck} earlier probe process(es) did not exit after being killed"
            ));
        }
        let mut ps = prefrontal_process::Command::new(PS);
        ps.args([OWN_PROCESSES, "pid=,ppid=,pcpu=,etime=,command="]);
        // Elapsed times belong to this ps sample, not to the beginning of the watchdog pass
        // (which may already have spent seconds probing worktree progress). Timestamp before
        // ps so a slow probe cannot make an older process appear to have started more recently.
        let sampled_at = chrono::Utc::now().timestamp_millis();
        let listing = match complete_ps_output(run_bounded(ps, deadline, PS_OUTPUT_CAP)) {
            Ok(stdout) => stdout,
            Err(BoundedOutput::TimedOut) => {
                return ProcessProbe::Unavailable(format!(
                    "process probe timed out after {}",
                    describe_bound(bound)
                ))
            }
            Err(BoundedOutput::Exited {
                truncated: true, ..
            }) => {
                return ProcessProbe::Unavailable(
                    "process probe failed: ps output exceeded cap".into(),
                )
            }
            Err(BoundedOutput::Exited { .. }) => {
                return ProcessProbe::Unavailable(
                    "process probe failed: ps exited with an error".into(),
                )
            }
            Err(BoundedOutput::Failed(error)) => {
                return ProcessProbe::Unavailable(format!("process probe failed: {error}"))
            }
        };
        let rows = parse_ps(&String::from_utf8_lossy(&listing));
        let cwd_pids = match worktree {
            Some(path) => match worktree_processes(path, &rows, deadline) {
                Ok(pids) => Some(pids),
                Err(why) => return ProcessProbe::Unavailable(why),
            },
            None => None,
        };
        let Some(selection) = select_tool_process(
            &rows,
            tool,
            sampled_at,
            std::process::id(),
            cwd_pids.as_ref(),
        ) else {
            return ProcessProbe::NotFound;
        };
        let build_slots = selection
            .slot_launcher_waiting
            .then(|| {
                crate::build_budget::locations()
                    .ok()
                    .and_then(|(_, root)| self.build_slot_observation(&root, &rows, now, deadline))
            })
            .flatten();
        let output_written_at = [selection.root_pid, selection.busiest.pid]
            .into_iter()
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .flat_map(|pid| output_files(pid, deadline))
            .filter_map(|path| modified_ms(&path).map(|at| (path, at)))
            .max_by_key(|(_, at)| *at);
        ProcessProbe::Found(ProcessEvidence {
            pid: selection.busiest.pid,
            command: selection.busiest.command,
            cpu_percent: selection.busiest.cpu_percent,
            elapsed_ms: selection.busiest.elapsed_ms,
            has_children: selection.busiest_has_children,
            output_written_at: output_written_at.map(|(_, at)| at),
            waiting_for_compile_slot: selection.slot_launcher_waiting,
            build_slots,
        })
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    fn process(
        &self,
        _tool: &InFlightTool,
        _worktree: Option<&Path>,
        _now: i64,
        _deadline: std::time::Instant,
    ) -> ProcessProbe {
        ProcessProbe::Unavailable(PROCESS_CWD_UNSUPPORTED.into())
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl SystemStallProbe {
    fn slot_gap(&self, now: i64, gap: &str) -> Option<BuildSlotObservation> {
        let observation = BuildSlotObservation::unavailable(gap);
        self.build_slots
            .lock()
            .expect("slot history poisoned")
            .cached = Some((now, observation.clone()));
        Some(observation)
    }
    fn build_slot_observation(
        &self,
        root: &Path,
        rows: &[ProcessRow],
        now: i64,
        deadline: std::time::Instant,
    ) -> Option<BuildSlotObservation> {
        // All workers in one pass see the same holder observation. Re-reading per worker
        // would compare samples milliseconds apart and turn a healthy queue into "idle".
        if let Some((at, observation)) = &self
            .build_slots
            .lock()
            .expect("slot history poisoned")
            .cached
        {
            if now.saturating_sub(*at) < STALL_WATCHDOG_PASS_INTERVAL_MS {
                return Some(observation.clone());
            }
        }
        let Some(locks) = build_slot_locks(root, Some(rows), deadline) else {
            return self.slot_gap(now, "build-slot lock probe unavailable");
        };
        let mut ps = prefrontal_process::Command::new(PS);
        ps.args([OWN_PROCESSES, "pid=,time="]);
        let times = match complete_ps_output(crate::bounded_process::run_bounded(
            ps,
            deadline,
            PS_OUTPUT_CAP,
        )) {
            Ok(stdout) => parse_cpu_times(&String::from_utf8_lossy(&stdout)),
            Err(_) => return self.slot_gap(now, "build-slot holder CPU probe unavailable"),
        };
        let holders: Option<Vec<_>> = locks
            .holder_pids
            .iter()
            .map(|pid| {
                let row = rows.iter().find(|row| row.pid == *pid)?;
                Some(BuildSlotHolder {
                    pid: *pid,
                    command: row.command.clone(),
                    cpu_time_ms: *times.get(pid)?,
                    elapsed_ms: row.elapsed_ms,
                })
            })
            .collect();
        let Some(holders) = holders else {
            return self.slot_gap(now, "a slot holder changed during the probe");
        };
        Some(
            self.build_slots
                .lock()
                .expect("slot history poisoned")
                .observe(now, locks.depth, holders),
        )
    }
}

#[cfg(any(target_os = "linux", target_os = "macos", test))]
fn parse_cpu_times(text: &str) -> HashMap<u32, i64> {
    text.lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let pid = fields.next()?.parse().ok()?;
            let time = fields.next()?;
            let (clock, seconds) = time.rsplit_once(':')?;
            let seconds = seconds.replace(',', ".").parse::<f64>().ok()?;
            let prefix_ms = parse_etime(&format!("{clock}:00"))?;
            Some((pid, prefix_ms + (seconds * 1_000.0) as i64))
        })
        .collect()
}

/// One row of `ps -xo pid=,ppid=,pcpu=,etime=,command=`.
#[derive(Debug, Clone, PartialEq)]
pub struct ProcessRow {
    pub pid: u32,
    pub ppid: u32,
    pub cpu_percent: f64,
    pub elapsed_ms: i64,
    pub command: String,
}

pub fn parse_ps(text: &str) -> Vec<ProcessRow> {
    text.lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let pid = fields.next()?.parse().ok()?;
            let ppid = fields.next()?.parse().ok()?;
            let cpu_percent = fields.next()?.replace(',', ".").parse().ok()?;
            let elapsed_ms = parse_etime(fields.next()?)?;
            let command = fields.collect::<Vec<_>>().join(" ");
            Some(ProcessRow {
                pid,
                ppid,
                cpu_percent,
                elapsed_ms,
                command,
            })
        })
        .collect()
}

/// `ps` elapsed time: `[[dd-]hh:]mm:ss`.
pub fn parse_etime(text: &str) -> Option<i64> {
    let (days, clock) = match text.split_once('-') {
        Some((days, clock)) => (days.parse::<i64>().ok()?, clock),
        None => (0, text),
    };
    let fields = clock
        .split(':')
        .map(|field| field.parse::<i64>().ok())
        .collect::<Option<Vec<_>>>()?;
    let (hours, minutes, seconds) = match fields.as_slice() {
        [minutes, seconds] => (0, *minutes, *seconds),
        [hours, minutes, seconds] => (*hours, *minutes, *seconds),
        _ => return None,
    };
    Some((((days * 24 + hours) * 60 + minutes) * 60 + seconds) * 1000)
}

/// The process tree found running a tool call.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolProcessSelection {
    pub root_pid: u32,
    pub busiest: ProcessRow,
    pub busiest_has_children: bool,
    /// Some process under the call is the compile-slot launcher still waiting for a slot.
    pub slot_launcher_waiting: bool,
}

/// Shortest command fragment useful for ranking already-owned processes.
const COMMAND_NEEDLE_MIN_CHARS: usize = 6;
/// Longest command fragment matched against process command lines.
const COMMAND_NEEDLE_MAX_CHARS: usize = 48;

/// ps rounds elapsed time to seconds; allow two seconds for sampling and clock skew, not
/// minutes of unrelated process lifetime.
const PROCESS_START_TOLERANCE_MS: i64 = 2_000;

fn process_ancestry<'a>(
    row: &'a ProcessRow,
    by_pid: &HashMap<u32, &'a ProcessRow>,
) -> Vec<&'a ProcessRow> {
    let mut chain = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut current = Some(row);
    while let Some(row) = current.filter(|row| seen.insert(row.pid)) {
        chain.push(row);
        current = by_pid.get(&row.ppid).copied();
    }
    chain
}

fn editor_or_language_server(command: &str) -> bool {
    let command = command.to_ascii_lowercase();
    let mut words = command.split_whitespace();
    let program = words
        .next()
        .and_then(|program| Path::new(program).file_name())
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    matches!(
        program,
        "rust-analyzer"
            | "rust-analyzer-proc-macro-srv"
            | "clangd"
            | "gopls"
            | "jdtls"
            | "pylsp"
            | "pyright"
            | "pyright-langserver"
            | "typescript-language-server"
            | "tsserver"
            | "vue-language-server"
            | "svelte-language-server"
            | "vscode-json-language-server"
            | "vscode-html-language-server"
            | "vscode-css-language-server"
            | "code"
            | "code-insiders"
            | "cursor"
            | "zed"
            | "idea"
            | "eclipse"
            | "emacs"
            | "nvim"
            | "vim"
            | "sublime_text"
    ) || (matches!(program, "node" | "nodejs" | "bun")
        && words.any(|word| {
            matches!(
                Path::new(word).file_name().and_then(|name| name.to_str()),
                Some(
                    "tsserver.js"
                        | "typingsinstaller.js"
                        | "typescript-language-server"
                        | "pyright-langserver.js"
                        | "vscode-json-languageserver"
                )
            )
        }))
        || [
            "/visual studio code.app/",
            "/cursor.app/",
            "/zed.app/",
            "/intellij idea.app/",
            "/code helper",
        ]
        .iter()
        .any(|path| command.contains(path))
}

/// Cwd and start time prove ownership; command text only ranks already-owned processes.
/// AFT's shell wrapper can hide the command in a payload file, so its descendants also count.
/// Without a worktree or an actual call start, there is no safe attribution: the transcript
/// does not supply a runner/tool pid, and a matching command alone could belong to any worker.
/// Inspect every ancestor for editor/language-server ownership, including helpers with an
/// otherwise innocuous executable name. Queue detection examines the selected tree as a whole.
pub fn select_tool_process(
    rows: &[ProcessRow],
    tool: &InFlightTool,
    now: i64,
    own_pid: u32,
    cwd_pids: Option<&std::collections::HashSet<u32>>,
) -> Option<ToolProcessSelection> {
    let started_at = tool.started_at?;
    let cwd_pids = cwd_pids?;
    let by_pid: HashMap<_, _> = rows.iter().map(|row| (row.pid, row)).collect();
    let needle = tool.command.as_deref().and_then(|command| {
        let first_line = command
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())?;
        let needle: String = first_line.chars().take(COMMAND_NEEDLE_MAX_CHARS).collect();
        (needle.chars().count() >= COMMAND_NEEDLE_MIN_CHARS).then_some(needle)
    });
    let command_matches = |row: &ProcessRow| {
        needle
            .as_ref()
            .is_some_and(|needle| row.command.contains(needle))
            || row
                .command
                .split_whitespace()
                .next()
                .and_then(|program| Path::new(program).file_name())
                .and_then(|name| name.to_str())
                .is_some_and(|program| {
                    tool.command.as_deref().is_some_and(|command| {
                        command.split_whitespace().any(|word| {
                            Path::new(word).file_name().and_then(|name| name.to_str())
                                == Some(program)
                        })
                    })
                })
    };
    // The observer and its ancestors cannot be the worker's tool call.
    let mut excluded = std::collections::HashSet::new();
    let mut pid = own_pid;
    while excluded.insert(pid) {
        let Some(row) = by_pid.get(&pid) else {
            break;
        };
        pid = row.ppid;
    }
    let qualifies = |row: &ProcessRow| {
        !excluded.contains(&row.pid)
            && now.saturating_sub(row.elapsed_ms)
                >= started_at.saturating_sub(PROCESS_START_TOLERANCE_MS)
            && !process_ancestry(row, &by_pid)
                .iter()
                .any(|ancestor| editor_or_language_server(&ancestor.command))
            && !row.command.starts_with("ps ")
    };
    let matches: Vec<&ProcessRow> = rows
        .iter()
        .filter(|row| qualifies(row) && cwd_pids.contains(&row.pid))
        .collect();
    let match_pids: std::collections::HashSet<u32> = matches.iter().map(|row| row.pid).collect();
    let roots = matches.iter().copied().filter(|row| {
        !process_ancestry(row, &by_pid)
            .iter()
            .skip(1)
            .any(|ancestor| match_pids.contains(&ancestor.pid))
    });
    let mut forest = Vec::new();
    for root in roots {
        let mut tree = vec![(root, 0, command_matches(root))];
        let mut frontier = vec![(root.pid, 0, command_matches(root))];
        while let Some((parent, depth, command_ancestor)) = frontier.pop() {
            for child in rows
                .iter()
                .filter(|row| row.ppid == parent && row.pid != parent)
            {
                if tree.iter().any(|(known, _, _)| known.pid == child.pid) || !qualifies(child) {
                    continue;
                }
                let preferred = command_ancestor || command_matches(child);
                tree.push((child, depth + 1, preferred));
                frontier.push((child.pid, depth + 1, preferred));
            }
        }
        forest.push((root.pid, tree));
    }
    let (root_pid, busiest) = forest
        .iter()
        .flat_map(|(root, tree)| tree.iter().map(move |candidate| (*root, candidate)))
        .filter(|(_, (row, _, _))| !row.command.contains("aft-payload-wrapper"))
        .max_by(
            |(_, (left, left_depth, left_preferred)),
             (_, (right, right_depth, right_preferred))| {
                left_preferred
                    .cmp(right_preferred)
                    .then(right.elapsed_ms.cmp(&left.elapsed_ms))
                    .then(left_depth.cmp(right_depth))
                    .then_with(|| {
                        left.cpu_percent
                            .partial_cmp(&right.cpu_percent)
                            .unwrap_or(std::cmp::Ordering::Equal)
                    })
            },
        )?;
    let busiest = busiest.0.clone();
    let tree = &forest.iter().find(|(root, _)| *root == root_pid)?.1;
    let busiest_has_children = rows.iter().any(|row| row.ppid == busiest.pid);
    // The native launcher execs rustc (or its cache) after acquiring the slot. It remains
    // named prefrontal-build-slot only while waiting; a shell shim with a compiler child
    // must not be mistaken for a waiter.
    let slot_launcher_waiting = tree.iter().any(|(row, _, _)| {
        row.command
            .split_whitespace()
            .next()
            .and_then(|program| Path::new(program).file_name())
            .and_then(|name| name.to_str())
            == Some(BUILD_SLOT_LAUNCHER)
            && !rows.iter().any(|child| child.ppid == row.pid)
    });
    Some(ToolProcessSelection {
        root_pid,
        busiest,
        busiest_has_children,
        slot_launcher_waiting,
    })
}

/// Reclaim must account for heads verifying a finished worker's checkout, not just for worker
/// sessions. Sample the whole process table and reuse the watchdog's native cwd query.
/// Test builds answer the cleanup guard through its path-scoped seam instead of this probe.
#[cfg_attr(test, allow(dead_code))]
pub fn live_process_in_worktree(worktree: &Path) -> Result<Option<u32>, String> {
    live_checkout_process(worktree, false)
}

pub fn checkout_process_commands(worktree: &Path) -> Result<Vec<(u32, String)>, String> {
    #[cfg(windows)]
    let mut commands = programs_in_checkout(worktree)?;
    #[cfg(not(windows))]
    let mut commands = {
        let deadline = std::time::Instant::now() + PROCESS_PROBE_TIMEOUT;
        let rows = list_process_rows(deadline)?;
        let holders = worktree_processes(worktree, &rows, deadline)?;
        rows.into_iter()
            .filter(|row| holders.contains(&row.pid))
            .map(|row| {
                // Use the executable name rather than forwarding command-line arguments,
                // which can contain credentials or other private input.
                (
                    row.pid,
                    row.command
                        .split_whitespace()
                        .next()
                        .unwrap_or("unknown")
                        .to_owned(),
                )
            })
            .collect::<Vec<_>>()
    };
    commands.sort_unstable_by_key(|(pid, _)| *pid);
    Ok(commands)
}

/// Find Cargo or compiler processes with a working directory under the checkout.
/// Copying build artifacts must exclude those writers, not idle shells or
/// editors that the general checkout-cleanup process probe also detects.
pub fn live_cargo_in_checkout(worktree: &Path) -> Result<Option<u32>, String> {
    live_checkout_process(worktree, true)
}

#[cfg(windows)]
fn live_checkout_process(worktree: &Path, cargo_only: bool) -> Result<Option<u32>, String> {
    Ok(programs_in_checkout(worktree)?
        .into_iter()
        .filter(|(_, program)| {
            let name = Path::new(program).file_stem().unwrap_or_default();
            !cargo_only
                || ["cargo", "rustc", "rustdoc"]
                    .iter()
                    .any(|tool| name.eq_ignore_ascii_case(tool))
        })
        .map(|(pid, _)| pid)
        .min())
}

/// The PID and name of every program with a working folder inside the checkout.
#[cfg(windows)]
fn programs_in_checkout(worktree: &Path) -> Result<Vec<(u32, String)>, String> {
    let root = worktree
        .canonicalize()
        .unwrap_or_else(|_| worktree.to_path_buf());
    Ok(working_folders()?
        .into_iter()
        .filter(|found| prefrontal_process::path_starts_with(&found.folder, &root))
        .map(|found| (found.pid, found.program))
        .collect())
}

#[cfg(windows)]
fn working_folders() -> Result<Vec<prefrontal_process::WorkingFolder>, String> {
    prefrontal_process::windows_working_folders(std::time::Instant::now() + PROCESS_PROBE_TIMEOUT)
        .map_err(|error| error.to_string())
}

#[cfg(not(windows))]
fn live_checkout_process(worktree: &Path, cargo_only: bool) -> Result<Option<u32>, String> {
    let deadline = std::time::Instant::now() + PROCESS_PROBE_TIMEOUT;
    let mut rows = list_process_rows(deadline)?;
    if cargo_only {
        rows.retain(|row| {
            row.command
                .split_whitespace()
                .next()
                .is_some_and(|program| {
                    matches!(
                        Path::new(program)
                            .file_name()
                            .and_then(|name| name.to_str()),
                        Some("cargo" | "rustc" | "rustdoc")
                    )
                })
        });
    }
    Ok(worktree_processes(worktree, &rows, deadline)?
        .into_iter()
        .min())
}

/// All of this user's processes, listed once by a bounded `ps`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn list_process_rows(deadline: std::time::Instant) -> Result<Vec<ProcessRow>, String> {
    use crate::bounded_process::{run_bounded, unreaped_children, BoundedOutput};
    if unreaped_children() > 0 {
        return Err("an earlier process probe has not exited".into());
    }
    let mut ps = prefrontal_process::Command::new(PS);
    ps.args([OWN_PROCESSES, "pid=,ppid=,pcpu=,etime=,command="]);
    let listing = match complete_ps_output(run_bounded(ps, deadline, PS_OUTPUT_CAP)) {
        Ok(stdout) => stdout,
        Err(BoundedOutput::TimedOut) => return Err("process listing timed out".into()),
        Err(BoundedOutput::Exited {
            truncated: true, ..
        }) => return Err("process listing exceeded output cap".into()),
        Err(BoundedOutput::Exited { .. }) => return Err("process listing failed".into()),
        Err(BoundedOutput::Failed(error)) => {
            return Err(format!("process listing failed: {error}"))
        }
    };
    let rows = parse_ps(&String::from_utf8_lossy(&listing));
    if rows.is_empty() {
        return Err("process listing was empty".into());
    }
    Ok(rows)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
const PROCESS_CWD_UNSUPPORTED: &str = "process cwd probe unsupported on this platform";

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn list_process_rows(_deadline: std::time::Instant) -> Result<Vec<ProcessRow>, String> {
    Err(PROCESS_CWD_UNSUPPORTED.into())
}

/// Every process's pid and working directory, from one process listing. A cleanup pass that
/// checks many checkouts samples this once and matches each checkout against it, instead of
/// listing the whole process table once per checkout. Processes that exit or deny access between
/// the listing and the cwd query are left out. In test builds the cleanup guard in
/// `worktree_runtime::activity` answers from per-path simulations (`cwd_probe`) instead, so this
/// function is unused there.
#[cfg_attr(test, allow(dead_code))]
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn process_cwd_snapshot() -> Result<Vec<(u32, PathBuf)>, String> {
    let deadline = std::time::Instant::now() + PROCESS_PROBE_TIMEOUT;
    let rows = list_process_rows(deadline)?;
    let mut cwds = Vec::with_capacity(rows.len());
    for row in &rows {
        if std::time::Instant::now() >= deadline {
            return Err("process cwd probe timed out".into());
        }
        #[cfg(target_os = "linux")]
        let cwd = std::fs::read_link(format!("/proc/{}/cwd", row.pid)).ok();
        #[cfg(target_os = "macos")]
        let cwd = super::native_process::cwd(row.pid);
        if let Some(cwd) = cwd {
            cwds.push((row.pid, cwd));
        }
    }
    Ok(cwds)
}

#[cfg(windows)]
pub fn process_cwd_snapshot() -> Result<Vec<(u32, PathBuf)>, String> {
    Ok(working_folders()?
        .into_iter()
        .map(|found| (found.pid, found.folder))
        .collect())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub fn process_cwd_snapshot() -> Result<Vec<(u32, PathBuf)>, String> {
    Err(PROCESS_CWD_UNSUPPORTED.into())
}

/// Read cwd records directly from the kernel, without launching a whole-machine lsof. Path component
/// matching rejects sibling worktrees with a shared prefix. Canonicalization handles /private
/// aliases on macOS, where lsof may spell the scratch root differently from the task row.
#[cfg(not(windows))]
fn worktree_processes(
    worktree: &Path,
    rows: &[ProcessRow],
    deadline: std::time::Instant,
) -> Result<std::collections::HashSet<u32>, String> {
    let root = worktree
        .canonicalize()
        .unwrap_or_else(|_| worktree.to_path_buf());
    #[cfg(target_os = "linux")]
    {
        let mut pids = std::collections::HashSet::new();
        for row in rows {
            if std::time::Instant::now() >= deadline {
                return Err("process cwd probe timed out".into());
            }
            if std::fs::read_link(format!("/proc/{}/cwd", row.pid))
                .is_ok_and(|cwd| cwd.starts_with(&root))
            {
                pids.insert(row.pid);
            }
        }
        Ok(pids)
    }
    #[cfg(target_os = "macos")]
    {
        let mut pids = std::collections::HashSet::new();
        for row in rows {
            if std::time::Instant::now() >= deadline {
                return Err("process cwd probe timed out".into());
            }
            if super::native_process::cwd(row.pid).is_some_and(|cwd| cwd.starts_with(&root)) {
                pids.insert(row.pid);
            }
        }
        Ok(pids)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (root, rows, deadline);
        Err(PROCESS_CWD_UNSUPPORTED.into())
    }
}

#[cfg(test)]
fn lsof_paths(text: &str) -> Vec<(u32, PathBuf)> {
    let mut pid = None;
    let mut paths = Vec::new();
    for line in text.lines() {
        if let Some(value) = line.strip_prefix('p') {
            pid = value.parse().ok();
        }
        if let (Some(pid), Some(path)) = (pid, line.strip_prefix('n')) {
            paths.push((pid, PathBuf::from(path)));
        }
    }
    paths
}

#[cfg(any(target_os = "linux", target_os = "macos", test))]
struct BuildSlotLocks {
    depth: BuildSlotDepth,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    holder_pids: Vec<u32>,
}

/// queue.lock is open only during acquisition and closes before exec; a numeric slot lock
/// survives exec into rustc. Count distinct processes, not persistent lock files (or threads).
#[cfg(test)]
fn parse_build_slot_locks(text: &str, root: &Path) -> BuildSlotLocks {
    locks_from_paths(lsof_paths(text), root)
}

#[cfg(any(target_os = "linux", target_os = "macos", test))]
fn locks_from_paths(paths: Vec<(u32, PathBuf)>, root: &Path) -> BuildSlotLocks {
    let mut waiters = std::collections::HashSet::new();
    let mut holder_files = Vec::new();
    for (pid, path) in paths {
        if path.parent() != Some(root) {
            continue;
        }
        if path.file_name().is_some_and(|name| name == "queue.lock") {
            waiters.insert(pid);
        } else if path
            .extension()
            .is_some_and(|extension| extension == "lock")
            && path
                .file_stem()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.parse::<usize>().is_ok())
        {
            holder_files.push((pid, path));
        }
    }
    // Cache/compiler descendants can inherit the same descriptor. That is one occupied
    // slot, not several holders; a waiter may also briefly open a numeric lock while polling.
    let holders: std::collections::HashSet<_> = holder_files
        .iter()
        .filter(|(pid, _)| !waiters.contains(pid))
        .map(|(_, path)| path.clone())
        .collect();
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let holder_pids = {
        let mut pids: Vec<_> = holder_files
            .into_iter()
            .filter(|(pid, _)| !waiters.contains(pid))
            .map(|(pid, _)| pid)
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        pids.sort_unstable();
        pids
    };
    BuildSlotLocks {
        depth: BuildSlotDepth {
            waiters: waiters.len(),
            holders: holders.len(),
        },
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        holder_pids,
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn build_slot_locks(
    root: &Path,
    rows: Option<&[ProcessRow]>,
    deadline: std::time::Instant,
) -> Option<BuildSlotLocks> {
    if std::time::Instant::now() >= deadline {
        return None;
    }
    let root = root.canonicalize().ok()?;
    let mut paths = Vec::new();
    #[cfg(target_os = "linux")]
    let _ = rows;
    #[cfg(target_os = "macos")]
    if let Some(rows) = rows {
        // The launcher owns its slot; older launchers inherited it into the compiler.
        // Persistent lock files contain no PID. Inspect just these processes' vnode fds,
        // once per pass, rather than asking the kernel to search all fds for each slot.
        for row in rows.iter().filter(|row| {
            row.command.split_whitespace().any(|word| {
                matches!(
                    word.rsplit('/').next(),
                    Some(BUILD_SLOT_LAUNCHER | "rustc" | "sccache")
                )
            })
        }) {
            if std::time::Instant::now() >= deadline {
                return None;
            }
            paths.extend(
                super::native_process::fd_paths(row.pid)?
                    .into_iter()
                    .filter(|path| path.parent() == Some(root.as_path()))
                    .map(|path| (row.pid, path)),
            );
        }
    } else {
        // The direct probe tests open locks in arbitrary fixture processes. Production
        // always supplies its ps rows and never takes this exhaustive test-only path.
        #[cfg(test)]
        for entry in std::fs::read_dir(&root).ok()? {
            if std::time::Instant::now() >= deadline {
                return None;
            }
            let path = entry.ok()?.path();
            if path.extension().is_some_and(|ext| ext == "lock") {
                paths.extend(
                    super::native_process::file_pids(&path)?
                        .into_iter()
                        .map(|pid| (pid, path.clone())),
                );
            }
        }
    }
    #[cfg(target_os = "linux")]
    for entry in std::fs::read_dir("/proc").ok()? {
        if std::time::Instant::now() >= deadline {
            return None;
        }
        let entry = entry.ok()?;
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(fds) = std::fs::read_dir(entry.path().join("fd")) else {
            continue;
        };
        for fd in fds.flatten() {
            if let Ok(path) = std::fs::read_link(fd.path()) {
                if path.parent() == Some(root.as_path()) {
                    paths.push((pid, path));
                }
            }
        }
    }
    Some(locks_from_paths(paths, &root))
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
fn build_slot_depth(root: &Path, deadline: std::time::Instant) -> Option<BuildSlotDepth> {
    build_slot_locks(root, None, deadline).map(|locks| locks.depth)
}

/// The regular files a process has open as stdout and stderr. Read only those descriptors;
/// an expired deadline yields no files (the output is then reported as unreadable).
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn output_files(pid: u32, deadline: std::time::Instant) -> Vec<PathBuf> {
    let mut files = Vec::new();
    #[cfg(target_os = "linux")]
    {
        let _ = deadline;
        for fd in [1, 2] {
            if let Ok(path) = std::fs::read_link(format!("/proc/{pid}/fd/{fd}")) {
                files.push(path);
            }
        }
    }
    #[cfg(target_os = "macos")]
    {
        for fd in [1, 2] {
            if std::time::Instant::now() >= deadline {
                break;
            }
            files.extend(super::native_process::fd_path(pid, fd));
        }
    }
    files.retain(|path| path.is_file());
    files.dedup();
    files
}

#[cfg(any(target_os = "linux", target_os = "macos", test))]
pub(super) fn modified_ms(path: &Path) -> Option<i64> {
    std::fs::metadata(path)
        .ok()?
        .modified()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|duration| duration.as_millis() as i64)
}

/// A duration for people: `71 min` under two hours, then `14h` or `2h 10m`.
pub fn human_duration(ms: i64) -> String {
    let minutes = ms.max(0) / 60_000;
    if minutes < 120 {
        return format!("{minutes} min");
    }
    let hours = minutes / 60;
    if hours >= 48 {
        return format!("{}d {}h", hours / 24, hours % 24);
    }
    match minutes % 60 {
        0 => format!("{hours}h"),
        rest => format!("{hours}h {rest}m"),
    }
}

fn utc_clock(at: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at)
        .map(|time| time.format("%H:%M UTC").to_string())
        .unwrap_or_else(|| "an unknown time".to_string())
}

/// The process clause of a notice or summary.
fn process_clause(process: &ProcessEvidence, now: i64) -> String {
    let children = if process.has_children {
        "with child processes"
    } else {
        "with no child processes"
    };
    let output = match process.output_written_at {
        Some(at) if now.saturating_sub(at) < OUTPUT_QUIET_MS => format!(
            "its output is still growing (last write {} ago)",
            human_duration(now.saturating_sub(at))
        ),
        Some(at) => format!(
            "no new output for {}",
            human_duration(now.saturating_sub(at))
        ),
        None => "its output could not be read".to_string(),
    };
    let command = if process.command.is_empty() {
        String::new()
    } else {
        format!(
            " running `{}`",
            truncate_chars(&process.command, ARGUMENT_SUMMARY_CHARS)
        )
    };
    let mut clause = format!(
        "that process (pid {}{command}) has used ~{:.0}% CPU for {} {children}; {output}",
        process.pid,
        process.cpu_percent,
        human_duration(process.elapsed_ms)
    );
    if process.waiting_for_compile_slot {
        let slots = process.build_slots.as_ref();
        clause.push_str(match slots.map(|slots| slots.health) {
            Some(BuildSlotHealth::Progressing) => {
                "; queued for a build slot; slot holders used CPU since the last check"
            }
            Some(BuildSlotHealth::Idle) => {
                "; build slots held by idle processes (no holder CPU progress for over 5 minutes)"
            }
            _ => "; waiting for a build slot; holder progress not yet confirmed",
        });
        match slots.and_then(|slots| slots.depth.as_ref()) {
            Some(depth) => clause.push_str(&format!(
                " (queue depth: {} waiters, {} slot holders)",
                depth.waiters, depth.holders
            )),
            None => clause.push_str(" (queue depth unavailable)"),
        }
        if let Some(slots) = slots {
            if slots.health == BuildSlotHealth::Idle {
                for holder in &slots.holders {
                    clause.push_str(&format!(
                        "; holder pid {} running `{}`",
                        holder.pid,
                        truncate_chars(&holder.command, ARGUMENT_SUMMARY_CHARS)
                    ));
                }
            }
            if let Some(gap) = &slots.gap {
                clause.push_str(&format!("; {gap}"));
            }
        }
    }
    clause
}

/// The facts of a stall, as one sentence fragment list: the call, its process, the last
/// commit and the last file change.
fn evidence_clauses(kinds: &[StallKind], evidence: &StallEvidence, now: i64) -> Vec<String> {
    let mut clauses = Vec::new();
    if let Some(silence) = evidence.model_silence.as_ref() {
        clauses.push(format!(
            "model has produced no output for {} min on attempt {}",
            now.saturating_sub(silence.since) / 60_000,
            silence.attempt
        ));
    }
    if let Some(name) = evidence.tool_name.as_deref() {
        let age = evidence
            .tool_started_at
            .map(|started| {
                let observed = if evidence.tool_start_observed {
                    " (at least, timed from when core first saw it)"
                } else {
                    ""
                };
                format!(
                    " for {}{observed}",
                    human_duration(now.saturating_sub(started))
                )
            })
            .unwrap_or_default();
        let running = evidence
            .tool_arguments
            .as_deref()
            .map(|arguments| format!(" running `{arguments}`"))
            .unwrap_or_default();
        clauses.push(if evidence.tool_call_cut_off {
            format!("it has held a pending `{name}` part{age}")
        } else {
            format!("it has been in `{name}`{age}{running}")
        });
        if evidence.tool_call_cut_off {
            clauses
                .push("the tool part is pending with empty input and never reached running".into());
        } else {
            match evidence.process.as_ref() {
                Some(process) => clauses.push(process_clause(process, now)),
                None => clauses.push(evidence.process_probe_unavailable.clone().unwrap_or_else(
                    || "the process running it could not be identified".to_string(),
                )),
            }
        }
    } else if kinds.contains(&StallKind::NoProgress) {
        clauses.push("it is not inside a tool call".to_string());
    }
    let worker_activity = evidence.last_worker_activity_at.map(|at| {
        format!(
            "last tool or model activity {} ago",
            human_duration(now.saturating_sub(at))
        )
    });
    if let Some(unavailable) = evidence.worktree_probe_unavailable.as_deref() {
        // Without an answer there is no claim to make about commits or file changes.
        clauses.push(format!(
            "{unavailable}, so its last commit and file change are unknown"
        ));
        clauses.extend(worker_activity);
        return clauses;
    }
    clauses.push(match evidence.last_commit.as_ref() {
        Some(commit) if commit.subject.trim().is_empty() => format!(
            "last commit {} ({} ago)",
            utc_clock(commit.at),
            human_duration(now.saturating_sub(commit.at))
        ),
        Some(commit) => format!(
            "last commit {} ({} ago, \"{}\")",
            utc_clock(commit.at),
            human_duration(now.saturating_sub(commit.at)),
            truncate_chars(&commit.subject, 80)
        ),
        None => match evidence.run_started_at {
            Some(started) => format!(
                "no commit on its branch yet (run started {} ago)",
                human_duration(now.saturating_sub(started))
            ),
            None => "no commit on its branch yet".to_string(),
        },
    });
    if let Some(at) = evidence.last_file_change_at {
        clauses.push(format!(
            "last file change {} ({} ago)",
            utc_clock(at),
            human_duration(now.saturating_sub(at))
        ));
    }
    clauses.extend(worker_activity);
    clauses
}

/// Recent worker activity, output, commits or file changes are live progress. A long call
/// with any of them must not be labelled stalled merely because it crossed the threshold.
pub fn still_progressing(evidence: &StallEvidence, now: i64) -> bool {
    evidence
        .last_worker_activity_at
        .is_some_and(|at| now.saturating_sub(at) < OUTPUT_QUIET_MS)
        || evidence
            .last_stream_activity_at
            .is_some_and(|at| now.saturating_sub(at) < OUTPUT_QUIET_MS)
        || evidence
            .process
            .as_ref()
            .and_then(|process| process.output_written_at)
            .is_some_and(|at| now.saturating_sub(at) < OUTPUT_QUIET_MS)
        || evidence
            .last_commit
            .as_ref()
            .map(|commit| commit.at)
            .into_iter()
            .chain(evidence.last_file_change_at)
            .any(|at| now.saturating_sub(at) < OUTPUT_QUIET_MS)
}

pub fn verdict_status(evidence: &StallEvidence, now: i64) -> VerdictStatus {
    if evidence.tool_call_cut_off {
        VerdictStatus::ToolCallCutOff
    } else if evidence.waiting_for_compile_slot() {
        match evidence
            .process
            .as_ref()
            .and_then(|process| process.build_slots.as_ref())
            .map(|slots| slots.health)
        {
            Some(BuildSlotHealth::Progressing) => VerdictStatus::WaitingForCompileSlot,
            Some(BuildSlotHealth::Idle) => VerdictStatus::BuildSlotsIdle,
            _ => VerdictStatus::CheckingBuildSlots,
        }
    } else if still_progressing(evidence, now) {
        VerdictStatus::Progressing
    } else {
        VerdictStatus::PossiblyStalled
    }
}

/// The parent notice for a stall, without the reminder wrapper.
pub fn stall_notice_text(
    work_item_id: Option<&str>,
    task_id: &str,
    kinds: &[StallKind],
    evidence: &StallEvidence,
    config: &StallWatchdogConfig,
    now: i64,
) -> String {
    let (who, id) = match work_item_id {
        Some(item) => (format!("Worker {item} ({task_id})"), item.to_string()),
        None => (format!("Worker {task_id}"), task_id.to_string()),
    };
    let queued = evidence.waiting_for_compile_slot();
    let status = verdict_status(evidence, now);
    let progressing = status == VerdictStatus::Progressing;
    let lead = if status == VerdictStatus::ToolCallCutOff {
        format!("{who}: tool call cut off before it ran")
    } else if queued {
        match status {
            VerdictStatus::WaitingForCompileSlot => {
                format!("{who} is queued for a build slot (not stalled)")
            }
            VerdictStatus::BuildSlotsIdle => {
                format!("{who} stalled: build slots held by idle processes")
            }
            _ => format!("{who} is waiting for a build slot; checking holder progress"),
        }
    } else if !progressing {
        format!("{who} looks stalled")
    } else {
        format!(
            "{who} has been inside one tool call past the {} watch threshold",
            human_duration(config.tool_call_ms)
        )
    };
    let mut text = format!(
        "{lead}: {}.",
        evidence_clauses(kinds, evidence, now).join("; ")
    );
    if status == VerdictStatus::ToolCallCutOff {
        let session = evidence.session_id.as_deref().unwrap_or("<session-id>");
        text.push_str(&format!(" On the OpenCode host that owns this session, abort the session's turn (`POST /session/{session}/abort`), then `work(action=\"prompt\", id=\"{id}\", prompt=…)` to resume. Core does not auto-abort."));
        return text;
    }
    if queued || progressing {
        text.push_str(" This call is resumable; do not cancel. A prompt reaches the worker after the tool call returns.");
        if status == VerdictStatus::BuildSlotsIdle {
            text.push_str(" Investigate the idle slot holders and their build service; cancelling queued workers does not free those slots.");
        } else if status == VerdictStatus::WaitingForCompileSlot || progressing {
            text.push_str(" Let it finish.");
        }
        return text;
    }
    if kinds.contains(&StallKind::NoProgress) && evidence.model_silence.is_none() {
        text.push_str(&format!(
            " No tool or model activity, commit or worktree change for at least {}.",
            human_duration(config.no_progress_ms)
        ));
    }
    let tool_name = evidence.tool_name.as_deref();
    text.push_str(" Options: ");
    match (tool_name, evidence.process.as_ref()) {
        (Some(name), Some(process)) => text.push_str(&format!(
            "`work(action=\"prompt\", id=\"{id}\", prompt=…)` will reach it only after the tool call returns; to free it now, kill pid {} (its {name} call then returns and the worker continues), or `work(action=\"cancel\", id=\"{id}\")`.",
            process.pid
        )),
        (Some(_), None) => text.push_str(&format!(
            "`work(action=\"prompt\", id=\"{id}\", prompt=…)` will reach it only after the tool call returns, or `work(action=\"cancel\", id=\"{id}\")`."
        )),
        (None, _) => text.push_str(&format!(
            "`work(action=\"prompt\", id=\"{id}\", prompt=…)` to ask what it is doing, or `work(action=\"cancel\", id=\"{id}\")`."
        )),
    }
    text.push_str(" Core does not kill processes or cancel tasks on its own.");
    text
}

/// One line for the stored verdict `summary` and task liveness `stallWatch`, as of `now`.
pub fn verdict_summary(verdict: &StallVerdict, now: i64) -> String {
    let clauses = evidence_clauses(&verdict.kinds, &verdict.evidence, now);
    match verdict.status {
        VerdictStatus::WaitingForCompileSlot => {
            format!("{} (not a stall)", clauses.join("; "))
        }
        VerdictStatus::Progressing => {
            format!("long tool call, still progressing: {}", clauses.join("; "))
        }
        VerdictStatus::CheckingBuildSlots => format!(
            "waiting for a build slot; checking holder progress: {}",
            clauses.join("; ")
        ),
        VerdictStatus::BuildSlotsIdle => {
            format!("build slots held by idle processes: {}", clauses.join("; "))
        }
        VerdictStatus::ToolCallCutOff => {
            let session = verdict
                .evidence
                .session_id
                .as_deref()
                .unwrap_or("<session-id>");
            format!("{}; on its OpenCode host abort the turn (`POST /session/{session}/abort`), then use `work prompt` to resume; core does not auto-abort", clauses.join("; "))
        }
        VerdictStatus::PossiblyStalled => {
            let rules = verdict
                .kinds
                .iter()
                .map(|kind| match kind {
                    StallKind::ToolCall => "long tool call",
                    StallKind::NoProgress => "no tool or model activity, commit or file change",
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("{rules}: {}", clauses.join("; "))
        }
    }
}

pub(crate) fn stall_line_from_value(
    progress: Option<&Value>,
    now: i64,
) -> Option<(&'static str, String)> {
    let verdict = stall_watch_state_from(progress).verdict?;
    let status = match verdict.status {
        VerdictStatus::PossiblyStalled => "possibly_stalled",
        VerdictStatus::WaitingForCompileSlot => "waiting_for_compile_slot",
        VerdictStatus::Progressing => "progressing",
        VerdictStatus::CheckingBuildSlots => "checking_build_slots",
        VerdictStatus::BuildSlotsIdle => "build_slots_idle",
        VerdictStatus::ToolCallCutOff => "tool_call_cut_off",
    };
    Some((status, verdict_summary(&verdict, now)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn only_this_users_processes_are_listed() {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let rows = list_process_rows(deadline).unwrap();
        assert!(rows.iter().any(|row| row.pid == std::process::id()));
        let me = unsafe { libc::geteuid() };
        // Every process of a container can belong to this user, the first one too, so
        // the kernel says whose each one is.
        #[cfg(target_os = "linux")]
        for row in &rows {
            let Ok(status) = std::fs::read_to_string(format!("/proc/{}/status", row.pid)) else {
                continue; // It ended meanwhile.
            };
            let uids = status.lines().find_map(|line| line.strip_prefix("Uid:"));
            let effective = uids.and_then(|uids| uids.split_whitespace().nth(1));
            assert_eq!(effective, Some(me.to_string().as_str()), "{}", row.pid);
        }
        #[cfg(target_os = "macos")]
        assert!(
            me == 0 || rows.iter().all(|row| row.pid != 1),
            "launchd is root's"
        );
    }

    #[test]
    fn truncated_process_listing_is_unavailable() {
        let output = crate::bounded_process::BoundedOutput::Exited {
            success: true,
            stdout: b"partial process table".to_vec(),
            truncated: true,
        };

        assert_eq!(
            complete_ps_output(output),
            Err(crate::bounded_process::BoundedOutput::Exited {
                success: true,
                stdout: b"partial process table".to_vec(),
                truncated: true,
            })
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn cwd_spawn_count_is_zero_per_watchdog_tick() {
        let root = std::env::current_dir().unwrap();
        let rows = vec![row(std::process::id(), 0, 0.0, 0, "core")];
        let scratch = prefrontal_test_support::ScratchDir::new("native-probe-count");
        let before = crate::bounded_process::lsof_probe_count();
        for _ in 0..3 {
            let deadline = std::time::Instant::now() + PROCESS_PROBE_TIMEOUT;
            assert!(worktree_processes(&root, &rows, deadline)
                .unwrap()
                .contains(&std::process::id()));
            let _ = output_files(std::process::id(), deadline);
            assert_eq!(
                build_slot_depth(scratch.path(), deadline),
                Some(BuildSlotDepth {
                    holders: 0,
                    waiters: 0
                })
            );
            assert_eq!(
                crate::bounded_process::lsof_probe_count() - before,
                0,
                "cwd/stdout/slot probes must spawn zero lsof per tick"
            );
        }
    }
    use prefrontal_core::manager::canonical::ToolCallState;
    use serde_json::json;

    fn assistant(parts: Vec<CanonicalPart>, created_at: i64, seq: &str) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts,
            created_at,
            completed_at: None,
            seq: Some(seq.into()),
            is_compaction: false,
            error: None,
        }
    }

    fn call(
        name: &str,
        state: Option<ToolCallState>,
        id: Option<&str>,
        at: Option<i64>,
    ) -> CanonicalPart {
        CanonicalPart::ToolCall {
            name: name.into(),
            in_flight: None,
            input: json!({ "command": "bun test packages/x -t provider-proven", "timeout": 5 }),
            state,
            call_id: id.map(str::to_string),
            started_at: at,
        }
    }

    #[test]
    fn fallback_tool_mid_preserves_sighting_and_notice_after_ordinal_shift() {
        let mut message = assistant(vec![call("bash", None, None, None)], 1_000, "0");
        message.message_id = Some("stable-call-message".into());
        let first = in_flight_tool(&[message.clone()]).unwrap();
        assert_eq!(first.key, "stable-call-message#0");
        let mut state = StallWatchState {
            first_sighting: Some(ToolSighting {
                key: "0#0".into(),
                at: 1_500,
            }),
            ..Default::default()
        };
        record_notices(
            &mut state.notices,
            "task",
            Some("0#0"),
            &[StallKind::ToolCall],
            2_000,
        );
        state.rekey_legacy("task", &[message.clone()]);
        let stored = write_stall_watch_state(None, &state);
        let state = stall_watch_state(Some(&stored));
        message.seq = Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            1,
        ));
        let second = in_flight_tool(&[message]).unwrap();
        assert_eq!(first.key, second.key);
        let sighting = StallWatchdogRuntime::default().sighting(
            "task",
            &second.key,
            state.first_sighting.as_ref(),
            3_000,
        );
        assert_eq!(sighting.at, 1_500);
        assert!(due_notice_kinds(
            &state.notices,
            "task",
            Some(&second.key),
            &[StallKind::ToolCall],
            3_000,
            StallWatchdogConfig::default().renotify_ms
        )
        .is_empty());
    }

    fn broca_rollover_transcript() -> Vec<CanonicalMessage> {
        let fixture: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/fixtures/stall-watchdog/broca-ordinal-rollover.json"
        )))
        .unwrap();
        let mut messages =
            crate::llm_runner_consumer::snapshot_from_inline_fixture(fixture["response"].clone())
                .unwrap()
                .messages;
        // The live reply has no timestamps. Pin the fallback read time to one millisecond,
        // rather than depending on the test machine mapping every block within that tick.
        for message in &mut messages {
            message.created_at = 1_791_114_280_512;
        }
        messages
    }

    #[test]
    fn broca_live_read_result_closes_call_across_99_to_100() {
        let messages = broca_rollover_transcript();
        assert_eq!(messages[0].seq, Some(99.to_string().into()));
        assert_eq!(messages[1].seq, Some(100.to_string().into()));
        assert_eq!(in_flight_tool(&messages[..2]), None);
        assert_eq!(in_flight_tool(&messages), None);
    }

    #[test]
    fn broca_live_later_call_closes_orphan_without_result() {
        let messages = broca_rollover_transcript();
        // Deliberately drop the read's result at ordinal 100. The later read at 182 is
        // enough to retire it; the later bash at 186 must then retire that read too.
        for latest in [2, 4, 6] {
            let open = in_flight_tool(&[messages[0].clone(), messages[latest].clone()])
                .expect("the newer call, not the orphaned read, remains open");
            let CanonicalPart::ToolCall { call_id, .. } = &messages[latest].parts[0] else {
                panic!("fixture must contain a tool call");
            };
            assert_eq!(Some(open.key), *call_id);
        }
    }

    #[test]
    fn later_step_closes_every_older_open_call_on_each_substrate() {
        for (old_seq, new_seq) in [("99", "100"), ("999", "1000"), ("msg_1", "msg_2")] {
            let old = assistant(
                vec![call(
                    "read",
                    Some(ToolCallState::Running),
                    Some("old"),
                    Some(1),
                )],
                1,
                old_seq,
            );
            let step = assistant(
                vec![CanonicalPart::Text {
                    text: "next step".into(),
                }],
                1,
                new_seq,
            );
            assert_eq!(in_flight_tool(&[old, step]), None, "{old_seq} -> {new_seq}");
        }
    }

    #[test]
    fn results_close_explicitly_running_calls_on_each_substrate() {
        for (old_seq, new_seq) in [("99", "100"), ("999", "1000"), ("msg_1", "msg_2")] {
            for state in [ToolCallState::Pending, ToolCallState::Running] {
                let old = assistant(
                    vec![call("read", Some(state), Some("old"), Some(1))],
                    1,
                    old_seq,
                );
                let result = CanonicalPart::ToolResult {
                    call_id: None,
                    content: json!("ok"),
                    is_error: false,
                };
                let mut answered = assistant(vec![result.clone()], 1, new_seq);
                answered.role = "tool".into();
                assert_eq!(
                    in_flight_tool(&[old.clone(), answered]),
                    None,
                    "{state:?}: {old_seq} -> {new_seq}"
                );
                let mut same_message = old;
                same_message.parts.push(result);
                assert_eq!(in_flight_tool(&[same_message]), None);
            }
        }
    }

    #[test]
    fn broca_live_call_without_result_or_later_activity_still_trips_watchdog() {
        let messages = broca_rollover_transcript();
        let tool = in_flight_tool(&messages[..1]).expect("unanswered read is still running");
        assert_eq!(tool.key, "call_Example00000000000000002");
        assert_eq!(tool.started_at, None, "read time is not execution time");
        let runtime = StallWatchdogRuntime::default();
        let first = runtime.sighting("bg", &tool.key, None, 1_000);
        let now = 1_000 + StallWatchdogConfig::default().tool_call_ms;
        assert_eq!(runtime.sighting("bg", &tool.key, None, now), first);
        assert_eq!(
            tripped_kinds(&StallWatchdogConfig::default(), now, Some(first.at), None),
            vec![StallKind::ToolCall]
        );
    }

    #[test]
    fn broca_running_bash_is_visible_without_part_state() {
        // The synthetic fixture has three consecutive messages, including an unfinished
        // tool call whose part has no explicit state.
        let page = crate::llm_runner_consumer::read_page_from_wire_value(
            serde_json::from_str(include_str!("../../../prefrontal-core-module/src/worker_liveness/fixtures/broca-running-bash-synthetic.json")).unwrap(),
        )
        .unwrap();
        let messages = crate::llm_runner_consumer::read_snapshot_from_page(page).messages;
        let tool = in_flight_tool(&messages).expect("the unfinished bash call");
        assert_eq!(tool.key, "call_00000000000000000000000000000001");
        assert_eq!(tool.name, "bash");
        assert_eq!(tool.started_at, Some(1800000010000));
        assert!(tool
            .command
            .as_deref()
            .unwrap()
            .starts_with("cargo check --locked"));
    }

    fn parallel_tools_sample() -> Vec<CanonicalMessage> {
        // Adjacent messages carry parallel tool calls and their result order.
        let page = crate::llm_runner_consumer::read_page_from_wire_value(
            serde_json::from_str(include_str!("../../../prefrontal-core-module/src/worker_liveness/fixtures/broca-parallel-tools-synthetic.json")).unwrap(),
        )
        .unwrap();
        crate::llm_runner_consumer::read_snapshot_from_page(page).messages
    }

    #[test]
    fn broca_parallel_calls_use_the_oldest_unfinished_start() {
        let mut messages = parallel_tools_sample();
        let tool = in_flight_tool(&messages).unwrap();
        assert_eq!(
            tool.key, "toolu_Example00000000000000001",
            "equal batch starts retain call order"
        );
        assert_eq!(tool.started_at, Some(1800000003100));
        // Reverse the starts to ensure selection is by age, not simply first part.
        if let CanonicalPart::ToolCall { started_at, .. } = &mut messages[2].parts[0] {
            *started_at = Some(1800000003200);
        }
        assert_eq!(
            in_flight_tool(&messages).unwrap().key,
            "toolu_Example00000000000000002"
        );
    }

    #[test]
    fn only_positive_marks_exclude_other_calls_from_watchdog_selection() {
        let cases = [
            ([Some(false), Some(true)], Some("second")),
            ([None, Some(true)], Some("second")),
            ([Some(false), Some(false)], Some("first")),
            ([Some(false), None], Some("first")),
            ([None, None], Some("first")),
        ];
        for (marks, expected) in cases {
            let parts = ["first", "second"]
                .into_iter()
                .zip(marks)
                .map(|(id, in_flight)| CanonicalPart::ToolCall {
                    name: id.into(),
                    input: json!({}),
                    state: None,
                    in_flight,
                    call_id: Some(id.into()),
                    started_at: Some(10),
                })
                .collect();
            let mut messages = parallel_tools_sample();
            messages[2].parts = parts;
            for find_tool in [in_flight_tool, visible_in_flight_tool] {
                let actual = find_tool(&messages).map(|tool| tool.key);
                assert_eq!(actual.as_deref(), expected, "{marks:?}");
            }
        }
    }

    #[test]
    fn broca_parallel_results_close_only_the_call_they_answer() {
        let mut messages = parallel_tools_sample();
        messages.truncate(2);
        assert!(
            in_flight_tool(&messages).is_none(),
            "both results close their own calls"
        );
        let bash_result = messages[1].parts.pop().unwrap();
        let tool = in_flight_tool(&messages).expect("the edit result cannot close bash");
        assert_eq!(tool.key, "toolu_Example00000000000000003");
        messages[1].parts = vec![bash_result];
        let tool = in_flight_tool(&messages).expect("the bash result cannot close edit");
        assert_eq!(tool.key, "toolu_Example00000000000000004");
    }

    #[test]
    fn in_flight_tool_reads_the_running_call_and_its_start() {
        let messages = vec![assistant(
            vec![call(
                "bash",
                Some(ToolCallState::Running),
                Some("call_1"),
                Some(1_000),
            )],
            900,
            "m1",
        )];
        let tool = in_flight_tool(&messages).expect("a running call is in flight");
        assert_eq!(tool.key, "call_1");
        assert_eq!(tool.name, "bash");
        assert_eq!(tool.started_at, Some(1_000));
        assert_eq!(
            tool.arguments.as_deref(),
            Some("bun test packages/x -t provider-proven")
        );
    }

    #[test]
    fn executing_call_owns_the_clock_before_an_empty_proposal() {
        let mut messages: Vec<CanonicalMessage> = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/fixtures/stall-watchdog/pending-empty-and-running.json"
        )))
        .unwrap();
        let running = in_flight_tool(&messages).unwrap();
        assert_eq!(running.name, "bash");
        assert!(!running.pending_empty_input);
        if let CanonicalPart::ToolCall { input, .. } = &mut messages[0].parts[0] {
            *input = json!({});
        }
        assert!(
            !in_flight_tool(&messages).unwrap().pending_empty_input,
            "a running call is not a pending argument stream, even with empty input"
        );
        if let CanonicalPart::ToolCall { state, input, .. } = &mut messages[0].parts[0] {
            *state = Some(ToolCallState::Pending);
            *input = json!({"path":"src/lib.rs", "oldString":"old", "newString":"new"});
        }
        assert!(
            !in_flight_tool(&messages).unwrap().pending_empty_input,
            "pending with real input is not an empty proposal"
        );
    }

    #[test]
    fn an_opencode_page_running_call_decodes_with_its_id_start_and_command() {
        // The shape the OpenCode adapter emits for a running `bash` part (canonical-adapter.ts).
        let page = json!([{
            "role": "assistant",
            "createdAt": 900,
            "isCompaction": false,
            "seq": "msg_1",
            "parts": [{
                "kind": "tool_call",
                "name": "bash",
                "state": "running",
                "call_id": "toolu_1",
                "started_at": 1_234,
                "input": { "command": "bun test -t provider-proven", "timeout": 600 }
            }]
        }]);
        let messages: Vec<CanonicalMessage> = serde_json::from_value(page).unwrap();
        let tool = in_flight_tool(&messages).unwrap();
        assert_eq!(tool.key, "toolu_1");
        assert_eq!(tool.started_at, Some(1_234));
        assert_eq!(tool.command.as_deref(), Some("bun test -t provider-proven"));
        // An adapter that predates the fields still decodes; the call is then timed from the
        // watchdog's first sighting.
        let old: Vec<CanonicalMessage> = serde_json::from_value(json!([{
            "role": "assistant", "createdAt": 900, "isCompaction": false, "seq": "msg_1",
            "parts": [{ "kind": "tool_call", "name": "bash", "state": "running" }]
        }]))
        .unwrap();
        assert_eq!(in_flight_tool(&old).map(|tool| tool.started_at), Some(None));
    }

    #[test]
    fn finished_calls_waiting_tools_and_answered_stateless_calls_are_not_in_flight() {
        let done = vec![assistant(
            vec![call(
                "bash",
                Some(ToolCallState::Completed),
                Some("c"),
                Some(1),
            )],
            1,
            "m1",
        )];
        assert_eq!(in_flight_tool(&done), None);
        let notify = vec![assistant(
            vec![call(
                "notify",
                Some(ToolCallState::Running),
                Some("notice"),
                Some(1),
            )],
            1,
            "m1",
        )];
        assert_eq!(in_flight_tool(&notify), None);
        assert_eq!(visible_in_flight_tool(&notify), None);
        let asking = vec![assistant(
            vec![call(
                "ask",
                Some(ToolCallState::Running),
                Some("c"),
                Some(1),
            )],
            1,
            "m1",
        )];
        assert_eq!(
            in_flight_tool(&asking),
            None,
            "an ask waits on the parent by design"
        );
        let answered = vec![
            assistant(vec![call("read", None, Some("c"), None)], 1, "m1"),
            CanonicalMessage {
                notice: false,
                message_id: None,
                role: "tool".into(),
                parts: vec![CanonicalPart::ToolResult {
                    call_id: None,
                    content: json!("ok"),
                    is_error: false,
                }],
                created_at: 2,
                completed_at: None,
                seq: Some("m2".into()),
                is_compaction: false,
                error: None,
            },
        ];
        assert_eq!(in_flight_tool(&answered), None);
        let open = vec![assistant(vec![call("read", None, None, None)], 1, "m1")];
        assert_eq!(
            in_flight_tool(&open).map(|tool| tool.key),
            Some("m1#0".to_string()),
            "a stateless call without a result is in flight, keyed by message and position"
        );
    }

    #[test]
    fn thresholds_trip_at_exactly_the_configured_age() {
        let config = StallWatchdogConfig::default();
        let now = 10 * 3_600_000;
        assert!(tripped_kinds(&config, now, Some(now - config.tool_call_ms + 1), None).is_empty());
        assert_eq!(
            tripped_kinds(&config, now, Some(now - config.tool_call_ms), None),
            vec![StallKind::ToolCall]
        );
        assert!(
            tripped_kinds(&config, now, None, Some(now - config.no_progress_ms + 1)).is_empty()
        );
        assert_eq!(
            tripped_kinds(&config, now, None, Some(now - config.no_progress_ms)),
            vec![StallKind::NoProgress]
        );
    }

    #[test]
    fn config_overlays_global_then_project_and_ignores_bad_values() {
        let config = StallWatchdogConfig::default()
            .overlay(
                &json!({"workers": {"stall": {"tool_call_minutes": 45, "renotify_minutes": 0}}}),
                "global",
            )
            .overlay(
                &json!({"workers": {"stall": {"no_progress_minutes": 90}}}),
                "project",
            );
        assert_eq!(config.tool_call_ms, 45 * 60_000);
        assert_eq!(config.no_progress_ms, 90 * 60_000);
        assert_eq!(
            config.renotify_ms,
            StallWatchdogConfig::default().renotify_ms,
            "zero is refused and the default kept"
        );
    }

    #[test]
    fn notices_are_once_per_key_and_repeat_only_after_the_renotify_window() {
        let mut notices = Vec::new();
        let kinds = [StallKind::ToolCall, StallKind::NoProgress];
        let due = due_notice_kinds(&notices, "bg_1", Some("call_1"), &kinds, 0, 100);
        assert_eq!(due, kinds.to_vec());
        assert_eq!(
            notice_effect_id(&notices, "bg_1", Some("call_1"), &due),
            "worker-stall-bg_1-call_1:tool_call.1+-:no_progress.1"
        );
        record_notices(&mut notices, "bg_1", Some("call_1"), &due, 0);
        assert!(due_notice_kinds(&notices, "bg_1", Some("call_1"), &kinds, 99, 100).is_empty());
        // A new call is a new tool-call key; the task-wide no-progress notice is not repeated.
        assert_eq!(
            due_notice_kinds(&notices, "bg_1", Some("call_2"), &kinds, 99, 100),
            vec![StallKind::ToolCall]
        );
        assert_eq!(
            due_notice_kinds(&notices, "bg_1", Some("call_1"), &kinds, 100, 100),
            kinds.to_vec()
        );
        assert_eq!(
            notice_effect_id(&notices, "bg_1", Some("call_1"), &[StallKind::ToolCall]),
            "worker-stall-bg_1-call_1:tool_call.2"
        );
    }

    #[test]
    fn ps_rows_and_elapsed_times_parse() {
        assert_eq!(parse_etime("05:07"), Some((5 * 60 + 7) * 1000));
        assert_eq!(parse_etime("01:11:00"), Some(71 * 60 * 1000));
        assert_eq!(parse_etime("2-00:00:01"), Some((48 * 3600 + 1) * 1000));
        assert_eq!(parse_etime("x"), None);
        let rows = parse_ps("  10     1  0.0 01:11:00 /bin/zsh -c bun test -t provider-proven\n  11    10 95.3 01:10:59 bun test -t provider-proven\n");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].pid, 11);
        assert_eq!(rows[1].ppid, 10);
        assert!((rows[1].cpu_percent - 95.3).abs() < 1e-9);
        assert_eq!(rows[0].command, "/bin/zsh -c bun test -t provider-proven");
    }

    fn row(pid: u32, ppid: u32, cpu: f64, minutes: i64, command: &str) -> ProcessRow {
        ProcessRow {
            pid,
            ppid,
            cpu_percent: cpu,
            elapsed_ms: minutes * 60_000,
            command: command.into(),
        }
    }

    fn tool(command: &str, started_at: Option<i64>) -> InFlightTool {
        InFlightTool {
            key: "call".into(),
            name: "bash".into(),
            started_at,
            arguments: Some(command.into()),
            command: Some(command.into()),
            pending_empty_input: false,
        }
    }

    #[test]
    fn the_newest_process_under_the_call_command_in_the_worktree_is_reported() {
        let now = 1_000 * 60_000;
        let rows = vec![
            row(1, 0, 0.0, 999, "launchd"),
            row(
                10,
                1,
                0.1,
                71,
                "/bin/zsh -c bun test packages/x -t provider-proven",
            ),
            row(11, 10, 95.0, 71, "bun test packages/x -t provider-proven"),
            // The same command in another worktree, started hours earlier.
            row(
                20,
                1,
                0.0,
                300,
                "/bin/zsh -c bun test packages/x -t provider-proven",
            ),
            row(21, 20, 3.0, 300, "bun test packages/x -t provider-proven"),
        ];
        let cwd_pids = [10, 11].into_iter().collect();
        let selection = select_tool_process(
            &rows,
            &tool(
                "bun test packages/x -t provider-proven",
                Some(now - 71 * 60_000),
            ),
            now,
            999_999,
            Some(&cwd_pids),
        )
        .expect("the call's process tree is found");
        assert_eq!(
            selection.root_pid, 10,
            "only the call's worktree owns this tree"
        );
        assert_eq!(selection.busiest.pid, 11);
        assert!(!selection.busiest_has_children);
        assert!(!selection.slot_launcher_waiting);
    }

    #[test]
    fn a_compile_queued_for_a_slot_is_recognised() {
        let now = 1_000 * 60_000;
        let rows = vec![
            row(
                10,
                1,
                0.0,
                40,
                "/bin/zsh -c cargo test -p prefrontal-core-module",
            ),
            row(11, 10, 0.0, 40, "cargo test -p prefrontal-core-module"),
            row(
                12,
                11,
                0.0,
                39,
                "/Users/example/build-slots/prefrontal-build-slot rustc --crate-name x --emit=link",
            ),
        ];
        let cwd_pids = [10, 11, 12].into_iter().collect();
        let selection = select_tool_process(
            &rows,
            &tool(
                "cargo test -p prefrontal-core-module",
                Some(now - 40 * 60_000),
            ),
            now,
            1,
            Some(&cwd_pids),
        )
        .unwrap();
        assert!(selection.slot_launcher_waiting);
    }

    #[test]
    fn a_new_cargo_call_is_attributed_instead_of_old_worktree_helpers() {
        let now = 1_000 * 60_000;
        let call = tool("cargo test -p plexus-core", Some(now - 60 * 60_000));
        let rows = vec![
            row(2, 1, 0.0, 220, "rust-analyzer"),
            row(10, 2, 0.0, 220, "rust-analyzer-proc-macro-srv"),
            row(20, 1, 95.0, 120, "cargo test -p plexus-core"),
            row(30, 1, 0.0, 55, "cargo test -p plexus-core"),
            // A newer cwd match is not preferred over the call's command.
            row(40, 1, 0.0, 1, "sleep 120"),
        ];
        let cwd_pids = [10, 20, 30, 40].into_iter().collect();
        let selection = select_tool_process(&rows, &call, now, 99, Some(&cwd_pids)).unwrap();
        assert_eq!(
            selection.busiest.pid, 30,
            "attribute the new cargo, not an old helper"
        );

        // Once the new command is gone, neither the old command nor the language server
        // can stand in for it. This also exercises the start-time fence independently of
        // command preference and the language-server exclusion.
        let remaining: Vec<_> = rows
            .into_iter()
            .filter(|row| row.pid != 30 && row.pid != 40)
            .collect();
        assert_eq!(
            select_tool_process(&remaining, &call, now, 99, Some(&cwd_pids)),
            None,
            "a command that predates the call is not its process"
        );
    }

    #[test]
    fn only_an_old_proc_macro_server_means_unknown_process_and_no_kill_pid() {
        let now = 1_000 * 60_000;
        let rows = vec![
            row(2, 1, 0.0, 220, "rust-analyzer"),
            row(10, 2, 0.0, 220, "rust-analyzer-proc-macro-srv"),
        ];
        let call = tool("cargo test -p plexus-core", Some(now - 60 * 60_000));
        let cwd_pids = [10].into_iter().collect();
        let selection = select_tool_process(&rows, &call, now, 99, Some(&cwd_pids));
        let evidence = StallEvidence {
            tool_name: Some(call.name),
            tool_arguments: call.arguments,
            tool_started_at: call.started_at,
            process: selection.map(|selection| ProcessEvidence {
                pid: selection.busiest.pid,
                command: selection.busiest.command,
                cpu_percent: selection.busiest.cpu_percent,
                elapsed_ms: selection.busiest.elapsed_ms,
                has_children: selection.busiest_has_children,
                output_written_at: None,
                waiting_for_compile_slot: selection.slot_launcher_waiting,
                build_slots: None,
            }),
            ..Default::default()
        };
        let notice = stall_notice_text(
            None,
            "bg_unknown",
            &[StallKind::ToolCall],
            &evidence,
            &StallWatchdogConfig::default(),
            now,
        );
        assert!(
            notice.contains("the process running it could not be identified"),
            "{notice}"
        );
        assert!(notice.contains("work(action=\"prompt\""), "{notice}");
        assert!(notice.contains("work(action=\"cancel\""), "{notice}");
        assert!(!notice.contains("kill pid"), "{notice}");
        assert!(!notice.contains("find and kill"), "{notice}");
        assert!(!notice.contains("pid 10"), "{notice}");
    }

    #[test]
    fn new_helpers_are_disqualified_by_language_server_or_editor_ancestry() {
        let now = 1_000 * 60_000;
        let call = tool("cargo test", Some(now - 60 * 60_000));
        for owner in [
            "rust-analyzer",
            "node /typescript/lib/tsserver.js",
            "/usr/bin/clangd",
            "/usr/bin/zed",
        ] {
            let rows = vec![
                row(2, 1, 0.0, 220, owner),
                row(10, 2, 0.0, 55, "generic-helper"),
                row(11, 10, 99.0, 54, "cargo test"),
            ];
            let cwd_pids = [10, 11].into_iter().collect();
            assert_eq!(
                select_tool_process(&rows, &call, now, 99, Some(&cwd_pids)),
                None,
                "{owner}"
            );
        }
    }

    #[test]
    fn attribution_requires_a_call_start_and_worktree_ownership() {
        let now = 1_000 * 60_000;
        let rows = vec![row(10, 1, 95.0, 40, "cargo test")];
        let cwd_pids = [10].into_iter().collect();
        assert_eq!(
            select_tool_process(&rows, &tool("cargo test", None), now, 99, Some(&cwd_pids)),
            None
        );
        let call = tool("cargo test", Some(now - 40 * 60_000));
        assert_eq!(select_tool_process(&rows, &call, now, 99, None), None);
        assert_eq!(
            select_tool_process(&rows, &call, now, 99, Some(&Default::default())),
            None
        );
    }

    #[test]
    fn command_descendants_can_leave_the_worktree_and_the_newest_one_wins() {
        let now = 1_000 * 60_000;
        let rows = vec![
            row(10, 1, 0.0, 40, "cargo test"),
            row(11, 10, 99.0, 39, "test-binary"),
            row(12, 10, 0.0, 1, "test-binary"),
        ];
        let cwd_pids = [10].into_iter().collect();
        let selection = select_tool_process(
            &rows,
            &tool("cargo test", Some(now - 40 * 60_000)),
            now,
            99,
            Some(&cwd_pids),
        )
        .unwrap();
        assert_eq!(selection.busiest.pid, 12);
    }

    #[test]
    fn an_unknown_command_uses_only_new_owned_processes_not_old_leaves() {
        let now = 1_000 * 60_000;
        let mut call = tool("", Some(now - 40 * 60_000));
        call.command = None;
        let rows = vec![
            row(10, 1, 0.0, 39, "test-binary"),
            row(20, 1, 99.0, 120, "old-helper"),
        ];
        let cwd_pids = [10, 20].into_iter().collect();
        assert_eq!(
            select_tool_process(&rows, &call, now, 99, Some(&cwd_pids))
                .unwrap()
                .busiest
                .pid,
            10
        );
        assert_eq!(
            select_tool_process(&rows[1..], &call, now, 99, Some(&cwd_pids)),
            None
        );
    }

    #[test]
    fn process_start_tolerance_is_small_and_observer_ancestors_are_excluded() {
        let now = 1_000 * 60_000;
        let call = tool("cargo test", Some(now - 40 * 60_000));
        let mut rows = vec![row(10, 1, 0.0, 40, "cargo test")];
        let cwd_pids = [10].into_iter().collect();
        rows[0].elapsed_ms += PROCESS_START_TOLERANCE_MS;
        assert!(select_tool_process(&rows, &call, now, 99, Some(&cwd_pids)).is_some());
        rows[0].elapsed_ms += 1;
        assert!(select_tool_process(&rows, &call, now, 99, Some(&cwd_pids)).is_none());
        rows[0].elapsed_ms -= 1;
        rows.push(row(99, 10, 0.0, 0, prefrontal_core::MODULE_ID));
        assert!(select_tool_process(&rows, &call, now, 99, Some(&cwd_pids)).is_none());
    }

    #[test]
    fn a_short_or_missing_command_never_guesses_a_process() {
        let rows = vec![row(10, 1, 50.0, 40, "/bin/sh -c ls")];
        assert_eq!(
            select_tool_process(&rows, &tool("ls", None), 0, 1, None),
            None
        );
        let mut nameless = tool("ls", None);
        nameless.command = None;
        assert_eq!(select_tool_process(&rows, &nameless, 0, 1, None), None);
    }

    // Only Linux and macOS can attribute a real descendant by its cwd.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn worktree_cwd_finds_a_real_payload_wrapper_and_its_deepest_child() {
        use std::io::BufRead;
        use std::process::Stdio;
        struct Fixture {
            wrapper: std::process::Child,
            child_pid: u32,
        }
        impl Drop for Fixture {
            fn drop(&mut self) {
                unsafe {
                    libc::kill(self.child_pid as i32, libc::SIGKILL);
                }
                let _ = self.wrapper.kill();
                let _ = self.wrapper.wait();
            }
        }
        let scratch = prefrontal_test_support::ScratchDir::new("stall-watch-cwd");
        let inside = scratch.path().join("nested");
        std::fs::create_dir(&inside).unwrap();
        let mut wrapper = crate::shell_command::test_sh("/bin/sh",
                "/bin/sh -c 'cd \"$1\" || exit 1; echo child-ready; exec sleep 120' aft-payload-child \"$1\" & child=$!; printf '%s\\n' \"$child\"; wait \"$child\"",
            )
            .arg("aft-payload-wrapper")
            .arg(&inside)
            .current_dir(scratch.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut child_pid = None;
        let mut child_ready = false;
        for line in std::io::BufReader::new(wrapper.stdout.take().unwrap()).lines() {
            let line = line.unwrap();
            if line == "child-ready" {
                child_ready = true;
            } else if child_pid.is_none() {
                child_pid = Some(line.trim().parse().unwrap());
            }
            if child_pid.is_some() && child_ready {
                break;
            }
        }
        let fixture = Fixture {
            wrapper,
            child_pid: child_pid.expect("wrapper did not report the child pid"),
        };
        assert!(
            child_ready,
            "child exited before reporting its cwd readiness"
        );
        // The child prints its readiness before `exec sleep 120`, so a probe in that gap
        // can see the old shell, or on Linux a bracketed `[sleep]` whose command line is
        // not readable yet. Probe until the exec is visible; any other answer is final.
        let exec_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let (now, process) = loop {
            let now = chrono::Utc::now().timestamp_millis();
            let probe = SystemStallProbe::default().process(
                &tool("a command hidden inside a payload file", Some(now)),
                Some(scratch.path()),
                now,
                std::time::Instant::now() + PROCESS_PROBE_TIMEOUT,
            );
            let ProcessProbe::Found(process) = probe else {
                panic!("cwd probe did not find the child: {probe:?}");
            };
            if process.command.contains("sleep 120")
                || process.pid != fixture.child_pid
                || std::time::Instant::now() >= exec_deadline
            {
                break (now, process);
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        assert_eq!(
            process.pid, fixture.child_pid,
            "report the child, not the AFT wrapper"
        );
        assert!(process.command.contains("sleep 120"), "{process:?}");
        assert!(
            process.elapsed_ms >= 0 && process.elapsed_ms < 30_000,
            "{process:?}"
        );
        assert!(!process.waiting_for_compile_slot);
        let text = process_clause(&process, now);
        assert!(
            text.contains(&format!("pid {} running `", fixture.child_pid)),
            "{text}"
        );
        assert!(text.contains("CPU for"), "{text}");
    }

    #[test]
    fn a_slot_waiter_descendant_is_queued_with_lock_directory_depth() {
        let now = 1_000 * 60_000;
        let rows = vec![
            row(10, 1, 90.0, 40, "/bin/sh aft-payload-wrapper /payload"),
            row(11, 10, 0.0, 40, "cargo nextest run"),
            row(
                12,
                11,
                0.0,
                39,
                "/slots/prefrontal-build-slot rustc --emit=link",
            ),
            // A concurrent compiler branch is busier, but does not hide the waiter.
            row(13, 11, 95.0, 39, "rustc --emit=link"),
        ];
        let cwd_pids = [10, 11, 12, 13].into_iter().collect();
        let selection = select_tool_process(
            &rows,
            &tool("hidden payload command", Some(now - 40 * 60_000)),
            now,
            99,
            Some(&cwd_pids),
        )
        .unwrap();
        assert_eq!(selection.busiest.pid, 13);
        let depth = parse_build_slot_locks(
            "p12\nf3\nn/slots/queue.lock\nf4\nn/slots/0.lock\np14\nn/slots/queue.lock\np13\nn/slots/0.lock\nn/slots/0.lock\np15\nn/slots/1.lock\np16\nn/other/queue.lock\nn/slots/limit\nn/slots/prefrontal-build-slot\np17\nn/slots/0.lock",
            Path::new("/slots"),
        ).depth;
        assert_eq!(
            depth,
            BuildSlotDepth {
                waiters: 2,
                holders: 2
            }
        );
        let evidence = StallEvidence {
            tool_name: Some("bash".into()),
            process: Some(ProcessEvidence {
                pid: selection.busiest.pid,
                command: selection.busiest.command,
                cpu_percent: selection.busiest.cpu_percent,
                elapsed_ms: selection.busiest.elapsed_ms,
                has_children: false,
                output_written_at: None,
                waiting_for_compile_slot: selection.slot_launcher_waiting,
                build_slots: Some(BuildSlotObservation {
                    depth: Some(depth),
                    holders: Vec::new(),
                    health: BuildSlotHealth::Progressing,
                    idle_since: None,
                    gap: None,
                }),
            }),
            ..Default::default()
        };
        let notice = stall_notice_text(
            None,
            "bg_queued",
            &[StallKind::ToolCall, StallKind::NoProgress],
            &evidence,
            &StallWatchdogConfig::default(),
            0,
        );
        for expected in [
            "queued for a build slot",
            "queue depth: 2 waiters, 2 slot holders",
            "resumable",
            "do not cancel",
        ] {
            assert!(notice.contains(expected), "missing {expected:?}: {notice}");
        }
        assert!(!notice.contains("looks stalled"), "{notice}");
        assert!(!notice.contains("kill pid"), "{notice}");
        assert!(!notice.contains("work(action=\"cancel\""), "{notice}");
    }

    fn slot_evidence(history: &mut BuildSlotHistory, now: i64, cpu_time_ms: i64) -> StallEvidence {
        let slots = history.observe(
            now,
            BuildSlotDepth {
                waiters: 150,
                holders: 6,
            },
            vec![
                BuildSlotHolder {
                    pid: 901,
                    command: "sccache rustc --emit=link".into(),
                    cpu_time_ms,
                    elapsed_ms: 10 * 60_000 + now,
                },
                BuildSlotHolder {
                    pid: 902,
                    command: "sccache --start-server".into(),
                    cpu_time_ms: 20,
                    elapsed_ms: 10 * 60_000 + now,
                },
            ],
        );
        StallEvidence {
            tool_name: Some("bash".into()),
            process: Some(ProcessEvidence {
                pid: 4242,
                command: "prefrontal-build-slot rustc --emit=link".into(),
                cpu_percent: 0.0,
                elapsed_ms: now,
                has_children: false,
                output_written_at: Some(now),
                waiting_for_compile_slot: true,
                build_slots: Some(slots),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn build_slots_are_queued_only_when_a_holder_cpu_counter_advances() {
        let mut history = BuildSlotHistory::default();
        let first = slot_evidence(&mut history, 0, 100);
        assert_eq!(
            verdict_status(&first, 0),
            VerdictStatus::CheckingBuildSlots,
            "a first sample is not proof of progress"
        );
        let evidence = slot_evidence(&mut history, 60_000, 110);
        assert_eq!(
            verdict_status(&evidence, 60_000),
            VerdictStatus::WaitingForCompileSlot
        );
        let notice = stall_notice_text(
            None,
            "bg_compile",
            &[StallKind::ToolCall],
            &evidence,
            &StallWatchdogConfig::default(),
            60_000,
        );
        assert!(notice.contains("queued for a build slot"), "{notice}");
        assert!(
            notice.contains("slot holders used CPU since the last check"),
            "{notice}"
        );
        assert!(notice.contains("150 waiters, 6 slot holders"), "{notice}");
        assert!(!notice.contains("stalled:"), "{notice}");
    }

    #[test]
    fn build_slots_held_idle_for_five_minutes_are_stalled_and_name_the_holders() {
        let mut history = BuildSlotHistory::default();
        slot_evidence(&mut history, 0, 100);
        let observing = slot_evidence(&mut history, BUILD_SLOT_IDLE_MS - 1, 100);
        assert_eq!(
            verdict_status(&observing, BUILD_SLOT_IDLE_MS - 1),
            VerdictStatus::CheckingBuildSlots
        );
        let evidence = slot_evidence(&mut history, BUILD_SLOT_IDLE_MS, 100);
        assert_eq!(
            verdict_status(&evidence, BUILD_SLOT_IDLE_MS),
            VerdictStatus::BuildSlotsIdle
        );
        let notice = stall_notice_text(
            None,
            "bg_compile",
            &[StallKind::ToolCall],
            &evidence,
            &StallWatchdogConfig::default(),
            BUILD_SLOT_IDLE_MS,
        );
        for expected in [
            "stalled: build slots held by idle processes",
            "holder pid 901 running `sccache rustc --emit=link`",
            "holder pid 902 running `sccache --start-server`",
            "resumable",
            "do not cancel",
        ] {
            assert!(notice.contains(expected), "missing {expected:?}: {notice}");
        }
        assert!(
            !notice.contains("queued for a build slot (not stalled)"),
            "{notice}"
        );
        let resumed = slot_evidence(&mut history, BUILD_SLOT_IDLE_MS + 60_000, 120);
        assert_eq!(
            verdict_status(&resumed, BUILD_SLOT_IDLE_MS + 60_000),
            VerdictStatus::WaitingForCompileSlot
        );
    }

    #[test]
    fn holder_cpu_times_parse_fractional_seconds_and_process_replacement_resets_idle() {
        assert_eq!(
            parse_cpu_times("901 2:03.45\n902 1-01:02:03.04\ninvalid"),
            [(901, 123_450), (902, 90_123_040)].into_iter().collect()
        );
        let mut history = BuildSlotHistory::default();
        slot_evidence(&mut history, 0, 100);
        let observation = history.observe(
            BUILD_SLOT_IDLE_MS,
            BuildSlotDepth {
                waiters: 1,
                holders: 1,
            },
            vec![BuildSlotHolder {
                pid: 903,
                command: "rustc --emit=link".into(),
                cpu_time_ms: 0,
                elapsed_ms: 1,
            }],
        );
        assert_eq!(observation.health, BuildSlotHealth::Observing);
        assert_eq!(observation.idle_since, Some(BUILD_SLOT_IDLE_MS));
    }

    #[test]
    fn a_new_holder_born_since_the_last_sample_can_prove_cpu_progress() {
        let mut history = BuildSlotHistory::default();
        slot_evidence(&mut history, 0, 100);
        let observation = history.observe(
            60_000,
            BuildSlotDepth {
                waiters: 1,
                holders: 1,
            },
            vec![BuildSlotHolder {
                pid: 904,
                command: "rustc --emit=link".into(),
                cpu_time_ms: 10,
                elapsed_ms: 1_000,
            }],
        );
        assert_eq!(observation.health, BuildSlotHealth::Progressing);
    }

    // Only Linux and macOS expose other processes' open lock files to this probe.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn build_slot_depth_reads_real_open_lock_files() {
        use std::io::BufRead;
        use std::process::Stdio;
        struct OpenLock(std::process::Child);
        impl Drop for OpenLock {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let scratch = prefrontal_test_support::ScratchDir::new("stall-watch-slots");
        let root = scratch.path().canonicalize().unwrap();
        for name in ["queue.lock", "0.lock", "1.lock"] {
            std::fs::write(root.join(name), "").unwrap();
        }
        let open = |name: &str| {
            let mut child = crate::shell_command::test_sh(
                "/bin/sh",
                "exec 3< \"$1\"; printf 'ready\\n'; exec sleep 120",
            )
            .arg("lock-fixture")
            .arg(root.join(name))
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
            let mut ready = String::new();
            std::io::BufReader::new(child.stdout.take().unwrap())
                .read_line(&mut ready)
                .unwrap();
            assert_eq!(ready.trim(), "ready");
            OpenLock(child)
        };
        let _waiter = open("queue.lock");
        let _holder = open("0.lock");
        let rows = vec![
            row(_waiter.0.id(), 0, 0.0, 0, BUILD_SLOT_LAUNCHER),
            row(_holder.0.id(), 0, 0.0, 0, BUILD_SLOT_LAUNCHER),
        ];
        assert_eq!(
            build_slot_locks(
                &root,
                Some(&rows),
                std::time::Instant::now() + PROCESS_PROBE_TIMEOUT
            )
            .map(|locks| locks.depth),
            Some(BuildSlotDepth {
                waiters: 1,
                holders: 1
            })
        );
        // 1.lock exists but no process has it open: persistent files are not occupancy.
        assert_eq!(
            build_slot_depth(&root, std::time::Instant::now() + PROCESS_PROBE_TIMEOUT),
            Some(BuildSlotDepth {
                waiters: 1,
                holders: 1
            })
        );
        assert!(
            build_slot_depth(&root, std::time::Instant::now()).is_none(),
            "an expired deadline must not launch lsof"
        );
    }

    #[test]
    fn a_slot_holder_running_rustc_is_not_a_waiter() {
        let now = 1_000 * 60_000;
        let rows = vec![
            row(10, 1, 0.0, 40, "cargo nextest run"),
            row(12, 10, 95.0, 39, "rustc --emit=link"),
        ];
        let cwd_pids = [10, 12].into_iter().collect();
        let selection = select_tool_process(
            &rows,
            &tool("hidden command", Some(now - 40 * 60_000)),
            now,
            99,
            Some(&cwd_pids),
        )
        .unwrap();
        assert!(!selection.slot_launcher_waiting);
        assert_eq!(selection.busiest.pid, 12);
        // With authoritative cwd data, never pick a command in another worktree.
        assert!(select_tool_process(
            &rows,
            &tool("cargo nextest run", Some(now - 40 * 60_000)),
            now,
            99,
            Some(&Default::default())
        )
        .is_none());
    }

    #[test]
    fn recent_worktree_changes_are_progress_even_without_readable_output() {
        let evidence = StallEvidence {
            tool_name: Some("bash".into()),
            last_file_change_at: Some(59_000),
            ..Default::default()
        };
        assert!(still_progressing(&evidence, 60_000));
        let notice = stall_notice_text(
            None,
            "bg_busy",
            &[StallKind::ToolCall],
            &evidence,
            &StallWatchdogConfig::default(),
            60_000,
        );
        assert!(notice.contains("resumable"), "{notice}");
        assert!(!notice.contains("looks stalled"), "{notice}");
        assert!(!notice.contains("find and kill"), "{notice}");
        assert!(!still_progressing(&evidence, 59_000 + OUTPUT_QUIET_MS));
    }

    #[test]
    fn notice_names_the_call_its_process_and_the_options() {
        let now = 1_790_000_000_000;
        let evidence = StallEvidence {
            model_silence: None,
            last_worker_activity_at: None,
            last_stream_activity_at: None,
            session_id: None,
            tool_call_cut_off: false,
            tool_name: Some("bash".into()),
            tool_arguments: Some("bun test -t provider-proven".into()),
            tool_started_at: Some(now - 71 * 60_000),
            tool_start_observed: false,
            process: Some(ProcessEvidence {
                pid: 83924,
                command: "bun test -t provider-proven".into(),
                cpu_percent: 95.2,
                elapsed_ms: 71 * 60_000,
                has_children: false,
                output_written_at: Some(now - 71 * 60_000),
                waiting_for_compile_slot: false,
                build_slots: None,
            }),
            process_probe_unavailable: None,
            worktree_probe_unavailable: None,
            last_commit: Some(CommitStamp {
                at: now - 14 * 3_600_000,
                subject: "mason: wire the thing".into(),
            }),
            last_file_change_at: Some(now - 13 * 3_600_000),
            run_started_at: Some(now - 17 * 3_600_000),
        };
        let text = stall_notice_text(
            Some("wi_1"),
            "bg_1",
            &[StallKind::ToolCall, StallKind::NoProgress],
            &evidence,
            &StallWatchdogConfig::default(),
            now,
        );
        for expected in [
            "Worker wi_1 (bg_1) looks stalled",
            "in `bash` for 71 min running `bun test -t provider-proven`",
            "pid 83924",
            "~95% CPU for 71 min with no child processes",
            "no new output for 71 min",
            "last commit",
            "(14h ago",
            "last file change",
            "kill pid 83924",
            "work(action=\"cancel\", id=\"wi_1\")",
        ] {
            assert!(text.contains(expected), "missing {expected:?} in {text}");
        }
    }
}
