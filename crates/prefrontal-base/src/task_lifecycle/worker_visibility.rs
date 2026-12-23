//! Worker liveness projection for work.show / work.list / work.delegations.
//!
//! A live session prefers the in-memory candidacy clock (newest assistant or tool
//! activity). A session with no candidacy falls back to the task's progress record, then
//! to its launch clock, floored at task creation for an unlaunched execution. The
//! projection never waits on a host round-trip: the separate in-flight tail read is
//! the only one that reads the host transcript.

use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, ToolCallState};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::{json, Value};

pub use crate::work_view_render::annotate_owned_stalls;
use crate::worktree::{
    classify_reclaim_dirty_status, is_mason_worktree_eligible, WorktreeDirtyClassification,
};

pub fn owned_execution_ids(value: &Value) -> Vec<String> {
    fn collect(value: &Value, ids: &mut Vec<String>) {
        match value {
            Value::Array(rows) => {
                for row in rows {
                    collect(row, ids);
                }
            }
            Value::Object(row) => {
                for key in [
                    "backgroundTaskId",
                    "executionId",
                    "id",
                    "requestId",
                    "consultId",
                ] {
                    if let Some(id) = row.get(key).and_then(Value::as_str) {
                        ids.push(id.into());
                    }
                }
                for child in row.values() {
                    collect(child, ids);
                }
            }
            _ => {}
        }
    }
    let mut ids = Vec::new();
    collect(value, &mut ids);
    ids.sort();
    ids.dedup();
    ids
}

/// Default quiet-mason window before a clean worktree is called out as unproductive.
pub const NO_EDITS_SINCE_LAUNCH_AFTER_MS: i64 = 20 * 60_000;

/// Default bound for a launch that never received a session.
pub const UNBOUND_LAUNCH_TIMEOUT_MS: i64 = 5 * 60_000;

/// Wake detail for an unserved launch, naming the timeout that actually elapsed (the module
/// config can change it from the default). Relaunch is safe because no host session exists.
pub fn unbound_launch_wake_detail(timeout_ms: i64) -> String {
    format!(
        "child never started: no executor served the launch within {}; relaunch is safe - no session was created",
        unbound_launch_timeout_label(timeout_ms)
    )
}

/// The timeout as whole minutes (`5m`) when it divides evenly, else whole seconds (`90s`).
/// Seconds round down, so the launch really did go unserved for at least the stated time.
fn unbound_launch_timeout_label(timeout_ms: i64) -> String {
    let seconds = timeout_ms.max(0) / 1_000;
    if seconds > 0 && seconds % 60 == 0 {
        format!("{}m", seconds / 60)
    } else {
        format!("{seconds}s")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLiveness {
    pub runner_wait: Option<String>,
    pub last_activity_ms: i64,
    pub source: &'static str,
    pub last_tool: Option<(String, i64)>,
    /// The tool call the worker is inside right now, as `(name, started_at_ms)`. A running
    /// call keeps refreshing `last_activity_ms` with its own updates, so without the start a
    /// worker stuck in one call for an hour reads as active seconds ago.
    pub running_tool: Option<(String, i64)>,
    pub productivity: Option<&'static str>,
    pub launched_at_ms: i64,
    /// The stall watchdog's finding for a running task: `(status, one-line summary)`. It
    /// distinguishes stalls, live progress, build-slot holder health and cut-off calls.
    pub stall: Option<(&'static str, String)>,
}

/// When a transcript's running tool call started: the start the harness recorded on the part
/// when it has one (see `CanonicalPart::ToolCall::started_at`), else the creation time of the
/// assistant message holding it, the start of the model step that issued the call. That
/// fallback can precede the real start by the time the model spent generating before the
/// call, never follow it.
fn running_tool_call_start(message: &CanonicalMessage, part_started_at: Option<i64>) -> i64 {
    part_started_at.unwrap_or(message.created_at)
}

fn is_running_tool_state(state: Option<ToolCallState>) -> bool {
    matches!(state, Some(ToolCallState::Running | ToolCallState::Pending))
}

/// The current call, shared by work visibility and the watchdog. Newer assistant steps and
/// tool calls supersede an orphaned running part, even without its result. The transcript can
/// lag live events, so a newer candidacy call wins; a newer transcript step closes stale events.
pub fn running_tool(
    candidacy: Option<&SessionCandidacy>,
    transcript: Option<&[CanonicalMessage]>,
) -> Option<crate::worker_liveness::stall_watchdog::InFlightTool> {
    current_tool(candidacy, transcript, false)
        .filter(|tool| !crate::worker_liveness::stall_watchdog::tool_waits_on_parent(&tool.name))
}

pub fn visible_running_tool(
    candidacy: Option<&SessionCandidacy>,
    transcript: Option<&[CanonicalMessage]>,
) -> Option<crate::worker_liveness::stall_watchdog::InFlightTool> {
    current_tool(candidacy, transcript, true)
}

fn current_tool(
    candidacy: Option<&SessionCandidacy>,
    transcript: Option<&[CanonicalMessage]>,
    include_parent_waits: bool,
) -> Option<crate::worker_liveness::stall_watchdog::InFlightTool> {
    use crate::worker_liveness::stall_watchdog::{
        has_marked_in_flight_tool, in_flight_tool, visible_in_flight_tool, InFlightTool,
    };
    let mut transcript_tool = transcript.and_then(if include_parent_waits {
        visible_in_flight_tool
    } else {
        in_flight_tool
    });
    // OpenCode's stream events name part IDs while its transcript names call IDs. Keep
    // the pending/empty evidence across that ID difference, unless a newer concrete-input
    // event proves the session progressed beyond the empty argument placeholder.
    let concrete_input_at = transcript_tool
        .as_ref()
        .filter(|tool| tool.pending_empty_input)
        .and_then(|tool| {
            candidacy
                .and_then(|c| c.repeated_calls.latest())
                .filter(|(name, at_ms)| *name == tool.name && *at_ms > tool.started_at.unwrap_or(0))
                .map(|(_, at_ms)| at_ms)
        });
    if let (Some(tool), Some(at)) = (transcript_tool.as_mut(), concrete_input_at) {
        tool.pending_empty_input = false;
        tool.started_at = Some(at);
        tool.arguments = None;
    }
    let observed = candidacy
        .and_then(|c| c.in_flight_tool.as_ref())
        .filter(|tool| !tool.name.eq_ignore_ascii_case("notify"))
        .filter(|tool| {
            let Some(id) = tool.part_id.as_deref() else {
                return true;
            };
            // A result, terminal state or sibling marked in flight can rule out a stale event.
            !transcript
                .into_iter()
                .flatten()
                .filter(|message| !message.is_compaction)
                .any(|message| {
                    message.parts.iter().any(|part| match part {
                        CanonicalPart::ToolResult {
                            call_id: Some(result),
                            ..
                        } => result == id,
                        CanonicalPart::ToolCall {
                            call_id: Some(call),
                            state,
                            in_flight,
                            ..
                        } => {
                            call == id
                                && (state.is_some_and(|state| state.is_finished())
                                    || (has_marked_in_flight_tool(message)
                                        && *in_flight != Some(true)))
                        }
                        _ => false,
                    })
                })
        });
    let newest_step = transcript
        .into_iter()
        .flatten()
        .filter(|message| !message.is_compaction && message.role == "assistant")
        .flat_map(|message| {
            std::iter::once(message.created_at)
                .chain(message.completed_at.filter(|_| transcript_tool.is_none()))
                .chain(message.parts.iter().filter_map(|part| match part {
                    CanonicalPart::ToolCall { started_at, .. } => *started_at,
                    _ => None,
                }))
        })
        .chain(concrete_input_at)
        .max();
    let observed = observed.filter(|tool| {
        newest_step.is_none_or(|at| {
            at < tool.first_seen_ms || (at == tool.first_seen_ms && transcript_tool.is_some())
        })
    });
    // A generic activity marker cannot close a call that the fresh transcript
    // still shows unfinished. An explicit turn end or non-active status can still close it.
    let observed = observed
        .filter(|tool| tool.active || tool.closed_at_ms.is_some() || transcript_tool.is_none());
    // An event about a sibling in the same batch cannot reset the oldest
    // unfinished call's clock. A genuinely newer assistant step still wins.
    let same_step_parallel = observed.filter(|tool| tool.active)
        .and_then(|tool| tool.part_id.as_deref()).is_some_and(|event_id| {
            transcript_tool.as_ref().is_some_and(|tool| {
                event_id != tool.key && transcript.into_iter().flatten().any(|message| {
                    let contains = |key: &str| message.parts.iter().any(|part| {
                        matches!(part, CanonicalPart::ToolCall { call_id: Some(id), .. } if id == key)
                    });
                    !message.is_compaction && message.role == "assistant"
                        && contains(event_id) && contains(&tool.key)
                })
            })
        });
    if same_step_parallel {
        return transcript_tool;
    }
    let tool = match (transcript_tool, observed) {
        (Some(mut tool), Some(observed))
            if tool.key == observed.part_id.as_deref().unwrap_or("")
                || (tool.name == observed.name && tool.pending_empty_input)
                || (tool.name == observed.name
                    && (observed.part_id.is_none() || tool.key.contains('#'))
                    && tool
                        .started_at
                        .is_none_or(|at| at <= observed.first_seen_ms)) =>
        {
            if !observed.active {
                return None;
            }
            tool.started_at = tool.started_at.or(Some(observed.first_seen_ms));
            Some(tool)
        }
        (_, Some(observed)) => {
            if !observed.active {
                return None;
            }
            Some(InFlightTool {
                key: observed
                    .part_id
                    .clone()
                    .unwrap_or_else(|| format!("{}@{}", observed.name, observed.first_seen_ms)),
                name: observed.name.clone(),
                started_at: Some(observed.first_seen_ms),
                arguments: None,
                command: None,
                pending_empty_input: false,
            })
        }
        (tool, None) => tool,
    };
    tool
}

/// Characters of the newest part shown by `work(show, tail=true)`. Enough to see a sentence of
/// reasoning or a dozen cycles of a looping phrase, small enough to read at a glance.
pub const IN_FLIGHT_TAIL_CHARS: usize = 600;

/// The newest assistant part, projected for `work(show, tail=true)` even while it is still
/// streaming. A reasoning or text part is bounded to its last [`IN_FLIGHT_TAIL_CHARS`]
/// characters with its total length stated, so a reviewer can see a model looping on one phrase
/// without reading the whole part. An assistant message with nothing to show (one aborted before
/// its first part, as happens when a worker is stopped) is skipped, so the tail still shows
/// the worker's last output rather than claiming it never produced any.
pub fn in_flight_tail(messages: &[CanonicalMessage]) -> Option<Value> {
    let (message, part) = messages
        .iter()
        .rev()
        .filter(|message| !message.is_compaction && message.role == "assistant")
        .find_map(|message| {
            message
                .parts
                .iter()
                .rev()
                .find(|part| !matches!(part, CanonicalPart::TurnEnd { .. }))
                .map(|part| (message, part))
        })?;
    let streaming = message.completed_at.is_none()
        && !message
            .parts
            .iter()
            .any(|part| matches!(part, CanonicalPart::TurnEnd { .. }));
    let mut tail = match part {
        CanonicalPart::Reasoning { text } | CanonicalPart::Text { text } => {
            let kind = if matches!(part, CanonicalPart::Reasoning { .. }) {
                "reasoning"
            } else {
                "text"
            };
            let total = text.chars().count();
            let shown = total.min(IN_FLIGHT_TAIL_CHARS);
            let start = text
                .char_indices()
                .nth(total - shown)
                .map_or(text.len(), |(index, _)| index);
            let so_far = if streaming { " so far" } else { "" };
            let header = if shown < total {
                format!(
                    "{kind}, {} chars{so_far}, last {shown}:",
                    group_thousands(total)
                )
            } else {
                format!("{kind}, {} chars{so_far}:", group_thousands(total))
            };
            json!({
                "kind": kind,
                "totalChars": total,
                "shownChars": shown,
                "text": &text[start..],
                "header": header,
            })
        }
        CanonicalPart::ToolCall {
            name,
            state,
            started_at,
            ..
        } => {
            if name.eq_ignore_ascii_case("notify") {
                return None;
            }
            let running = is_running_tool_state(*state);
            let state = state.map_or("unknown", |state| match state {
                ToolCallState::Pending => "pending",
                ToolCallState::Running => "running",
                ToolCallState::Completed => "completed",
                ToolCallState::Error => "error",
            });
            let mut tail = json!({
                "kind": "tool_call",
                "name": name,
                "state": state,
                "header": format!("tool call {name} ({state})"),
            });
            if running {
                tail["startedAtMs"] = json!(running_tool_call_start(message, *started_at));
            }
            tail
        }
        CanonicalPart::ToolResult { is_error, .. } => json!({
            "kind": "tool_result",
            "header": if *is_error { "tool result (error)" } else { "tool result" },
        }),
        CanonicalPart::TurnEnd { .. } => return None,
    };
    tail["streaming"] = json!(streaming);
    tail["messageCreatedAtMs"] = json!(message.created_at);
    Some(tail)
}

fn group_thousands(value: usize) -> String {
    let digits = value.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

pub fn candidacy_last_tool(candidacy: &SessionCandidacy) -> Option<(String, i64)> {
    let (name, _) = candidacy.repeated_calls.latest()?;
    Some((name.to_owned(), candidacy.last_activity_ms))
}

pub fn launched_at_ms(task: &ManagerTaskRecord) -> i64 {
    task.started_at
        .or(task.queued_at)
        .unwrap_or(task.time_created)
}

/// The newest generation time the task's progress record knows. Besides `lastMessageAt`, the
/// stall and revival probes record the newest assistant message they saw; after a task ends its
/// in-memory candidacy is gone, and without these a worker that ran for hours reports its launch
/// time as its last activity, which reads as "never started".
pub fn progress_last_message_at(progress_json: Option<&str>) -> Option<i64> {
    let root = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    progress_last_message_at_from(root.as_ref())
}

fn progress_last_message_at_from(root: Option<&Value>) -> Option<i64> {
    let root = root?;
    [
        root.get("lastMessageAt"),
        root.pointer("/silentStall/lastGeneratedAt"),
        root.pointer("/revivalGenerationCheck/lastGeneratedAt"),
    ]
    .into_iter()
    .flatten()
    .filter_map(Value::as_i64)
    .filter(|at| *at > 0)
    .max()
}

pub fn progress_last_tool(progress_json: Option<&str>) -> Option<(String, i64)> {
    let root = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    progress_last_tool_from(root.as_ref())
}

fn progress_last_tool_from(root: Option<&Value>) -> Option<(String, i64)> {
    let root = root?;
    let name = root
        .get("lastTool")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())?
        .to_string();
    let at = root
        .get("lastToolAt")
        .and_then(Value::as_i64)
        .or_else(|| root.get("lastMessageAt").and_then(Value::as_i64))?;
    Some((name, at))
}

/// Mason-only hint: the worker has been active for `threshold_ms`, its branch has no commit
/// made since the launch, and its worktree has no worker-authored uncommitted change.
///
/// Edits count whichever tool made them. A worker that edits through `bash` and commits
/// leaves a clean tree and no edit-tool call behind; only the commit shows the work, so the
/// commit time is read the way [`worktree_activity`] reads it, the same fact the stall watchdog and
/// `work show`'s worktree line report. Uncommitted edits are read from `git status` content,
/// not file times: a fresh worktree is checked out after the launch clock starts, so every
/// checked-out file is newer than the launch whether the worker touched it or not.
pub fn mason_productivity_hint(
    agent: Option<&str>,
    worktree_json: Option<&str>,
    launched_at_ms: i64,
    now_ms: i64,
    threshold_ms: i64,
) -> Option<&'static str> {
    if !is_mason_worktree_eligible(agent.unwrap_or("")) {
        return None;
    }
    if now_ms.saturating_sub(launched_at_ms) < threshold_ms {
        return None;
    }
    let worktree: crate::worktree::TaskWorktree = serde_json::from_str(worktree_json?).ok()?;
    let _git = crate::git_policy::worker::task_scope(&worktree, &worktree.branch).ok()?;
    let (path, repo_root, base_sha) = (
        worktree.path.as_str(),
        worktree.repo_root.as_str(),
        worktree.base_sha.as_str(),
    );
    // The commit half of `worktree_activity`, without its file-time scan, bounded the same
    // way. A read that times out proves nothing either way and falls through to the status
    // check.
    if last_task_commit(
        std::path::Path::new(path),
        base_sha,
        std::time::Instant::now() + WORKTREE_ACTIVITY_TIMEOUT,
    )
    .ok()
    .flatten()
    .flatten()
    .is_some_and(|(committed_at, _)| committed_at >= launched_at_ms)
    {
        return None;
    }
    match classify_reclaim_dirty_status(path, repo_root) {
        Ok(WorktreeDirtyClassification::Clean | WorktreeDirtyClassification::Droppings) => {
            Some("no_edits_since_launch")
        }
        Ok(WorktreeDirtyClassification::Authored) | Err(_) => None,
    }
}

/// Snapshot liveness for one task, from the live candidacy or else the task's progress record.
/// It never reads the host transcript; the in-flight tail read does that separately.
pub fn liveness_from_parts(
    task: &ManagerTaskRecord,
    candidacy: Option<&SessionCandidacy>,
    now_ms: i64,
    no_edits_after_ms: i64,
) -> WorkerLiveness {
    let progress = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    liveness_from_parts_with_progress(
        task,
        candidacy,
        now_ms,
        no_edits_after_ms,
        progress.as_ref(),
    )
}

pub(crate) fn liveness_from_parts_with_progress(
    task: &ManagerTaskRecord,
    candidacy: Option<&SessionCandidacy>,
    now_ms: i64,
    no_edits_after_ms: i64,
    progress: Option<&Value>,
) -> WorkerLiveness {
    let mut liveness = activity_from_parts(task, candidacy, now_ms, no_edits_after_ms, progress);
    if !matches!(
        task.task_state.as_deref(),
        Some("completed" | "error" | "cancelled")
    ) {
        liveness.runner_wait =
            super::runner_wait::for_task_from(task, progress).map(|wait| wait.label());
        if liveness.runner_wait.is_none() {
            liveness.runner_wait = super::runner_wait::spend_limit_for_task_from(task, progress)
                .map(|_| crate::llm_runner_consumer::SPEND_LIMIT_PAUSE_LABEL.to_owned())
                .or_else(|| super::runner_wait::account_limit_for_task_from(task, progress));
        }
    }
    // A finished task keeps its last watchdog record in its progress, but only a running task
    // can still be stalled.
    if task.task_state.as_deref() == Some("running") {
        liveness.stall =
            crate::worker_liveness::stall_watchdog::stall_line_from_value(progress, now_ms);
    }
    liveness
}

fn activity_from_parts(
    task: &ManagerTaskRecord,
    candidacy: Option<&SessionCandidacy>,
    now_ms: i64,
    no_edits_after_ms: i64,
    progress: Option<&Value>,
) -> WorkerLiveness {
    let launched = launched_at_ms(task);
    let productivity = mason_productivity_hint(
        task.agent.as_deref(),
        task.worktree_json.as_deref(),
        launched,
        now_ms,
        no_edits_after_ms,
    );
    if let Some(candidacy) = candidacy {
        // A candidacy rebuilt after a daemon restart starts at the launch time; the progress
        // record may already know a newer generation.
        let progress_at = progress_last_message_at_from(progress).unwrap_or(0);
        let running = visible_running_tool(Some(candidacy), None)
            .filter(|tool| !tool.pending_empty_input)
            .and_then(|tool| tool.started_at.map(|at| (tool.name, at)));
        return WorkerLiveness {
            runner_wait: None,
            last_activity_ms: candidacy.last_activity_ms.max(progress_at),
            source: "candidacy",
            last_tool: candidacy_last_tool(candidacy),
            running_tool: running,
            productivity,
            launched_at_ms: launched,
            stall: None,
        };
    }
    let progress_at = progress_last_message_at_from(progress);
    // A retry can inherit its predecessor's queue position, not its activity.
    let activity_fallback = if task.started_at.is_none() && task.session_id.is_none() {
        launched.max(task.time_created)
    } else {
        launched
    };
    WorkerLiveness {
        runner_wait: None,
        last_activity_ms: progress_at.unwrap_or(activity_fallback),
        source: "transcript",
        last_tool: progress_last_tool_from(progress),
        running_tool: None,
        productivity,
        launched_at_ms: launched,
        stall: None,
    }
}

pub fn liveness_wire(liveness: &WorkerLiveness) -> Value {
    let mut value = json!({
        "lastActivity": {
            "atMs": liveness.last_activity_ms,
            "source": liveness.source,
        },
        "launchedAtMs": liveness.launched_at_ms,
    });
    if let Some(wait) = &liveness.runner_wait {
        value["runnerWait"] = json!(wait);
        return value;
    }
    if let Some((name, at_ms)) = &liveness.last_tool {
        value["lastToolCall"] = json!({ "name": name, "atMs": at_ms });
    }
    if let Some((name, started_at_ms)) = &liveness.running_tool {
        value["runningToolCall"] = json!({
            "name": name,
            "startedAtMs": started_at_ms,
            "source": liveness.source,
        });
    }
    if let Some(hint) = liveness.productivity {
        value["productivity"] = json!(hint);
    }
    if let Some((status, summary)) = &liveness.stall {
        value["stallWatch"] = json!({ "status": status, "summary": summary });
    }
    value
}

pub fn merge_liveness(target: &mut Value, liveness: &WorkerLiveness) {
    let Some(object) = target.as_object_mut() else {
        return;
    };
    let wire = liveness_wire(liveness);
    let Some(wire) = wire.as_object() else {
        return;
    };
    for (key, value) in wire {
        object.insert(key.clone(), value.clone());
    }
}

/// Path components never read for the newest file change: build output, dependencies, git
/// metadata. A test run rewrites build output without the worker changing anything.
const FILE_CHANGE_SKIPPED_DIRS: [&str; 7] = [
    "target",
    "node_modules",
    ".git",
    "dist",
    "build",
    ".next",
    ".venv",
];

/// The task-context directory the manager writes into every worktree; its files change
/// without the worker doing anything.
const FILE_CHANGE_SKIPPED_PREFIX: &str = ".cortexkit/prefrontal/";

/// When the worker last committed and last changed a file in its worktree. Unlike tool
/// activity, neither moves while a worker sits in one long call that produces nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeActivity {
    /// Committer time of the newest commit on the task branch after its base. `Some(None)`:
    /// the branch has no commit of its own yet. `None`: git could not answer.
    pub last_commit_ms: Option<Option<i64>>,
    /// Subject line of that commit, when there is one.
    pub last_commit_subject: Option<String>,
    /// Newest modification time among tracked and untracked, non-ignored files.
    pub last_file_change_ms: Option<i64>,
}

impl WorktreeActivity {
    /// Additive wire shape: `lastCommitAtMs` is `null` when the branch has no commit of its
    /// own, and absent when unknown; `lastFileChangeAtMs` is absent when unknown.
    pub fn wire(&self) -> Value {
        let mut value = json!({});
        if let Some(commit) = self.last_commit_ms {
            value["lastCommitAtMs"] = json!(commit);
        }
        if let Some(changed) = self.last_file_change_ms {
            value["lastFileChangeAtMs"] = json!(changed);
        }
        value
    }
}

/// Longest one worktree activity read may take: two `git` calls and the file-time scan share
/// this deadline. A read that runs past it is abandoned (its `git` children killed) and
/// reported as timed out, never as "nothing changed".
pub const WORKTREE_ACTIVITY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Most bytes of `git ls-files` output read. Well past the scan limit's worth of paths; a
/// listing cut here still yields the first files, which is all the scan reads.
const LS_FILES_OUTPUT_CAP: usize = 8 * 1024 * 1024;

/// The outcome of a bounded worktree activity read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorktreeActivityRead {
    /// The worktree directory is not on disk.
    Missing,
    Read(WorktreeActivity),
    /// The read did not finish by its deadline.
    TimedOut,
}

/// A read that passed its deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProbeTimedOut;

/// Read [`WorktreeActivity`] for a task worktree within [`WORKTREE_ACTIVITY_TIMEOUT`]. `None`
/// when the directory is gone or the read timed out.
pub fn worktree_activity(path: &str, base_sha: &str) -> Option<WorktreeActivity> {
    match worktree_activity_until(
        path,
        base_sha,
        std::time::Instant::now() + WORKTREE_ACTIVITY_TIMEOUT,
    ) {
        WorktreeActivityRead::Read(activity) => Some(activity),
        WorktreeActivityRead::Missing | WorktreeActivityRead::TimedOut => None,
    }
}

pub(crate) fn recorded_worktree_activity(
    worktree: &crate::worktree::TaskWorktree,
    task: &str,
) -> Option<WorktreeActivity> {
    let git = crate::git_policy::worker::task_scope(worktree, task).ok()?;
    let activity = worktree_activity(&worktree.path, &worktree.base_sha);
    if git.refusal().is_some() {
        None
    } else {
        activity
    }
}

/// The newest commit time on a task branch after its base, the same answer as
/// [`recorded_worktree_activity`]'s `last_commit_ms`, for callers that report
/// nothing else: it runs one `git log` and skips the worktree's file-time scan.
/// `None` when the checkout is gone, Git can't answer in time, or the branch has
/// no commit of its own.
pub(crate) fn recorded_last_task_commit(
    worktree: &crate::worktree::TaskWorktree,
    task: &str,
) -> Option<i64> {
    let git = crate::git_policy::worker::task_scope(worktree, task).ok()?;
    let root = std::path::Path::new(&worktree.path);
    if !root.is_dir() {
        return None;
    }
    #[cfg(test)]
    GIT_READS.with(|reads| reads.set((reads.get().0 + 1, reads.get().1)));
    let commit = last_task_commit(
        root,
        &worktree.base_sha,
        std::time::Instant::now() + WORKTREE_ACTIVITY_TIMEOUT,
    );
    if git.refusal().is_some() {
        return None;
    }
    match commit {
        Ok(Some(Some((at, _subject)))) => Some(at),
        _ => None,
    }
}

#[cfg(test)]
thread_local! {
    /// Commit-only reads and worktree file scans made on this thread.
    static GIT_READS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// `(commit-only reads, worktree file scans)` made on the calling thread, for
/// tests that bound which Git reads a path makes.
#[cfg(test)]
pub(crate) fn git_reads_on_this_thread() -> (usize, usize) {
    GIT_READS.with(std::cell::Cell::get)
}

/// Read [`WorktreeActivity`] for a task worktree, giving up at `deadline`.
pub fn worktree_activity_until(
    path: &str,
    base_sha: &str,
    deadline: std::time::Instant,
) -> WorktreeActivityRead {
    let root = std::path::Path::new(path);
    if !root.is_dir() {
        return WorktreeActivityRead::Missing;
    }
    let (last_commit_ms, last_commit_subject) = match last_task_commit(root, base_sha, deadline) {
        Err(ProbeTimedOut) => return WorktreeActivityRead::TimedOut,
        Ok(Some(Some((at, subject)))) => (Some(Some(at)), Some(subject)),
        Ok(Some(None)) => (Some(None), None),
        Ok(None) => (None, None),
    };
    let last_file_change_ms = match newest_file_change_ms(root, deadline) {
        Err(ProbeTimedOut) => return WorktreeActivityRead::TimedOut,
        Ok(changed) => changed,
    };
    WorktreeActivityRead::Read(WorktreeActivity {
        last_commit_ms,
        last_commit_subject,
        last_file_change_ms,
    })
}

/// Run `git` in `root` until `deadline`, with hooks and the filesystem monitor off and no
/// optional locks, so a read cannot start a hook, a monitor daemon, or contend with the
/// worker's own git. `Ok(None)` when git failed; the child is killed at the deadline.
pub fn bounded_git(
    root: &std::path::Path,
    args: &[&str],
    deadline: std::time::Instant,
    cap: usize,
) -> Result<Option<(Vec<u8>, bool)>, ProbeTimedOut> {
    use crate::bounded_process::{run_bounded, BoundedOutput};
    let Ok(mut command) =
        crate::git_policy::operation_command(root, "git".as_ref(), args[0].as_ref())
    else {
        return Ok(None);
    };
    command.args(args);
    match run_bounded(command, deadline, cap) {
        BoundedOutput::TimedOut => Err(ProbeTimedOut),
        BoundedOutput::Exited {
            stdout,
            truncated: true,
            ..
        } => Ok(Some((stdout, true))),
        BoundedOutput::Exited {
            success: true,
            stdout,
            truncated: false,
        } => Ok(Some((stdout, false))),
        BoundedOutput::Exited { .. } | BoundedOutput::Failed(_) => Ok(None),
    }
}

fn parse_task_commit_output(stdout: &[u8], truncated: bool) -> Option<Option<(i64, String)>> {
    if truncated {
        return None;
    }
    let stdout = String::from_utf8_lossy(stdout);
    let line = stdout.trim_end();
    if line.trim().is_empty() {
        return Some(None);
    }
    let (seconds, subject) = line.split_once('\u{1f}').unwrap_or((line, ""));
    match seconds.trim().parse::<i64>() {
        // Git prints whatever committer time the commit carries; a forged far-future value
        // must saturate rather than overflow (a panic in debug builds, a wrapped negative
        // time in release).
        Ok(seconds) => Some(Some((seconds.saturating_mul(1_000), subject.to_string()))),
        Err(_) => None,
    }
}

/// The newest commit on the task branch after its base, as `(committer ms, subject)`.
/// `Ok(None)`: git could not answer; `Ok(Some(None))`: no commit of the branch's own.
pub fn last_task_commit(
    root: &std::path::Path,
    base_sha: &str,
    deadline: std::time::Instant,
) -> Result<Option<Option<(i64, String)>>, ProbeTimedOut> {
    let base = base_sha.trim();
    if base.is_empty() {
        // Without the base, a commit time could be the base commit's, written by someone else.
        return Ok(None);
    }
    let range = format!("{base}..HEAD");
    let Some((stdout, truncated)) = bounded_git(
        root,
        &["log", "-1", "--format=%ct%x1f%s", &range, "--"],
        deadline,
        64 * 1024,
    )?
    else {
        return Ok(None);
    };
    Ok(parse_task_commit_output(&stdout, truncated))
}

pub fn skipped_for_file_change(relative: &str) -> bool {
    relative.starts_with(FILE_CHANGE_SKIPPED_PREFIX)
        || relative
            .split('/')
            .any(|component| FILE_CHANGE_SKIPPED_DIRS.contains(&component))
}

fn newest_file_change_ms(
    root: &std::path::Path,
    deadline: std::time::Instant,
) -> Result<Option<i64>, ProbeTimedOut> {
    #[cfg(test)]
    GIT_READS.with(|reads| reads.set((reads.get().0, reads.get().1 + 1)));
    let Some((listing, truncated)) = bounded_git(
        root,
        &[
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            // Exclude before git enumerates untracked files, not after it has walked build
            // output. A directory can be traversed when a descendant is unignored.
            "--exclude=target/",
            "--exclude=node_modules/",
            "--exclude=.git/",
            "--exclude=dist/",
            "--exclude=build/",
            "--exclude=.next/",
            "--exclude=.venv/",
            "--exclude=.cortexkit/prefrontal/",
        ],
        deadline,
        LS_FILES_OUTPUT_CAP,
    )?
    else {
        return Ok(None);
    };
    let entries: Vec<&[u8]> = listing
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
        .collect();
    if truncated {
        // A partial listing cannot prove inactivity: an edited file may be beyond the cut.
        return Err(ProbeTimedOut);
    }
    let mut newest: Option<i64> = None;
    for (index, relative) in entries
        .into_iter()
        .map(String::from_utf8_lossy)
        .filter(|relative| !skipped_for_file_change(relative))
        .enumerate()
    {
        if index % 256 == 0 && std::time::Instant::now() >= deadline {
            return Err(ProbeTimedOut);
        }
        // A deleted tracked file is still listed; it has no time to read.
        let Some(at) = std::fs::symlink_metadata(root.join(&*relative))
            .ok()
            .and_then(|metadata| metadata.modified().ok())
            .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|since_epoch| i64::try_from(since_epoch.as_millis()).ok())
        else {
            continue;
        };
        newest = Some(newest.map_or(at, |previous| previous.max(at)));
    }
    Ok(newest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::canonical::ToolCallState;

    #[test]
    fn truncated_task_commit_output_is_unavailable() {
        assert_eq!(
            parse_task_commit_output(b"123\x1fpartial subject", true),
            None
        );
        assert_eq!(
            parse_task_commit_output(b"123\x1fcomplete subject", false),
            Some(Some((123_000, "complete subject".into())))
        );
    }

    #[test]
    fn task_commit_seconds_beyond_the_millisecond_range_saturate() {
        assert_eq!(
            parse_task_commit_output(b"9223372036854775807\x1ffar future", false),
            Some(Some((i64::MAX, "far future".into())))
        );
        assert_eq!(
            parse_task_commit_output(b"-9223372036854775808\x1ffar past", false),
            Some(Some((i64::MIN, "far past".into())))
        );
    }

    fn assistant_tool(name: &str, at: i64) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![CanonicalPart::ToolCall {
                name: name.into(),
                in_flight: None,
                input: json!({}),
                state: Some(ToolCallState::Completed),
                call_id: None,
                started_at: None,
            }],
            created_at: at,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: None,
        }
    }

    #[test]
    fn held_parent_call_is_visible_but_not_a_watchdog_stall() {
        let mut held = tool_message("ask", ToolCallState::Running, 1_000);
        if let CanonicalPart::ToolCall { started_at, .. } = &mut held.parts[0] {
            *started_at = Some(1_000);
        }
        let messages = [held];
        let visible = visible_running_tool(None, Some(&messages)).unwrap();
        assert_eq!(visible.name, "ask");
        assert_eq!(visible.started_at, Some(1_000));
        assert!(running_tool(None, Some(&messages)).is_none());
        assert!(crate::worker_liveness::stall_watchdog::in_flight_tool(&messages).is_none());
    }

    #[test]
    fn a_matching_result_closes_a_live_event_marker_but_an_unrelated_result_does_not() {
        use prefrontal_core::manager::{
            candidacy::apply_event_to_candidacy, canonical::CanonicalEvent,
        };
        let page = crate::llm_runner_consumer::read_page_from_wire_value(
            serde_json::from_str(include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../prefrontal-core-module/src/worker_liveness/fixtures/broca-running-bash-synthetic.json"
            )))
            .unwrap(),
        )
        .unwrap();
        let mut messages = crate::llm_runner_consumer::read_snapshot_from_page(page).messages;
        let mut candidate = SessionCandidacy::new(1800000009000, "broca".into(), None);
        apply_event_to_candidacy(
            &mut candidate,
            &CanonicalEvent::ToolCall {
                session_id: "session".into(),
                name: "bash".into(),
                input: serde_json::json!({"command":"cargo check"}),
                message_id: Some("m00000001.11".into()),
                part_id: Some("call_00000000000000000000000000000001".into()),
            },
            1800000010010,
        );
        let mut result = messages[2].clone();
        result.role = "tool".into();
        result.created_at = 1800000011000;
        result.seq = Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            13,
        ));
        result.parts = vec![CanonicalPart::ToolResult {
            call_id: Some("unrelated".into()),
            content: serde_json::json!("done"),
            is_error: false,
        }];
        messages.push(result);
        assert!(running_tool(Some(&candidate), Some(&messages)).is_some());
        if let CanonicalPart::ToolResult { call_id, .. } = &mut messages[3].parts[0] {
            *call_id = Some("call_00000000000000000000000000000001".into());
        }
        assert!(running_tool(Some(&candidate), Some(&messages)).is_none());
        messages.pop();
        if let CanonicalPart::ToolCall { state, .. } = &mut messages[2].parts[0] {
            *state = Some(ToolCallState::Completed);
        }
        assert!(running_tool(Some(&candidate), Some(&messages)).is_none());
    }

    #[test]
    fn a_live_parallel_sibling_does_not_reset_the_oldest_call_clock() {
        use prefrontal_core::manager::{
            candidacy::apply_event_to_candidacy, canonical::CanonicalEvent,
        };
        let page = crate::llm_runner_consumer::read_page_from_wire_value(
            serde_json::from_str(include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../prefrontal-core-module/src/worker_liveness/fixtures/broca-parallel-tools-synthetic.json"
            )))
            .unwrap(),
        )
        .unwrap();
        let messages = crate::llm_runner_consumer::read_snapshot_from_page(page).messages;
        let mut candidate = SessionCandidacy::new(1800000002900, "broca".into(), None);
        apply_event_to_candidacy(
            &mut candidate,
            &CanonicalEvent::ToolCall {
                session_id: "session".into(),
                name: "bash".into(),
                input: serde_json::json!({"command":"git diff"}),
                message_id: Some("m00000002.21".into()),
                part_id: Some("toolu_Example00000000000000002".into()),
            },
            1800000003110,
        );
        let tool = running_tool(Some(&candidate), Some(&messages)).unwrap();
        assert_eq!(tool.key, "toolu_Example00000000000000001");
        assert_eq!(tool.started_at, Some(1800000003100));
    }

    #[test]
    fn a_false_read_mark_does_not_clear_a_live_marker_on_its_own() {
        use prefrontal_core::manager::{
            candidacy::apply_event_to_candidacy, canonical::CanonicalEvent,
        };
        let mut message = tool_message("read", ToolCallState::Running, 1_000);
        let CanonicalPart::ToolCall {
            call_id, in_flight, ..
        } = &mut message.parts[0]
        else {
            panic!("expected a tool call");
        };
        *call_id = Some("call-1".into());
        *in_flight = Some(false);
        let mut candidate = SessionCandidacy::new(1_000, "broca".into(), None);
        apply_event_to_candidacy(
            &mut candidate,
            &CanonicalEvent::ToolCall {
                session_id: "session".into(),
                name: "read".into(),
                input: json!({"path":"README.md"}),
                message_id: None,
                part_id: Some("call-1".into()),
            },
            1_001,
        );
        assert!(running_tool(Some(&candidate), None).is_some());
        let tool = running_tool(Some(&candidate), Some(std::slice::from_ref(&message))).unwrap();
        assert_eq!(tool.key, "call-1");
        assert_eq!(
            tool.started_at,
            Some(1_001),
            "the live event still supplies the start"
        );

        message.parts.push(CanonicalPart::ToolCall {
            name: "write".into(),
            input: json!({"path":"README.md"}),
            state: None,
            in_flight: Some(true),
            call_id: Some("call-2".into()),
            started_at: Some(1_002),
        });
        let tool = running_tool(Some(&candidate), Some(&[message])).unwrap();
        assert_eq!(tool.key, "call-2");
    }

    #[test]
    fn notify_is_not_in_flight_in_transcripts_or_live_observations() {
        use prefrontal_core::manager::{
            candidacy::apply_event_to_candidacy, canonical::CanonicalEvent,
        };
        let messages = vec![tool_message("notify", ToolCallState::Running, 1_000)];
        let mut candidate = SessionCandidacy::new(1_000, "broca".into(), None);
        apply_event_to_candidacy(
            &mut candidate,
            &CanonicalEvent::ToolCall {
                session_id: "session".into(),
                name: "notify".into(),
                input: json!({"action":"send"}),
                message_id: None,
                part_id: Some("call-notify".into()),
            },
            1_001,
        );
        for transcript in [None, Some(messages.as_slice())] {
            assert!(running_tool(Some(&candidate), transcript).is_none());
            assert!(visible_running_tool(Some(&candidate), transcript).is_none());
        }
        assert!(in_flight_tail(&messages).is_none());
    }

    #[test]
    fn a_newer_assistant_step_closes_an_orphaned_running_tool() {
        let mut old_read = tool_message("read", ToolCallState::Running, 1_000);
        if let CanonicalPart::ToolCall { started_at, .. } = &mut old_read.parts[0] {
            *started_at = Some(1_000);
        }
        let mut newer_step = assistant_tool("bash", 4_000);
        newer_step.parts = vec![CanonicalPart::Text {
            text: "Continuing with the next step".into(),
        }];
        let messages = [old_read, newer_step];
        assert!(running_tool(None, Some(&messages)).is_none());
    }

    #[test]
    fn concrete_input_events_supersede_a_stale_pending_empty_transcript_part() {
        use prefrontal_core::manager::candidacy::apply_event_to_candidacy;
        use prefrontal_core::manager::canonical::CanonicalEvent;
        let mut messages: Vec<CanonicalMessage> = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/fixtures/stall-watchdog/pending-empty-and-running.json"
        )))
        .unwrap();
        messages[0].parts.retain(|part| {
            matches!(
                part,
                CanonicalPart::ToolCall {
                    state: Some(ToolCallState::Pending),
                    ..
                }
            )
        });
        let mut candidacy = SessionCandidacy::new(0, "opencode".into(), None);
        let event = |input| CanonicalEvent::ToolCall {
            session_id: "ses_edit".into(),
            name: "edit".into(),
            input,
            message_id: Some("streamed_tool_batch".into()),
            part_id: Some("prt_edit".into()),
        };
        apply_event_to_candidacy(&mut candidacy, &event(json!({})), 1_100);
        assert!(
            running_tool(Some(&candidacy), Some(&messages))
                .unwrap()
                .pending_empty_input
        );
        let resumed_at = 30 * 60_000;
        apply_event_to_candidacy(
            &mut candidacy,
            &event(json!({"path":"src/lib.rs", "oldString":"old", "newString":"new"})),
            resumed_at,
        );
        let tool = running_tool(Some(&candidacy), Some(&messages)).unwrap();
        assert!(!tool.pending_empty_input);
        assert_eq!(tool.started_at, Some(resumed_at));
    }

    #[test]
    fn in_flight_tail_names_the_newest_part_and_only_says_so_far_while_streaming() {
        let running = assistant_tool("bash", 1_000);
        let tail = in_flight_tail(&[running]).expect("tool tail");
        assert_eq!(tail["header"], "tool call bash (completed)");
        assert_eq!(tail["streaming"], true);

        let finished = CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![
                CanonicalPart::Text {
                    text: "x".repeat(1_234),
                },
                CanonicalPart::TurnEnd {
                    stop_reason: prefrontal_core::manager::canonical::StopReason::Stop,
                },
            ],
            created_at: 2_000,
            completed_at: Some(2_500),
            is_compaction: false,
            error: None,
            seq: None,
        };
        let tail = in_flight_tail(&[finished]).expect("text tail");
        assert_eq!(tail["header"], "text, 1,234 chars, last 600:");
        assert_eq!(tail["streaming"], false);
        assert_eq!(tail["text"].as_str().unwrap().len(), 600);
    }

    #[test]
    fn in_flight_tail_skips_an_assistant_message_aborted_before_its_first_part() {
        // A worker stopped mid-step leaves an empty aborted assistant message last; the tail
        // must still show the output before it, not report that there is none.
        let aborted = CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![],
            created_at: 5_000,
            completed_at: Some(5_100),
            is_compaction: false,
            error: None,
            seq: None,
        };
        let tail = in_flight_tail(&[assistant_tool("bash_watch", 1_000), aborted])
            .expect("the earlier output is shown");
        assert_eq!(tail["header"], "tool call bash_watch (completed)");
        assert_eq!(tail["messageCreatedAtMs"], 1_000);
    }

    #[test]
    fn non_mason_never_gets_the_productivity_hint() {
        assert_eq!(
            mason_productivity_hint(
                Some("explore"),
                None,
                0,
                60 * 60_000,
                NO_EDITS_SINCE_LAUNCH_AFTER_MS
            ),
            None
        );
    }

    #[test]
    fn young_mason_does_not_flip_the_hint_even_without_a_worktree() {
        assert_eq!(
            mason_productivity_hint(
                Some("mason"),
                Some(r#"{"path":"/tmp/missing"}"#),
                1_000,
                1_000 + 60_000,
                NO_EDITS_SINCE_LAUNCH_AFTER_MS,
            ),
            None
        );
    }

    fn tool_message(name: &str, state: ToolCallState, created_at: i64) -> CanonicalMessage {
        let mut message = assistant_tool(name, created_at);
        message.parts = vec![CanonicalPart::ToolCall {
            name: name.into(),
            in_flight: None,
            input: json!({}),
            state: Some(state),
            call_id: None,
            started_at: None,
        }];
        message
    }

    #[test]
    fn a_running_tool_call_reports_when_its_message_started() {
        let shown =
            in_flight_tail(&[tool_message("bash", ToolCallState::Running, 2_000)]).expect("tail");
        assert_eq!(shown["header"], "tool call bash (running)");
        assert_eq!(shown["startedAtMs"], 2_000);
        let done =
            in_flight_tail(&[tool_message("bash", ToolCallState::Completed, 2_000)]).expect("tail");
        assert!(done.get("startedAtMs").is_none(), "{done}");
    }

    fn git(dir: &std::path::Path, args: &[&str], committed_at_s: Option<i64>) -> String {
        let mut command = std::process::Command::new("git");
        command.arg("-C").arg(dir).args(args);
        if let Some(at) = committed_at_s {
            command
                .env("GIT_COMMITTER_DATE", format!("@{at} +0000"))
                .env("GIT_AUTHOR_DATE", format!("@{at} +0000"));
        }
        let output = command.output().expect("run git");
        assert!(output.status.success(), "git {args:?}: {output:?}");
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    fn set_mtime(path: &std::path::Path, at_ms: i64) {
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("open");
        file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_millis(at_ms as u64))
            .expect("set mtime");
    }

    fn write_at(root: &std::path::Path, relative: &str, at_ms: i64) {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, relative).unwrap();
        set_mtime(&path, at_ms);
    }

    /// 2026-01-01T00:00:00Z.
    const DAY_MS: i64 = 1_767_225_600_000;

    #[test]
    fn worktree_activity_reads_the_branch_commit_and_the_newest_unignored_file() {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let root = scratch.path();
        git(root, &["init", "-b", "main"], None);
        git(root, &["config", "user.email", "mason@example.com"], None);
        git(root, &["config", "user.name", "Mason"], None);
        std::fs::write(root.join(".gitignore"), "ignored.log\n").unwrap();
        write_at(root, "README.md", DAY_MS);
        git(root, &["add", "."], None);
        git(root, &["commit", "-m", "base"], Some(DAY_MS / 1_000));
        let base = git(root, &["rev-parse", "HEAD"], None);

        let no_commit = worktree_activity(&root.to_string_lossy(), &base).expect("activity");
        assert_eq!(
            no_commit.last_commit_ms,
            Some(None),
            "the base commit is not the worker's"
        );

        // The worker commits at 08:08 and last touches a file at 08:11.
        let commit_ms = DAY_MS + (8 * 60 + 8) * 60_000;
        let change_ms = DAY_MS + (8 * 60 + 11) * 60_000;
        write_at(root, "src/lib.rs", commit_ms);
        git(root, &["add", "src/lib.rs"], None);
        git(root, &["commit", "-m", "work"], Some(commit_ms / 1_000));
        write_at(root, "notes/untracked.md", change_ms);
        set_mtime(&root.join(".gitignore"), DAY_MS);
        // Newer files the scan must not count: ignored, build output, dependencies, task context.
        let later = change_ms + 3_600_000;
        write_at(root, "ignored.log", later);
        write_at(root, "target/debug/out", later);
        write_at(root, "crates/x/target/out", later);
        write_at(root, "node_modules/pkg/index.js", later);
        write_at(root, ".cortexkit/prefrontal/context.md", later);

        let activity = worktree_activity(&root.to_string_lossy(), &base).expect("activity");
        assert_eq!(activity.last_commit_ms, Some(Some(commit_ms)));
        assert_eq!(activity.last_commit_subject.as_deref(), Some("work"));
        assert_eq!(activity.last_file_change_ms, Some(change_ms));
        assert_eq!(
            activity.wire(),
            json!({"lastCommitAtMs": commit_ms, "lastFileChangeAtMs": change_ms})
        );
    }

    #[test]
    fn worktree_activity_is_absent_for_a_missing_worktree() {
        assert_eq!(
            worktree_activity("/nonexistent/prefrontal-worktree", "abc"),
            None
        );
    }
}
