//! A work header selects public facts rather than dumping orchestration records.

use super::{render_stall_line, string, truncate_line};
use crate::clock::age_since;
use serde_json::{json, Map, Value};

fn reference(value: &str) -> &str {
    if value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        &value[..8]
    } else {
        value
    }
}

pub(super) fn utc(at_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at_ms)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| "unknown time".to_string())
}

/// Whether an execution's projected state names a finished task, read through the one
/// stored-state reader so the header agrees with the runtime about every row.
pub(super) fn terminal(state: &str) -> bool {
    crate::state_token::is_terminal_stored_state(state)
}

fn first_line(question: &str) -> String {
    truncate_line(question.lines().next().unwrap_or(""), 110)
}

fn ask_options(ask: &Value) -> String {
    ask.get("options")
        .and_then(Value::as_array)
        .filter(|options| !options.is_empty())
        .map_or_else(String::new, |options| {
            let labels = options
                .iter()
                .map(|option| {
                    first_line(
                        option
                            .as_str()
                            .or_else(|| string(option.get("label")))
                            .unwrap_or("?"),
                    )
                })
                .collect::<Vec<_>>()
                .join(" | ");
            format!(" · options: {}", truncate_line(&labels, 300))
        })
}

pub(super) fn ask_details(
    ask: &Value,
    id: &str,
    offset: usize,
) -> Result<String, super::RenderError> {
    let mut lines = vec![format!(
        "Question: {}",
        string(ask.get("question")).unwrap_or("")
    )];
    if let Some(options) = ask
        .get("options")
        .and_then(Value::as_array)
        .filter(|options| !options.is_empty())
    {
        lines.push("Options:".into());
        for option in options {
            let label = option
                .as_str()
                .or_else(|| string(option.get("label")))
                .unwrap_or("?");
            let recommended = if option.get("recommended").and_then(Value::as_bool) == Some(true) {
                " (recommended)"
            } else {
                ""
            };
            lines.push(format!("- {label}{recommended}"));
            for field in ["description", "tradeoff"] {
                if let Some(text) = string(option.get(field)).filter(|text| !text.is_empty()) {
                    lines.push(format!("  {field}: {text}"));
                }
            }
        }
    }
    for (field, label) in [
        ("defaultDecision", "Default decision"),
        ("whyItMatters", "Why it matters"),
        ("context", "Context"),
    ] {
        if let Some(text) = string(ask.get(field)).filter(|text| !text.is_empty()) {
            lines.push(format!("{label}: {text}"));
        }
    }
    let content = lines.join("\n");
    // Use the transcript reader's scalar-value page size so Unicode survives every page.
    let total = content.chars().count();
    if offset > total {
        return Err(super::RenderError::invalid(format!(
            "offset {offset} exceeds ask length {total}"
        )));
    }
    let end = offset
        .saturating_add(super::transcript::MESSAGE_PAGE_CHARS)
        .min(total);
    use crate::tool_result_pages as pages;
    pages::fit_indexed_page(
        offset,
        end,
        (pages::PAGE_BYTES, pages::MAX_MODEL_VISIBLE_LINES - 32),
        |end| {
            let mut text = content
                .chars()
                .skip(offset)
                .take(end - offset)
                .collect::<String>();
            if end < total {
                text.push_str(&format!(
                    "\ncontinue with offset={end}: work(action=\"show\", id={}, offset={end})",
                    serde_json::json!(id)
                ));
            }
            text
        },
    )
    .ok_or_else(|| {
        super::RenderError::invalid(
            "The worker's open question is too large to show in a work show page.",
        )
    })
}

fn settlement(value: &Value) -> Option<String> {
    let view = value.get("settledDelivery")?.as_object()?;
    let score = view
        .get("workQuality")
        .filter(|score| !score.is_null())
        .map_or_else(
            || "not recorded".into(),
            |score| super::js_string(Some(score)),
        );
    let integration = if view.get("integrated").and_then(Value::as_bool) == Some(false) {
        "accepted, not merged".to_string()
    } else {
        let merged = reference(string(view.get("mergedRef")).unwrap_or("unknown"));
        if string(view.get("policy")) == Some("partial") {
            let count = view
                .get("leftOut")
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            if count == 0 {
                format!("merged with changes at {merged}")
            } else {
                format!("partially integrated at {merged} · left out {count} path(s)")
            }
        } else {
            format!("merged at {merged}")
        }
    };
    let unscored = view.get("unscored").and_then(Value::as_bool) == Some(true);
    let settled = if unscored {
        format!("settled unscored · {integration}")
    } else {
        format!("settled · score {score} · {integration}")
    };
    let preserved = if unscored {
        view.get("notes")
            .and_then(Value::as_str)
            .filter(|notes| !notes.trim().is_empty())
            .map(|notes| format!("notes: {}", notes.replace('\n', "\nnotes: ")))
            .into_iter()
            .collect::<Vec<_>>()
    } else {
        view.get("notes")
            .and_then(Value::as_str)
            .into_iter()
            .flat_map(str::lines)
            .filter(|line| {
                line.starts_with("kept both: ")
                    || line.starts_with("updated: ")
                    || line.starts_with("Carry baseline: ")
            })
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    Some(if preserved.is_empty() {
        settled
    } else {
        format!("{settled}\n{}", preserved.join("\n"))
    })
}

fn accepted_delivery(value: &Value) -> Option<String> {
    let view = value.get("settledDelivery")?.as_object()?;
    // The settlement survives worktree and branch reclamation. Live branch observations
    // cannot replace this record of the delivery the reviewer accepted.
    let sha = string(view.get("provenanceRef"))
        .or_else(|| string(view.get("settledDelivery")))
        .unwrap_or("not recorded");
    let kept_at = string(view.get("acceptedRef"))
        .map_or_else(String::new, |reference| format!(" · ref {reference}"));
    Some(format!("accepted delivery {sha}{kept_at}"))
}

fn worktree_line(execution: &Map<String, Value>, now_ms: i64, settled: bool) -> Option<String> {
    let commit = execution.get("lastCommit").and_then(Value::as_object);
    let activity = execution.get("worktreeActivity");
    // Running timestamps come from the same bounded observation the watchdog uses.
    // lastCommit contains only branch-owned commits, never the branch's base commit.
    let commit_at = if string(execution.get("state")) == Some("running") {
        activity
            .and_then(|activity| activity.get("lastCommitAtMs"))
            .and_then(Value::as_i64)
    } else {
        commit
            .and_then(|commit| commit.get("atMs"))
            .and_then(Value::as_i64)
    };
    let mut parts = Vec::new();
    // Terminal executions can have their branches reclaimed after accept, reject,
    // or discard. An absent branch observation does not mean they never committed.
    if let Some(commit) = commit {
        if let Some(at) = commit_at {
            let subject = string(commit.get("subject")).unwrap_or("");
            let label = if settled {
                "worker last commit"
            } else {
                "last commit"
            };
            parts.push(format!(
                "{label} {} ({}) \"{subject}\"{}",
                utc(at),
                age_since(now_ms, at),
                preserved_mark(commit)
            ));
        }
    } else if !string(execution.get("state")).is_some_and(terminal) {
        parts.push(if settled {
            "worker commit: not observed".to_string()
        } else {
            "no commit yet".to_string()
        });
    }
    if string(execution.get("productivity")) == Some("no_edits_since_launch") {
        parts.push("last file change: none since launch".to_string());
    } else if let Some(at) = activity
        .and_then(|activity| activity.get("lastFileChangeAtMs"))
        .and_then(Value::as_i64)
    {
        parts.push(format!(
            "last file change {} ({})",
            utc(at),
            age_since(now_ms, at)
        ));
    }
    (!parts.is_empty()).then(|| parts.join(" · "))
}

/// Tells a reviewer that core, not the worker, made this commit.
fn preserved_mark(commit: &Map<String, Value>) -> &'static str {
    if commit.get("preserved").and_then(Value::as_bool) == Some(true) {
        crate::delivery_review::PRESERVED_COMMIT_MARK
    } else {
        ""
    }
}

fn live_stall_label(value: &Value, execution: &Map<String, Value>) -> Option<String> {
    let item = value.get("item").unwrap_or(value);
    if matches!(string(item.get("status")), Some("done" | "cancelled"))
        || string(execution.get("state"))
            .is_some_and(|state| state == "completing" || terminal(state))
        || execution.get("brocaRunEnded").is_some_and(Value::is_object)
    {
        return None;
    }
    super::owned_stall_label(execution)
}

fn first_send_pending(execution: &Map<String, Value>) -> bool {
    execution.get("firstSendPending").and_then(Value::as_bool) == Some(true)
}

fn now_line(value: &Value, execution: &Map<String, Value>, now_ms: i64) -> Option<String> {
    if first_send_pending(execution) {
        return string(execution.get("firstSendNotice")).map(str::to_owned);
    }
    if let Some(stall) = live_stall_label(value, execution) {
        return Some(stall);
    }
    if let Some(ended) = execution.get("brocaRunEnded").and_then(|value| {
        serde_json::from_value::<crate::llm_runner_consumer::EndedRun>(value.clone()).ok()
    }) {
        let ask = execution
            .get("pendingAsk")
            .and_then(|ask| {
                let id = string(ask.get("id"))?;
                let question = string(ask.get("question")).unwrap_or("");
                Some(format!(
                    " · waiting on ask {id}: \"{}\"{}",
                    first_line(question),
                    ask_options(ask)
                ))
            })
            .unwrap_or_default();
        return Some(format!("now: {}{ask}", ended.activity(now_ms)));
    }
    if let Some(failure) = super::follow_up_failure_line(execution) {
        return Some(failure);
    }
    if let Some(ask) = execution.get("pendingAsk") {
        let id = string(ask.get("id"))?;
        let question = string(ask.get("question")).unwrap_or("");
        // An owner hold on a worker parked on its own ask keeps the ask open; show both.
        let paused = if execution.get("pausedStatus").is_some() {
            let reason = execution
                .get("pause")
                .and_then(|pause| pause.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or("owner hold");
            format!("paused ({reason}) · ")
        } else {
            String::new()
        };
        return Some(format!(
            "now: {paused}waiting on ask {id}: \"{}\"{}",
            first_line(question),
            ask_options(ask)
        ));
    }
    if value
        .pointer("/waiting_on_you/action")
        .and_then(Value::as_str)
        == Some("resume")
    {
        let id = value
            .pointer("/item/id")
            .and_then(Value::as_str)
            .unwrap_or("?");
        let reset = value
            .pointer("/waiting_on_you/resetsAt")
            .and_then(Value::as_str)
            .map_or_else(String::new, |reset| {
                format!(" · quota: try again from {reset}")
            });
        if value
            .pointer("/waiting_on_you/neverStarted")
            .and_then(Value::as_bool)
            == Some(true)
        {
            return Some(format!(
                "now: never started · retry with work run id={id}{reset}"
            ));
        }
        let action = value
            .pointer("/waiting_on_you/resumeAction")
            .and_then(Value::as_str)
            .unwrap_or("prompt");
        if action == "prompt" {
            if let Some(kept) = value.pointer("/waiting_on_you/unpreservedWorktree") {
                let path =
                    string(kept.get("path")).unwrap_or("(recorded worktree path unavailable)");
                return Some(format!(
                    "now: stopped, out of context; its changes could not be saved · the worktree is kept at {path} for you to recover them{reset}"
                ));
            }
            if let Some(fresh) = value.pointer("/waiting_on_you/freshSession") {
                let stopped = match string(fresh.get("cause")) {
                    Some("overflowed_twice") => "stopped, out of context twice",
                    Some("revival_limit") => "stopped, out of context (revival limit reached)",
                    _ => "stopped, out of context",
                };
                return Some(format!(
                    "now: {stopped} · work prompt {id} continues in a fresh session with the saved handoff and your prompt{reset}"
                ));
            }
        }
        return Some(format!("now: resumable · work {action} {id}{reset}"));
    }
    if let Some(action @ ("steer" | "status_unconfirmed" | "session_missing")) = value
        .pointer("/waiting_on_you/action")
        .and_then(Value::as_str)
    {
        let waiting = &value["waiting_on_you"];
        return Some(if action == "steer" {
            format!(
                "now: active · run {} · {} · {}",
                string(waiting.get("runId")).unwrap_or("not exposed by host"),
                string(waiting.get("activity")).unwrap_or("activity not exposed"),
                string(waiting.get("nextInvocation")).unwrap_or("")
            )
        } else {
            format!(
                "now: {} · {}",
                if action == "session_missing" {
                    "session missing"
                } else {
                    "session status unconfirmed; reconnect runner then retry"
                },
                string(waiting.get("nextInvocation")).unwrap_or("")
            )
        });
    }
    if let Some(tool) = running_tool_line(value, execution, now_ms) {
        return Some(tool);
    }
    if let Some(step) = execution.get("modelStep").and_then(Value::as_object) {
        let step_id = step.get("stepId").and_then(Value::as_u64)?;
        let attempt = step.get("attempt").and_then(Value::as_u64)?;
        let started_at = step.get("startedAtMs").and_then(Value::as_i64)?;
        let attempt_started_at = step.get("attemptStartedAtMs").and_then(Value::as_i64)?;
        let content = step
            .get("lastContentAtMs")
            .and_then(Value::as_i64)
            .map_or_else(
                || ", no content yet this attempt".to_string(),
                |at| format!(", last content {} ago", age_since(now_ms, at)),
            );
        return Some(format!(
            "now: model step {step_id} running {} (attempt {attempt}, started {} ago){content}",
            age_since(now_ms, started_at),
            age_since(now_ms, attempt_started_at),
        ));
    }
    if execution.get("brocaRunActive").and_then(Value::as_bool) == Some(true) {
        return Some("now: run active (no step reported)".into());
    }
    execution
        .get("lastActivity")
        .and_then(|activity| activity.get("atMs"))
        .and_then(Value::as_i64)
        .map(|at| format!("now: idle since {}", utc(at)))
}

/// The tool call that is running now. The runner counts a model step as running until its
/// tool calls are done, so the call says more than its step does. A step that began after
/// the call is newer than the transcript page the call was read from; the step wins then.
/// The page can name the start of the assistant message instead of the call's own, which
/// may lie a moment before the step's recorded start.
fn running_tool_line(value: &Value, execution: &Map<String, Value>, now_ms: i64) -> Option<String> {
    const CLOCK_SLACK_MS: i64 = 2_000;
    // The module derives runningTool from the newest transcript message. lastToolCall
    // and the liveness runningToolCall alone cannot prove that this page is still in a tool.
    let tool = value.get("runningTool").and_then(Value::as_object)?;
    let name = string(tool.get("name"))?;
    let started = tool.get("startedAtMs")?.as_i64()?;
    let step_started = execution
        .get("modelStep")
        .and_then(|step| step.get("startedAtMs"))
        .and_then(Value::as_i64);
    if step_started.is_some_and(|at| at > started.saturating_add(CLOCK_SLACK_MS)) {
        return None;
    }
    let argument = string(tool.get("keyArgument"))
        .filter(|argument| !argument.is_empty())
        .map_or_else(String::new, |argument| format!(" · {argument}"));
    Some(format!(
        "now: in tool {name} for {}{argument}",
        age_since(now_ms, started)
    ))
}

fn executions(value: &Value) -> &[Value] {
    value
        .get("executions")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

fn newest_execution<'a>(value: &Value, executions: &'a [Value]) -> Option<&'a Value> {
    string(value.get("newestExecutionId"))
        .and_then(|id| {
            executions
                .iter()
                .find(|execution| string(execution.get("backgroundTaskId")) == Some(id))
        })
        .or_else(|| executions.last())
}

// Even a failed execution can leave a reviewable delivery while the item stays in
// progress. Only use the selected delivery declaration if it belongs to the newest run.
fn delivery_waits_for_review(value: &Value, execution: &Map<String, Value>) -> bool {
    let Some(id) = string(execution.get("backgroundTaskId")) else {
        return false;
    };
    let delivery = &value["delivery"];
    string(execution.get("state")).is_some_and(terminal)
        && string(value.get("deliveryExecutionId")) == Some(id)
        && delivery["deliverySource"]
            .as_str()
            .is_some_and(|source| !matches!(source, "system_cancellation" | "system_cleanup"))
        && delivery.get("currentRunDelivery").is_none()
        && value["waiting_on_you"]["action"] == "review_and_settle"
        && value["waiting_on_you"]["blockingRow"] == id
}

pub(super) fn pending_ask_sections(value: &Value) -> Vec<String> {
    let executions = executions(value);
    let newest = newest_execution(value, executions);
    let item = value.get("item").unwrap_or(value);
    let id = string(item.get("id")).unwrap_or("?");
    let first_page =
        |ask, target| ask_details(ask, target, 0).unwrap_or_else(|error| error.message);
    let mut sections = Vec::new();
    if let Some((execution, ask)) = newest.and_then(|row| Some((row, row.get("pendingAsk")?))) {
        let target = string(value.get("requestedExecutionId"))
            .filter(|requested| string(execution.get("backgroundTaskId")) == Some(*requested))
            .unwrap_or(id);
        sections.push(first_page(ask, target));
    }
    for execution in executions.iter().rev() {
        if newest.is_some_and(|newest| std::ptr::eq(newest, execution)) {
            continue;
        }
        if let (Some(id), Some(ask)) = (
            string(execution.get("backgroundTaskId")),
            execution.get("pendingAsk"),
        ) {
            sections.push(first_page(ask, id));
        }
    }
    sections
}

pub(super) fn render(value: &Value, now_ms: i64, show_full_file_fence: bool) -> String {
    let item = value.get("item").unwrap_or(value);
    let partial = value["omitted"]
        .as_array()
        .is_some_and(|omitted| !omitted.is_empty());
    let executions = executions(value);
    let newest_id = string(value.get("newestExecutionId"));
    let newest = newest_execution(value, executions).and_then(Value::as_object);
    let mut lines = Vec::new();
    let settlement = settlement(value);
    let settled = settlement.is_some();
    let item_status = string(item.get("status"));
    if let Some(settlement) = settlement {
        lines.push(settlement);
    } else if item_status == Some("done") {
        if let Some(merged) = string(value.get("stampedRef")) {
            lines.push(format!("stamped · merged at {}", reference(merged)));
        }
    }
    let id = string(item.get("id")).unwrap_or(if partial { "id unknown" } else { "?" });
    let title = string(item.get("title")).unwrap_or(if partial { "title unknown" } else { "" });
    let starting = newest.is_some_and(first_send_pending);
    let stalled = newest
        .filter(|_| !starting)
        .and_then(|execution| live_stall_label(value, execution));
    let execution_state = newest.and_then(|execution| string(execution.get("state")));
    let launched_at = newest
        .and_then(|execution| execution.get("launchedAtMs"))
        .and_then(Value::as_i64)
        .or_else(|| {
            executions
                .iter()
                .rev()
                .find_map(|execution| execution.get("launchedAtMs").and_then(Value::as_i64))
        });
    let never_launched = launched_at.is_none()
        && execution_state.is_none_or(|state| {
            matches!(state, "pending" | "detached_pending" | "unbound") || terminal(state)
        });
    let created_at = item.get("createdAt").and_then(Value::as_i64);
    let waiting = never_launched
        && created_at.is_some()
        && matches!(item_status, Some("open" | "blocked" | "in_progress"));
    let state = string(value.get("status"))
        .filter(|state| matches!(*state, "delivered" | "settled"))
        .or_else(|| {
            (!settled
                && !matches!(item_status, Some("done" | "cancelled"))
                && newest.is_some_and(|execution| delivery_waits_for_review(value, execution)))
            .then_some("delivered")
        })
        .or(starting.then_some("starting"))
        .or(stalled.as_deref())
        .or(waiting.then_some("waiting"))
        .or_else(|| {
            newest
                .and_then(|execution| {
                    string(execution.get("idleStatus")).or_else(|| string(execution.get("state")))
                })
                .filter(|state| !terminal(state))
                .or(item_status)
        })
        .unwrap_or(if partial { "state unknown" } else { "unknown" });
    let duration = launched_at
        .or(created_at.filter(|_| never_launched))
        .filter(|_| {
            // The age counts from the start, which says nothing about how long ago
            // closed work ended.
            !settled
                && stalled.is_none()
                && !matches!(state, "delivered" | "settled" | "done" | "cancelled")
        })
        .map_or_else(String::new, |since| {
            format!(" for {}", age_since(now_ms, since))
        });
    lines.push(format!("{id} · {title} · {state}{duration}"));
    if let Some(holds) = value.get("deliveryHolds").and_then(Value::as_array) {
        let holds = holds.iter().filter_map(Value::as_str).collect::<Vec<_>>();
        if !holds.is_empty() {
            lines.push(format!(
                "Delivery held: {} has submitted, but its delivery waits on {}. The files below are its current commits, not yet accepted.",
                string(value.get("deliveryExecutionId")).unwrap_or("worker"),
                holds.join(", "),
            ));
        }
    }
    if !starting && newest.is_some_and(|row| !string(row.get("state")).is_some_and(terminal)) {
        if let Some(tool) = value.get("runningTool") {
            if let (Some(name), Some(started)) = (
                string(tool.get("name")),
                tool.get("startedAtMs").and_then(Value::as_i64),
            ) {
                if let Some(flag) = super::long_running_tool_flag(name, started, now_ms) {
                    lines.push(flag);
                }
            }
        }
    }
    if let Some(queue) =
        newest.and_then(|row| super::routing::queue_line(&Value::Object(row.clone())))
    {
        lines.push(queue);
    }
    lines.push(file_fence_line(item, show_full_file_fence, partial));
    if let Some(demand) = value.get("ownerDemand") {
        let mut fields = Vec::new();
        for field in ["iq", "eq", "model"] {
            if !demand[field].is_null() {
                fields.push(format!("{field}={}", demand[field]));
            }
        }
        lines.push(format!(
            "Owner demand override: {} (set by {})",
            fields.join(", "),
            string(demand.get("ownerSession")).unwrap_or("unknown")
        ));
    }
    for addendum in value
        .get("ownerAddenda")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(text) = string(addendum.get("text")) {
            lines.push(format!(
                "Owner amendment {} (included in the dispatch brief):\n{text}",
                addendum["ordinal"]
            ));
        }
    }
    for reason in value
        .get("continuationDropReasons")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        lines.push(reason.to_owned());
    }
    for (index, execution) in executions.iter().enumerate() {
        if value
            .get("deliveryCandidates")
            .and_then(Value::as_array)
            .is_some_and(|ids| !ids.is_empty())
        {
            lines.push(format!(
                "Execution {} · {}",
                string(execution.get("backgroundTaskId")).unwrap_or("?"),
                if execution.as_object().is_some_and(first_send_pending) {
                    "starting"
                } else {
                    string(execution.get("state")).unwrap_or("unknown")
                }
            ));
        }
        let routing = super::routing::show_line(execution, (index > 0).then(|| &executions[0]));
        if !routing.is_empty() {
            lines.push(routing);
        }
        if let Some(omissions) = execution
            .get("launchHydrationOmissions")
            .and_then(|value| {
                serde_json::from_value::<Vec<crate::worktree::HydrationOmission>>(value.clone())
                    .ok()
            })
            .filter(|entries| !entries.is_empty())
        {
            lines.push(format!(
                "Not copied into worker {}'s checkout:\n{}",
                string(execution.get("backgroundTaskId")).unwrap_or("?"),
                crate::worktree::render_hydration_omissions(&omissions)
            ));
        }
        if let Some(items) = execution
            .get("openAwaitedWork")
            .and_then(Value::as_array)
            .filter(|items| !items.is_empty())
        {
            let id = string(execution.get("backgroundTaskId")).unwrap_or("?");
            if string(execution.get("state")).is_some_and(terminal) {
                lines.push(format!("{id} ended with module work still open:"));
            } else {
                lines.push(format!(
                    "{id} is waiting on module work; it can't finish its turn until each item has ended and its result reached the worker:"
                ));
            }
            for item in items {
                if let (Some(module), Some(label), Some(opened_at)) = (
                    item["module"].as_str(),
                    item["label"].as_str(),
                    item["openedAtMs"].as_i64(),
                ) {
                    let text = crate::awaited_work::visibility::item_text(
                        module,
                        label,
                        item["cardId"].as_str(),
                    );
                    lines.push(format!("  {text} ({})", age_since(now_ms, opened_at)));
                }
            }
        }
    }
    if let Some(status) = newest.and_then(|execution| string(execution.get("pausedStatus"))) {
        lines.push(status.to_string());
    }
    for refusal in value
        .get("routingExclusions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let (Some(provider), Some(code), Some(at)) = (
            string(refusal.get("provider")),
            string(refusal.get("providerCode")),
            refusal.get("refusedAt").and_then(Value::as_i64),
        ) {
            lines.push(format!(
                "routing excludes {provider}: {code} refusal on {}",
                utc(at)
            ));
        }
    }
    for execution in executions {
        if let Some(retry) = execution.get("providerPolicyRetry") {
            for provider in retry
                .get("providers")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                lines.push(format!("provider {provider} re-allowed for this attempt by the owner {} on {} (execution {})",
                    string(retry.get("allowedBy")).unwrap_or("unknown"),
                    retry.get("allowedAt").and_then(Value::as_i64).map(utc).unwrap_or_default(),
                    string(execution.get("backgroundTaskId")).unwrap_or("unknown")));
            }
        }
    }
    if let (Some(delivery), Some(newest)) = (string(value.get("deliveryExecutionId")), newest_id) {
        if delivery != newest {
            lines[0].push_str(&format!(" · delivery {delivery} (newest {newest})"));
            if let Some(state) = executions
                .iter()
                .find(|execution| string(execution.get("backgroundTaskId")) == Some(newest))
                .and_then(|execution| string(execution.get("state")))
                .filter(|state| crate::state_token::is_unsuccessful_stored_state(state))
            {
                lines.push(format!(
                    "History: {state} duplicate {newest}; delivery is from {delivery}."
                ));
            }
        }
    }
    let accepted = accepted_delivery(value);
    lines.extend(accepted);
    if let Some(execution) = newest {
        if let Some(tier) = string(execution.get("serviceTier")) {
            lines.push(tier.to_string());
        }
        if let Some(pin) = string(execution.get("modelPin")) {
            lines.push(format!("model pinned by head: {pin}"));
        }
        let mut worker = vec![format!(
            "worker {}",
            string(execution.get("backgroundTaskId")).unwrap_or("?")
        )];
        if let Some(runner) =
            string(execution.get("runner")).or_else(|| string(execution.get("substrate")))
        {
            worker.push(runner.to_string());
        }
        if let Some(model) = string(execution.get("model")) {
            worker.push(
                match string(execution.get("variant")).filter(|variant| !variant.is_empty()) {
                    Some(variant) => format!("{model} ({variant})"),
                    None => model.to_string(),
                },
            );
        }
        if let Some(branch) = string(execution.get("branch")) {
            worker.push(format!("branch {branch}"));
        }
        lines.push(worker.join(" · "));
        lines.extend(worktree_line(execution, now_ms, settled));
        if state != "delivered" {
            if let Some(wait) = string(execution.get("runnerWait")) {
                lines.push(wait.to_string());
            } else {
                lines.extend(now_line(value, execution, now_ms));
            }
        }
        // Print the watchdog's own verdict, including its compile-slot exemption;
        // recomputing an age or threshold here could contradict the stall wake.
        if !starting {
            lines.extend(render_stall_line(execution, now_ms));
        }
        if let Some(failure) =
            string(execution.get("failureDetail")).filter(|failure| !failure.is_empty())
        {
            lines.push(format!("failed: {failure}"));
        }
        if let Some(commits) = execution.get("branchCommits") {
            if let Some(count) = commits.get("count").and_then(Value::as_u64) {
                let newest = commits
                    .get("commits")
                    .and_then(Value::as_array)
                    .and_then(|commits| commits.first());
                let tip = newest
                    .and_then(|commit| string(commit.get("sha")))
                    .map_or_else(String::new, |sha| {
                        let subject = newest
                            .and_then(|commit| string(commit.get("subject")))
                            .unwrap_or("");
                        let mark = newest.and_then(Value::as_object).map_or("", preserved_mark);
                        format!(", newest {} \"{subject}\"{mark}", reference(sha))
                    });
                lines.push(format!("branch commits: {count}{tip}"));
            }
        }
    }
    for execution in executions.iter().rev().filter_map(Value::as_object) {
        if let Some(wait) = string(execution.get("projectCapWait")) {
            lines.push(wait.to_string());
        }
        lines.extend(recovery_history(execution));
        if newest.is_some_and(|newest| std::ptr::eq(newest, execution)) {
            continue;
        }
        if let (Some(id), Some(ask)) = (
            string(execution.get("backgroundTaskId")),
            execution.get("pendingAsk"),
        ) {
            // Name the asking execution's state: an older execution can still be
            // running beside a newer queued one, and the head must see which is live.
            let state = string(execution.get("state")).unwrap_or("state unknown");
            lines.push(format!(
                "older ask {} on {id} ({state}): \"{}\"{} (prompt {id} to answer)",
                string(ask.get("id")).unwrap_or("?"),
                first_line(string(ask.get("question")).unwrap_or("")),
                ask_options(ask)
            ));
            lines.extend(now_line(value, execution, now_ms));
        }
    }
    let blockers = value
        .get("blockedOn")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    if !blockers.is_empty() {
        lines.push(format!("blocked on {}", blockers.join(", ")));
    } else if let Some(first) = string(value.get("newProjectWait")) {
        lines.push(new_project_wait_text(first));
    }
    for wait in value
        .get("fenceWaits")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let shared_paths = wait
            .get("sharedPaths")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect::<Vec<_>>();
        lines.push(super::fence_wait_line(
            string(wait.get("slice")).unwrap_or("?"),
            string(wait.get("waitsFor")).unwrap_or("?"),
            &shared_paths,
        ));
    }
    if let Some(total) = value
        .pointer("/children/total")
        .and_then(Value::as_u64)
        .filter(|total| *total > 0)
    {
        let done = value
            .pointer("/children/done")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        lines.push(format!("children {done}/{total} done"));
    }
    if let Some(rounds) = value.get("rounds") {
        let phase = string(rounds.get("phase")).unwrap_or("unknown");
        if let Some(id) = string(rounds.get("campaignID")) {
            let round = super::js_string(rounds.get("roundsUsed"));
            let cap = super::js_string(rounds.get("roundsCap"));
            lines.push(format!("campaign {id} · {phase} · round {round}/{cap}"));
        } else if let Some(id) = string(rounds.get("consultID")) {
            let round = super::js_string(rounds.get("round"));
            let failure = string(rounds.get("failureReport"))
                .filter(|failure| !failure.is_empty())
                .map_or_else(String::new, |failure| format!(" · {failure}"));
            lines.push(format!("consult {id} · {phase} · round {round}{failure}"));
        }
        lines.extend(spend_switch_lines(rounds));
    }
    lines.join("\n")
}

fn spend_switch_lines(value: &Value) -> impl Iterator<Item = String> + '_ {
    value["spendSwitches"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let model = row["model"].as_str()?;
            let limit = row["limitID"].as_str().unwrap_or("-");
            // Say which model continued, which limit was reached, and that there was no extra cost.
            Some(format!("TODO_HEAD_TEXT: {model} ({limit})"))
        })
}

fn file_fence_line(item: &Value, show_full_file_fence: bool, partial: bool) -> String {
    let fence = item.get("fileFence");
    // A complete item omits an unset fence, but a partial read can omit a set one.
    if partial && fence.is_none() {
        return "file fence: unknown (not read in time)".to_string();
    }
    let paths = fence
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    if paths.is_empty() {
        return "file fence: none (any path in the checkout)".to_string();
    }

    let shown = if show_full_file_fence {
        paths.len()
    } else {
        paths.len().min(8)
    };
    let mut listed = paths[..shown].join(", ");
    if shown < paths.len() {
        listed.push_str(&format!(", +{} more", paths.len() - shown));
    }
    format!("file fence: {} paths: {listed}", paths.len())
}

fn recovery_history(execution: &Map<String, Value>) -> Vec<String> {
    let Some(history) = execution.get("brocaRecoveryHistory") else {
        return Vec::new();
    };
    let id = string(execution.get("backgroundTaskId")).unwrap_or("?");
    let mut lines = Vec::new();
    let mut counted_so_far = 0u64;
    for record in history
        .get("interruptions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let run = string(record.get("runId")).unwrap_or("?");
        let cause = record.get("cause").unwrap_or(&Value::Null);
        let kind = string(cause.get("kind")).unwrap_or("worker_or_unknown");
        let evidence = string(cause.get("evidence")).unwrap_or("cause not reported");
        let counted = record.get("counted").and_then(Value::as_bool) == Some(true);
        if counted {
            counted_so_far += 1;
        }
        // Every record in this list is a resume prompt core delivered to the worker. A counted
        // one always spent at least one resume, so a zero total means a record written before
        // totals were kept; show its place among the counted resumes rather than "resume 0",
        // which reads as if no resume happened.
        let count = record
            .get("countedTotal")
            .and_then(Value::as_u64)
            .filter(|total| *total > 0 || !counted)
            .unwrap_or(counted_so_far);
        let disposition = if kind == "supervisor_restart" {
            "Runner restarted; resumed, not counted"
        } else if kind == "previous_process_ended_unsealed" {
            "previous runner process ended; resumed, not counted"
        } else if kind == "context_overflow" || kind == "scope_identity_changed" {
            "fresh session, not counted"
        } else if counted {
            "counted"
        } else {
            "not counted: provider outage"
        };
        let calls = match record
            .get("indeterminateToolCalls")
            .and_then(Value::as_array)
        {
            Some(calls) if calls.is_empty() => "no tool calls in doubt".to_string(),
            Some(calls) => format!(
                "tool calls in doubt: {}",
                calls
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            None => "tool calls in doubt: not reported".to_string(),
        };
        lines.push(format!("History: {id}: run {run}: {kind} ({evidence}); {calls}; resume {count} of 3; {disposition}."));
    }
    if let Some(context) = history.get("contextOverflow").filter(|context| {
        context.get("failure").and_then(Value::as_str) == Some("context overflow twice")
    }) {
        if let Some(handoff) = string(context.get("handoff")) {
            lines.push(format!(
                "History: {id}: context overflow twice; saved handoff:\n{handoff}"
            ));
        }
    }
    // A revival that skipped unreadable gitignored paths names them, with their chmod fix,
    // even though the rest of a successful revival's handoff is not repeated here.
    let unreadable = history
        .get("contextOverflow")
        .and_then(|context| context.get("unreadableIgnoredSkipped"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    if !unreadable.is_empty() {
        lines.push(format!(
            "History: {id}: context overflow preservation skipped unreadable gitignored paths (left on disk):\n{}",
            unreadable.join("\n")
        ));
    }
    for record in history
        .get("hiccups")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(line) = string(record.get("line")) {
            lines.push(format!("History: {id}: {line}"));
        }
    }
    lines
}

fn readiness(row: &Value) -> String {
    if let Some(failure) = row
        .get("newestExecution")
        .and_then(Value::as_object)
        .and_then(super::follow_up_failure_line)
    {
        return failure;
    }
    let status = string(row.get("status"));
    if status == Some("done") {
        return "done".into();
    }
    if let Some(verification) = string(row.get("verification")) {
        return verification.into();
    }
    if row.get("strikeCancelled").and_then(Value::as_bool) == Some(true) {
        let id = string(row.get("id")).unwrap_or("?");
        return format!("strike-cancelled (run {id} to re-arm)");
    }
    if status == Some("cancelled") {
        return "cancelled".into();
    }
    if row.get("legacyParentOnly").and_then(Value::as_bool) == Some(true) {
        return "parent-only follow-up (not in approved campaign graph; show or discard)".into();
    }
    if let Some(execution) = row
        .get("newestExecution")
        .filter(|execution| execution.is_object())
    {
        if let Some(stall) = execution.as_object().and_then(super::owned_stall_label) {
            return stall;
        }
        let state = string(execution.get("state"));
        if let Some(status) = string(execution.get("pausedStatus")) {
            return status.into();
        }
        if let Some(wait) = string(execution.get("projectCapWait")) {
            return wait.into();
        }
        // A missing state, or the `unbound` placeholder the work list writes for an execution
        // with no task row, means no task has finished, so the row reads as running.
        let Some(state) = state.filter(|state| *state != "unbound" && terminal(state)) else {
            return "running".into();
        };
        if crate::state_token::stored_state(state)
            == Some(prefrontal_core::manager::task_state::CanonicalTaskState::Completed)
        {
            return if execution.get("finalized").and_then(Value::as_bool) == Some(true) {
                "rejected"
            } else {
                "delivered"
            }
            .into();
        }
        return format!("failed ({state})");
    }
    let blockers = row
        .get("blockedOn")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    if !blockers.is_empty() {
        let shown = blockers
            .iter()
            .take(3)
            .map(|id| {
                id.strip_prefix("wi:")
                    .and_then(|id| id.rsplit(':').next())
                    .filter(|label| {
                        label
                            .strip_prefix('s')
                            .is_some_and(|n| n.parse::<usize>().is_ok())
                    })
                    .unwrap_or(id)
            })
            .collect::<Vec<_>>()
            .join(", ");
        match blockers.len().saturating_sub(3) {
            0 => format!("blocked on {shown}"),
            more => format!("blocked on {shown} and {more} more"),
        }
    } else if let Some(question) = string(row.get("waitsForAnswer")) {
        format!("waits for your answer to {question}")
    } else if row.get("campaignPaused").and_then(Value::as_bool) == Some(true) {
        "ready (campaign paused)".into()
    } else if let Some(first) = string(row.get("newProjectWait")) {
        new_project_wait_text(first)
    } else {
        "ready".into()
    }
}

fn new_project_wait_text(first: &str) -> String {
    format!(
        "waits for {first}: this project has no source files yet, so its first slice runs alone"
    )
}

pub(super) fn campaign_row_line(row: &Value) -> String {
    let id = string(row.get("id")).unwrap_or("?");
    let title = string(row.get("title")).unwrap_or("");
    if let Some(queue) = row
        .get("newestExecution")
        .and_then(super::routing::queue_line)
    {
        return format!("{id} · {title} · {queue}");
    }
    format!("{id} · {title} · {}", readiness(row))
}

pub(super) fn render_campaign_view(
    value: &Map<String, Value>,
    include_header: bool,
    now_ms: i64,
) -> String {
    let campaign = &value["campaign"];
    let id = string(campaign.get("id")).unwrap_or("?");
    let phase = string(campaign.get("phase")).unwrap_or("unknown");
    let round = super::js_string(campaign.get("round"));
    let cap = campaign
        .get("cap")
        .filter(|cap| !cap.is_null())
        .map_or_else(String::new, |cap| {
            format!("/{}", super::js_string(Some(cap)))
        });
    let paused = if campaign.get("paused").and_then(Value::as_bool) == Some(true) {
        " · paused"
    } else {
        ""
    };
    let header = format!("{id} · {phase}{paused} · round {round}{cap}");
    let mut lines = Vec::new();
    if let Some(seating) = campaign.get("seating").and_then(Value::as_object) {
        let requested = seating.get("requested").and_then(Value::as_u64);
        let seated = seating.get("seated").and_then(Value::as_u64);
        let text = match (requested, seated) {
            (Some(requested), Some(seated)) => format!("{seated} of {requested} seated"),
            (Some(requested), None) => format!("unknown of {requested} requested seats seated"),
            (None, Some(seated)) => format!("{seated} seated; requested count unknown"),
            (None, None) => "unknown".to_string(),
        };
        lines.push(format!("panel seating: {text}"));
    }
    let epic = string(campaign.get("epicId"));
    if let Some(epic_id) = epic {
        let epic_status = value
            .get("rows")
            .and_then(Value::as_array)
            .and_then(|rows| {
                rows.iter()
                    .find(|row| string(row.get("id")) == Some(epic_id))
            })
            .and_then(|row| {
                row.get("newestExecution")
                    .and_then(|execution| execution.get("idleStatus"))
                    .and_then(Value::as_str)
                    .or_else(|| string(row.get("status")))
            })
            .unwrap_or("unknown");
        lines.push(format!("epic {epic_id} · {epic_status} · campaign {phase}"));
    }
    for row in value
        .get("rows")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let id = string(row.get("id")).unwrap_or("?");
        if Some(id) == epic {
            continue;
        }
        lines.push(format!(
            "{}{}",
            campaign_row_line(row),
            super::routing::list_suffix(row.as_object().and_then(super::routing::latest))
        ));
        if let Some(flag) = row
            .as_object()
            .and_then(super::routing::latest)
            .and_then(Value::as_object)
            .and_then(|execution| super::execution_tool_flag(execution, now_ms))
        {
            lines.push(format!("  {flag}"));
        }
        if let Some(status) = row
            .get("newestExecution")
            .and_then(|execution| execution.get("idleStatus"))
            .and_then(Value::as_str)
        {
            lines.push(format!("  {status}"));
        }
        if let Some(summary) = super::unscored_settlement_summary(row.get("settledDelivery")) {
            lines.push(format!("  {}", summary.replace('\n', "\n  ")));
        }
    }
    let waits = value
        .get("fenceWaits")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|wait| {
            Some(prefrontal_core::work_graph::types::MintFenceWait {
                earlier: string(wait.get("waitsFor"))?
                    .strip_prefix('s')?
                    .parse()
                    .ok()?,
                later: string(wait.get("slice"))?.strip_prefix('s')?.parse().ok()?,
                shared_paths: wait
                    .get("sharedPaths")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect(),
            })
        })
        .collect::<Vec<_>>();
    lines.extend(super::fence_wait_summaries(&waits));
    let no_slices = lines.is_empty();
    if no_slices {
        lines.push("no slices yet".into());
    }
    if let Some(size) = string(campaign.get("foldSizeLine")) {
        lines.insert(0, size.to_string());
    }
    if include_header || no_slices {
        lines.insert(0, header);
    }
    if let Some(reason) = string(campaign.get("failureReason")) {
        lines.push(format!("failed: {reason}"));
    }
    if let Some(reason) = string(campaign.get("lastRefusalReason")) {
        lines.push(format!("last refusal: {reason}"));
    }
    lines.extend(spend_switch_lines(campaign));
    if let Some(hold) = string(campaign.get("routingHold")) {
        lines.push(hold.to_string());
    }
    // An owner's own park answer is what the parked campaign waits for.
    if let Some(wait) = string(campaign.get("waitsFor")) {
        lines.push(wait.to_string());
    }
    if let Some(attempts) = value.get("openAttempts") {
        let text = crate::athena_render::render_open_spec_attempts(attempts, now_ms as f64);
        if !text.is_empty() {
            lines.push(text);
        }
    }
    if let Some(withdrawals) = campaign.get("withdrawnRulings").and_then(Value::as_array) {
        for withdrawal in withdrawals {
            lines.push(format!(
                "ruling {}: withdrawn by {} at {} (campaign {})",
                withdrawal["rulingId"].as_str().unwrap_or("?"),
                withdrawal["withdrawnBy"].as_str().unwrap_or("?"),
                withdrawal["withdrawnAtMs"],
                withdrawal["campaignId"].as_str().unwrap_or("?")
            ));
        }
    }
    if let Some(detail) = value.get("specDetail") {
        let text = crate::athena_render::render_spec_detail(detail);
        if !text.is_empty() {
            lines.push(text);
        }
    }
    if let Some(spend) = value.get("spend").and_then(|v| {
        serde_json::from_value::<prefrontal_core::campaign::spend::CampaignSpend>(v.clone()).ok()
    }) {
        lines.push(spend.text());
    }
    if let Some(artifacts) = campaign.get("reviewArtifacts").and_then(Value::as_array) {
        if artifacts.is_empty() {
            lines.push("review artifacts: none exist yet".into());
        } else {
            lines.push("review artifacts:".into());
            lines.extend(
                artifacts
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string),
            );
        }
    }
    lines.join("\n")
}

/// Extend the campaign summary with findings from the store's ascending round list,
/// then page the combined text so the summary and findings share the reply budget.
pub fn page_spec_campaign_show(
    mut rendered: String,
    id: &str,
    rounds: &[prefrontal_core::campaign::SpecRoundRecord],
    offset: usize,
) -> Result<String, super::RenderError> {
    use crate::tool_result_pages::{self, ReaderOutcome};
    use prefrontal_core::campaign::SpecFinding;
    use std::fmt::Write as _;

    let mut entries = Vec::new();
    for round in rounds.iter().rev() {
        rendered.push('\n');
        entries.push(rendered.len());
        writeln!(rendered, "Review findings, round {}", round.round).unwrap();
        let Ok(mut findings) = serde_json::from_str::<Vec<SpecFinding>>(&round.findings_json)
        else {
            rendered
                .push_str("This round's findings were stored in a form prefrontal can't read.\n");
            continue;
        };
        if findings.is_empty() {
            rendered.push_str("The reviewers recorded no findings in this round.\n");
        }
        findings.sort_by_key(|finding| !finding.blocking);
        for finding in findings {
            entries.push(rendered.len());
            let finding_id = finding.id.as_deref().unwrap_or("—");
            let category = finding.category.token();
            let section = finding.section.as_deref().unwrap_or("—");
            let blocking = if finding.blocking {
                "blocking"
            } else {
                "non-blocking"
            };
            writeln!(
                rendered,
                "{finding_id} · {category} · {section} · {blocking}\n{}",
                finding.detail
            )
            .unwrap();
        }
    }
    match tool_result_pages::render(
        &rendered,
        offset,
        &entries,
        |offset| json!({"action": "show", "id": id, "delivery": "full", "offset": offset}),
    )
    .map_err(super::RenderError::invalid)?
    {
        ReaderOutcome::Text(text) => Ok(text),
        ReaderOutcome::Page(page) => Ok(tool_result_pages::page_text(&page)),
        ReaderOutcome::Record { .. } => {
            unreachable!("the page renderer returns only text or pages")
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn show_header_reports_ended_run_age_and_hold_instead_of_stale_activity() {
        for state in ["interrupted", "completed", "failed"] {
            let execution = serde_json::json!({
                "brocaRunEnded":{"runId":"run-old", "state":state, "sinceMs":1_000,
                    "heldSinceMs":1_000, "holdReason":"pending delivery"},
                "brocaRunActive":true,
                "modelStep":{"stepId":6,"attempt":2,"startedAtMs":1_000,"attemptStartedAtMs":1_000},
                "lastActivity":{"atMs":11_700_000}
            });
            let value = serde_json::json!({"runningTool":{"name":"bash", "startedAtMs":1_000}});
            assert_eq!(
                super::now_line(&value, execution.as_object().unwrap(), 11_701_000).unwrap(),
                format!("now: idle 3h 15m, run ended ({state}) and held: pending delivery")
            );
        }
    }

    #[test]
    fn interrupted_item_age_uses_its_execution_launch_not_creation_or_update() {
        let value = serde_json::json!({
            "item": {"id":"wi_age", "title":"Old slice", "status":"open", "createdAt":0,"updatedAt":7_200_000},
            "executions":[{"state":"interrupt", "launchedAtMs":3_600_000}],
        });
        assert_eq!(
            render_work_show(&value, 7_200_000).lines().next(),
            Some("wi_age · Old slice · open for 1h")
        );
    }

    #[test]
    fn show_header_running_age_uses_the_execution_start_not_the_item_creation() {
        let value = json!({
            "item": {"id":"wi_age", "title":"Old slice", "status":"open", "createdAt":DAY},
            "executions":[{"state":"running", "launchedAtMs":NOW - 3 * 60_000}],
        });
        let text = render_work_show(&value, NOW);
        assert_eq!(
            text.lines().next(),
            Some("wi_age · Old slice · running for 3m")
        );
    }

    fn campaign_slice() -> Value {
        json!({
            "item": {"id": "wi:ct_plan:1:s6", "title": "Later slice", "status": "open",
                "createdAt": NOW - (6 * 60 + 4) * 60_000, "updatedAt": NOW},
            "status": "open", "executions": [],
            "rounds": {"campaignID": "ct_plan", "phase": "dispatch", "roundsUsed": 1, "roundsCap": 2},
        })
    }

    fn launched_campaign_slice() -> Value {
        let mut value = campaign_slice();
        value["item"]["status"] = json!("in_progress");
        value["status"] = json!("in_progress");
        value["newestExecutionId"] = json!("bg_slice");
        value["executions"] = json!([{
            "backgroundTaskId": "bg_slice", "state": "running", "launchedAtMs": NOW - 32 * 60_000,
        }]);
        value
    }

    #[test]
    fn show_header_submitted_slice_is_delivered_without_a_duration() {
        let mut value = launched_campaign_slice();
        value["executions"][0]["state"] = json!("completed");
        value["deliveryExecutionId"] = json!("bg_slice");
        value["delivery"] =
            json!({"deliverySource": "worker_declared", "status": "completed", "sha": SHA});
        value["waiting_on_you"] = json!({"action": "review_and_settle", "blockingRow": "bg_slice"});
        let text = render_work_show_with_delivery(&value, NOW, Some("full"));
        assert_eq!(
            text.lines().next(),
            Some("wi:ct_plan:1:s6 · Later slice · delivered")
        );
    }

    #[test]
    fn show_header_does_not_label_newest_execution_delivered_for_an_older_declaration() {
        let mut value = launched_campaign_slice();
        value["executions"].as_array_mut().unwrap().insert(0, json!({
            "backgroundTaskId": "bg_older", "state": "completed", "launchedAtMs": NOW - 60 * 60_000,
        }));
        value["executions"][1]["state"] = json!("interrupt");
        value["deliveryExecutionId"] = json!("bg_older");
        value["delivery"] =
            json!({"deliverySource": "worker_declared", "status": "completed", "sha": SHA});
        value["waiting_on_you"] = json!({"action": "review_and_settle", "blockingRow": "bg_older"});
        let text = render_work_show_with_delivery(&value, NOW, Some("full"));
        assert_eq!(text.lines().next(), Some("wi:ct_plan:1:s6 · Later slice · in_progress for 32m · delivery bg_older (newest bg_slice)"));
    }

    #[test]
    fn show_header_running_slice_age_starts_at_launch() {
        let text = render_work_show(&launched_campaign_slice(), NOW);
        assert_eq!(
            text.lines().next(),
            Some("wi:ct_plan:1:s6 · Later slice · running for 32m")
        );
    }

    #[test]
    fn show_header_unlaunched_slice_age_starts_at_creation() {
        let text = render_work_show(&campaign_slice(), NOW);
        assert_eq!(
            text.lines().next(),
            Some("wi:ct_plan:1:s6 · Later slice · waiting for 6h 4m")
        );
    }

    use super::super::{render_scoped_list, render_work_show, render_work_show_with_delivery};
    use serde_json::{json, Value};

    #[test]
    fn recovery_history_lists_unreadable_paths_a_successful_revival_skipped() {
        let line = "\".cortexkit/internal-docs/x/files/build\" (unreadable: Permission denied (os error 13); fix: chmod -R u+rwX '/w/.cortexkit/internal-docs/x/files') [gitignored, skipped]";
        let execution = json!({"backgroundTaskId": "bg_revived", "brocaRecoveryHistory": {
            "interruptions": [], "hiccups": [],
            "contextOverflow": {"runId": "run_1", "handoff": "not shown", "unreadableIgnoredSkipped": [line]},
        }});
        let lines = super::recovery_history(execution.as_object().unwrap());
        assert_eq!(
            lines,
            vec![format!("History: bg_revived: context overflow preservation skipped unreadable gitignored paths (left on disk):\n{line}")]
        );
    }

    const DAY: i64 = 1_767_225_600_000;
    const NOW: i64 = DAY + 22 * 3_600_000 + 11 * 60_000;
    const SHA: &str = "abcdef0123456789abcdef0123456789abcdef01";

    #[test]
    fn active_run_header_prefers_a_newer_model_step_then_running_tool_then_fallback() {
        let mut value = json!({
            "item": {"id":"wi_tool", "title":"Tool wait", "status":"running"},
            "executions": [{"backgroundTaskId":"bg_tool", "state":"running", "brocaRunActive":true}],
            "runningTool": {"name":"bash_watch", "startedAtMs":NOW - 60_000, "keyArgument":"bash-worker"}
        });
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains("now: in tool bash_watch for 1m · bash-worker"),
            "{text}"
        );
        assert!(
            !text.contains("now: run active (no step reported)"),
            "{text}"
        );

        value["executions"][0]["modelStep"] = json!({
            "stepId":3, "attempt":1, "startedAtMs":NOW - 30_000,
            "attemptStartedAtMs":NOW - 30_000
        });
        let text = render_work_show(&value, NOW);
        assert!(text.contains("now: model step 3 running 30s"), "{text}");
        assert!(!text.contains("now: in tool"), "{text}");

        value["executions"][0]
            .as_object_mut()
            .unwrap()
            .remove("modelStep");
        value.as_object_mut().unwrap().remove("runningTool");
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains("now: run active (no step reported)"),
            "{text}"
        );
    }

    #[test]
    fn non_campaign_show_header_names_an_unfenced_checkout() {
        let value = json!({"item": {"id": "wi_plain", "title": "Plain item", "status": "open", "updatedAt": NOW}, "executions": []});
        assert_eq!(
            render_work_show(&value, NOW),
            "wi_plain · Plain item · open\nfile fence: none (any path in the checkout)"
        );
    }

    #[test]
    fn partial_show_header_distinguishes_unread_item_facts_from_known_facts() {
        let mut value = json!({"schema_version": 1, "requestedId": "bg_worker", "omitted": ["store projection exceeded 10s"]});
        assert_eq!(
            render_work_show_with_delivery(&value, NOW, Some("files")),
            "bg_worker couldn't be read just now (store projection exceeded 10s). That says nothing about the work itself: nothing is lost and nothing needs to be started again. Call work(show) again in a few seconds."
        );

        value["item"] = json!({"id": "wi_known", "title": "Known item", "status": "open"});
        let text = render_work_show(&value, NOW);
        assert!(
            text.starts_with(
                "wi_known · Known item · open\nfile fence: unknown (not read in time)\n"
            ),
            "{text}"
        );

        value["item"]["fileFence"] = json!(["src/known.rs"]);
        let text = render_work_show(&value, NOW);
        assert!(
            text.starts_with("wi_known · Known item · open\nfile fence: 1 paths: src/known.rs\n"),
            "{text}"
        );
    }

    #[test]
    fn show_header_renders_empty_and_short_file_fences() {
        let mut value = json!({"item": {"id": "wi_fence", "title": "Fence", "status": "open", "fileFence": null}});
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains("\nfile fence: none (any path in the checkout)"),
            "{text}"
        );

        value["item"]["fileFence"] = json!([]);
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains("\nfile fence: none (any path in the checkout)"),
            "{text}"
        );

        value["item"]["fileFence"] = json!(["src/", "Cargo.toml", "README.md"]);
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains("\nfile fence: 3 paths: src/, Cargo.toml, README.md"),
            "{text}"
        );
    }

    #[test]
    fn show_header_truncates_long_file_fences_except_for_files_and_full_delivery() {
        let paths = (0..10)
            .map(|index| format!("src/{index}/"))
            .collect::<Vec<_>>();
        let value = json!({"item": {"id": "wi_fence", "title": "Fence", "status": "open", "fileFence": paths}});

        let default = render_work_show(&value, NOW);
        assert!(default.contains("\nfile fence: 10 paths: src/0/, src/1/, src/2/, src/3/, src/4/, src/5/, src/6/, src/7/, +2 more"), "{default}");

        let full_list = (0..10)
            .map(|index| format!("src/{index}/"))
            .collect::<Vec<_>>()
            .join(", ");
        for mode in ["files", "full"] {
            let text = render_work_show_with_delivery(&value, NOW, Some(mode));
            assert!(
                text.contains(&format!("\nfile fence: 10 paths: {full_list}")),
                "{mode}: {text}"
            );
            assert!(!text.contains("+2 more"), "{mode}: {text}");
        }
    }

    #[test]
    fn work_show_reports_rust_build_seed_source_size_duration_and_skip_reason() {
        let mut value = composite();
        value["executions"][2]["buildOutputSeed"] = json!([
            "Rust build seed: seeded /worker/target from /primary/target via apfs: 1234 bytes, 9 entries in 25 ms (CoW shared blocks)",
            "Rust build seed: skipped: no Cargo debug profile output under /primary/target"
        ]);
        let text = render_work_show(&value, NOW);
        assert!(text.contains("bg_newest: Rust build seed: seeded /worker/target from /primary/target via apfs: 1234 bytes, 9 entries in 25 ms (CoW shared blocks)"), "{text}");
        assert!(
            text.contains("bg_newest: Rust build seed: skipped: no Cargo debug profile output"),
            "{text}"
        );
    }

    fn composite() -> Value {
        json!({
            "schema_version": 1, "state_version": 99, "generation": 4,
            "item": {"id": "wi_header", "title": "Readable header", "status": "done", "updatedAt": DAY},
            "deliveryExecutionId": "bg_older", "newestExecutionId": "bg_newest",
            "settledDelivery": {"policy": "verify_only", "integrated": true, "mergedRef": SHA, "provenanceRef": SHA, "acceptedRef": "refs/alfonso/accepted/bg_older", "workQuality": 88},
            "executions": [
                {"backgroundTaskId": "bg_oldest", "state": "completed", "pendingAsk": {"id": "ask_0", "question": "First question\nsecond line"}},
                {"backgroundTaskId": "bg_older", "state": "error", "failureDetail": "OLD FAILURE MUST NOT LEAK", "pendingAsk": {"id": "ask_1", "question": "Older question\nsecond line"}},
                {
                    "backgroundTaskId": "bg_newest", "state": "running", "substrate": "pi",
                    "model": "p/m", "variant": "v", "branch": "task/header", "launchedAtMs": DAY + 21 * 3_600_000,
                    "lastCommit": {"sha": SHA, "subject": "Header commit", "atMs": DAY},
                    "worktreeActivity": {"lastCommitAtMs": DAY + 8 * 3_600_000 + 8 * 60_000, "lastFileChangeAtMs": DAY + 8 * 3_600_000 + 11 * 60_000},
                    "pendingAsk": {"id": "ask_new", "question": "Newest question?"},
                    "lastActivity": {"atMs": NOW - 4_000},
                    "stallWatch": {"status": "possibly_stalled", "summary": "no changes since 14h ago"},
                    "failureDetail": "Retry refused",
                    "branchCommits": {"count": 2, "tip": SHA, "commits": [{"sha": SHA, "subject": "Header commit"}]},
                    "tail": {"text": "TAIL MUST NOT LEAK"}, "runningToolCall": {"name": "obsolete tool", "startedAtMs": DAY},
                    "cursor": "internal", "execution_generation": 3, "state_version": 99
                }
            ],
            "blockedOn": ["wi_a", "wi_b"], "children": {"done": 1, "total": 3},
            "rounds": {"campaignID": "ct_header", "phase": "dispatch", "roundsUsed": 2, "roundsCap": 3},
            "waiting_on_you": {"action": "answer_ask"}, "delivery": {"schema_version": 1, "generation": 1}
        })
    }

    #[test]
    fn show_header_open_ask_keeps_summary_and_prints_full_question_and_options() {
        let mut value = composite();
        value["executions"][2]["pendingAsk"] = serde_json::json!({
            "id":"ask_security", "question":"Relax the fence?\nSensitive context",
            "options":[{"label":"keep fence"},{"label":"relax fence"}]
        });
        let text = render_work_show(&value, NOW);
        assert!(text.contains("now: waiting on ask ask_security: \"Relax the fence?\" · options: keep fence | relax fence"), "{text}");
        assert!(text.starts_with("Question: Relax the fence?\nSensitive context\nOptions:\n- keep fence\n- relax fence"), "{text}");
    }

    #[test]
    fn show_header_pins_every_line_in_order() {
        let text = render_work_show(&composite(), NOW);
        assert_eq!(text, [
            "Question: Newest question?",
            "Question: Older question\nsecond line",
            "Question: First question\nsecond line",
            "settled · score 88 · merged at abcdef01 · delivery bg_older (newest bg_newest)",
            "wi_header · Readable header · running",
            "file fence: none (any path in the checkout)",
            "routing: p/m:v",
            "accepted delivery abcdef0123456789abcdef0123456789abcdef01 · ref refs/alfonso/accepted/bg_older",
            "worker bg_newest · pi · p/m (v) · branch task/header",
            "worker last commit 2026-01-01T08:08:00Z (14h 3m) \"Header commit\" · last file change 2026-01-01T08:11:00Z (14h)",
            "now: waiting on ask ask_new: \"Newest question?\"",
            "possibly stalled: no changes since 14h ago",
            "failed: Retry refused",
            "branch commits: 2, newest abcdef01 \"Header commit\"",
            "older ask ask_1 on bg_older (error): \"Older question\" (prompt bg_older to answer)",
            "now: waiting on ask ask_1: \"Older question\"",
            "older ask ask_0 on bg_oldest (completed): \"First question\" (prompt bg_oldest to answer)",
            "now: waiting on ask ask_0: \"First question\"",
            "blocked on wi_a, wi_b",
            "children 1/3 done",
            "campaign ct_header · dispatch · round 2/3",
        ].join("\n"));
    }

    #[test]
    fn show_header_marks_a_commit_core_made_for_the_worker() {
        let mark = crate::delivery_review::PRESERVED_COMMIT_MARK;
        let mut value = composite();
        assert!(!render_work_show(&value, NOW).contains(mark));
        let execution = &mut value["executions"][2];
        execution["lastCommit"]["preserved"] = json!(true);
        execution["branchCommits"]["commits"][0]["preserved"] = json!(true);
        let text = render_work_show(&value, NOW);
        assert_eq!(
            text.matches(&format!("\"Header commit\"{mark}")).count(),
            2,
            "{text}"
        );
    }

    #[test]
    fn show_header_uses_running_worktree_times_and_never_a_base_commit() {
        let mut value = composite();
        let execution = value["executions"][2].as_object_mut().unwrap();
        execution.remove("lastCommit");
        execution.get_mut("worktreeActivity").unwrap()["lastCommitAtMs"] = Value::Null;
        execution.remove("variant");
        execution.remove("stallWatch");
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains("\nworker bg_newest · pi · p/m · branch task/header\n"),
            "{text}"
        );
        assert!(
            text.contains(
                "\nworker commit: not observed · last file change 2026-01-01T08:11:00Z (14h)\n"
            ),
            "{text}"
        );
        assert!(!text.contains("\nlast commit"), "{text}");
        assert!(!text.contains("possibly stalled"), "{text}");
        value["executions"][2]["productivity"] = json!("no_edits_since_launch");
        assert!(render_work_show(&value, NOW)
            .contains("worker commit: not observed · last file change: none since launch"));
    }

    #[test]
    fn show_header_now_uses_transcript_running_tool_and_compact_duration() {
        let mut value = composite();
        value["executions"][2]
            .as_object_mut()
            .unwrap()
            .remove("pendingAsk");
        let mut running_value = value.clone();
        running_value["runningTool"] = json!({"name": "bash", "startedAtMs": DAY + 21 * 3_600_000, "keyArgument": "cargo nextest"});
        let text = render_work_show(&running_value, NOW);
        assert!(
            text.contains("now: in tool bash for 1h 11m · cargo nextest"),
            "{text}"
        );
        assert!(!text.contains("now: idle"), "{text}");
        let idle = render_work_show(&value, NOW);
        assert!(
            idle.contains("now: idle since 2026-01-01T22:10:56Z"),
            "{idle}"
        );
        assert!(!idle.contains("now: in tool"), "{idle}");
        value["executions"][2]["state"] = json!("error");
        assert!(render_work_show(&value, NOW).contains("wi_header · Readable header · done\n"));
    }

    #[test]
    fn show_header_reports_current_model_step_and_last_content_age() {
        let mut value = composite();
        value["executions"][2]
            .as_object_mut()
            .unwrap()
            .remove("pendingAsk");
        value["executions"][2]["modelStep"] = json!({
            "attempt": 2,
            "attemptStartedAtMs": NOW - 12 * 60_000,
            "lastContentAtMs": NOW - 3_000,
            "startedAtMs": NOW - 45 * 60_000,
            "stepId": 6,
        });
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains(
                "now: model step 6 running 45m (attempt 2, started 12m ago), last content 3s ago"
            ),
            "{text}"
        );

        value["executions"][2]["modelStep"]
            .as_object_mut()
            .unwrap()
            .remove("lastContentAtMs");
        let no_content = render_work_show(&value, NOW);
        assert!(
            no_content.contains(
                "now: model step 6 running 45m (attempt 2, started 12m ago), no content yet this attempt"
            ),
            "{no_content}"
        );
    }

    #[test]
    fn show_header_names_the_open_tool_call_of_a_running_step() {
        let mut value = composite();
        let execution = value["executions"][2].as_object_mut().unwrap();
        execution.remove("pendingAsk");
        execution.insert(
            "modelStep".into(),
            json!({
                "attempt": 0,
                "attemptStartedAtMs": NOW - 13 * 60_000,
                "lastContentAtMs": NOW - 13 * 60_000,
                "startedAtMs": NOW - 13 * 60_000,
                "stepId": 8,
            }),
        );
        value["runningTool"] = json!({
            "name": "bash", "startedAtMs": NOW - 13 * 60_000 - 500, "keyArgument": "cargo nextest"
        });
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains("now: in tool bash for 13m · cargo nextest"),
            "{text}"
        );

        value["executions"][2]["modelStep"]["startedAtMs"] = json!(NOW - 60_000);
        let newer_step = render_work_show(&value, NOW);
        assert!(
            newer_step.contains("now: model step 8 running 1m"),
            "{newer_step}"
        );
    }

    #[test]
    fn show_header_settled_stamped_and_undispatched_items_keep_the_item_line() {
        let mut value = json!({"item": {"id": "wi_settled", "title": "Closed", "status": "done", "createdAt": DAY},
            "executions": [], "settledDelivery": {"policy": "partial", "integrated": true, "mergedRef": SHA, "workQuality": 78, "leftOut": ["a", "b"]}});
        assert_eq!(render_work_show(&value, NOW), "settled · score 78 · partially integrated at abcdef01 · left out 2 path(s)\nwi_settled · Closed · done\nfile fence: none (any path in the checkout)\naccepted delivery not recorded");
        value["settledDelivery"]["leftOut"] = json!([]);
        value["settledDelivery"]["mergedWithChanges"] = json!(["a"]);
        assert!(render_work_show(&value, NOW)
            .starts_with("settled · score 78 · merged with changes at abcdef01\n"));
        value["settledDelivery"]["integrated"] = json!(false);
        assert_eq!(
            render_work_show(&value, NOW),
            "settled · score 78 · accepted, not merged\nwi_settled · Closed · done\nfile fence: none (any path in the checkout)\naccepted delivery not recorded"
        );
        value.as_object_mut().unwrap().remove("settledDelivery");
        value["stampedRef"] = json!(SHA);
        assert_eq!(
            render_work_show(&value, NOW),
            "stamped · merged at abcdef01\nwi_settled · Closed · done\nfile fence: none (any path in the checkout)"
        );
        value["stampedRef"] = json!("release/long-recorded-reference");
        assert!(render_work_show(&value, NOW)
            .starts_with("stamped · merged at release/long-recorded-reference\n"));
        value["stampedRef"] = json!("abc123456789");
        assert!(render_work_show(&value, NOW).starts_with("stamped · merged at abc123456789\n"));

        let blocked = json!({"item": {"id": "wi_blocked", "title": "Later slice", "status": "open", "createdAt": NOW},
            "executions": [], "blockedOn": ["wi_first"], "children": {"done": 0, "total": 0},
            "rounds": {"campaignID": "ct_plan", "phase": "dispatch", "roundsUsed": 1, "roundsCap": 2}});
        assert_eq!(render_work_show(&blocked, NOW), "wi_blocked · Later slice · waiting for 0s\nfile fence: none (any path in the checkout)\nblocked on wi_first\ncampaign ct_plan · dispatch · round 1/2");
        let consult = json!({"item": {"id": "wi_controller", "title": "Controller", "status": "open", "updatedAt": NOW},
            "rounds": {"consultID": "ct_consult", "phase": "error", "round": 2, "failureReport": "panel failed"}});
        assert_eq!(render_work_show(&consult, NOW), "wi_controller · Controller · open\nfile fence: none (any path in the checkout)\nconsult ct_consult · error · round 2 · panel failed");
    }

    #[test]
    fn settled_headers_keep_accepted_delivery_after_worktree_reclamation() {
        for (policy, integrated, summary) in [
            ("integrated", true, "merged at abcdef01"),
            (
                "partial",
                true,
                "partially integrated at abcdef01 · left out 1 path(s)",
            ),
            ("accept_unintegrated", false, "accepted, not merged"),
        ] {
            let accepted_ref =
                (policy != "integrated").then_some("refs/alfonso/accepted/bg_settled");
            let value = json!({
                "item": {"id": "wi_settled", "title": "Accepted", "status": "done"},
                "settledDelivery": {
                    "policy": policy, "integrated": integrated, "mergedRef": SHA,
                    "provenanceRef": "5555555555555555555555555555555555555555",
                    "acceptedRef": accepted_ref, "workQuality": 65,
                    "leftOut": if policy == "partial" { vec!["omitted.rs"] } else { vec![] }
                },
                "executions": [{"backgroundTaskId": "bg_settled", "state": "completed"}]
            });
            let text = render_work_show(&value, NOW);
            let kept_at =
                accepted_ref.map_or_else(String::new, |reference| format!(" · ref {reference}"));
            assert_eq!(text, format!("settled · score 65 · {summary}\nwi_settled · Accepted · done\nfile fence: none (any path in the checkout)\naccepted delivery 5555555555555555555555555555555555555555{kept_at}\nworker bg_settled"));
            assert!(!text.contains("no commit yet"), "{text}");
        }
    }

    #[test]
    fn settled_header_keeps_legacy_provenance_and_separates_worker_commit_status() {
        let mut value = composite();
        value["settledDelivery"] = json!({
            "policy": "integrated", "integrated": true, "mergedRef": SHA,
            "settledDelivery": "5555555555555555555555555555555555555555"
        });
        let text = render_work_show(&value, NOW);
        assert!(
            text.contains("accepted delivery 5555555555555555555555555555555555555555\n"),
            "{text}"
        );
        assert!(text.contains("\nworker last commit "), "{text}");
        assert!(!text.contains("no commit yet"), "{text}");
        value["executions"][2]
            .as_object_mut()
            .unwrap()
            .remove("lastCommit");
        let text = render_work_show(&value, NOW);
        assert!(text.contains("worker commit: not observed"), "{text}");
        assert!(!text.contains("no commit yet"), "{text}");
    }

    #[test]
    fn rejected_and_discarded_headers_do_not_claim_acceptance_or_missing_commits() {
        for (disposition, status) in [("reject", "open"), ("discard", "cancelled")] {
            let value = json!({
                "item": {"id": "wi_closed", "title": "Not accepted", "status": status},
                "executions": [{
                    "backgroundTaskId": "bg_closed", "state": "completed",
                    "deliveryDisposition": {"observation": {"disposition": disposition}, "reclaimState": "unavailable_or_reclaimed"}
                }]
            });
            let text = render_work_show(&value, NOW);
            assert_eq!(
                text,
                format!("wi_closed · Not accepted · {status}\nfile fence: none (any path in the checkout)\nworker bg_closed")
            );
            assert!(!text.contains("accepted delivery"), "{text}");
            assert!(!text.contains("no commit yet"), "{text}");
        }
    }

    #[test]
    fn show_orders_notice_removal_and_source_package_without_unreported_evidence_or_internal_records(
    ) {
        let mut value = composite();
        value["degradedNotice"] = json!("DEGRADED: fallback role");
        value["delivery"]["mutationEvidence"] = json!([]);
        value["executions"][2]["buildOutputRemoved"] =
            json!({"removedAt": NOW, "bytes": 512, "entries": [{"path": "target", "bytes": 512}]});
        value["deliveryReview"] =
            json!("FILE result.json\n{\"generation\": 1, \"schema_version\": 1}");
        let text = render_work_show(&value, NOW);
        // Open worker questions lead the view; the degraded notice opens the header after them.
        assert!(text.starts_with("Question: Newest question?"), "{text}");
        assert!(
            text.contains("\nDEGRADED: fallback role\nsettled · score 88"),
            "{text}"
        );
        assert_eq!(text.matches("DEGRADED: fallback role").count(), 1);
        assert!(text.ends_with("campaign ct_header · dispatch · round 2/3\nbuild output removed from bg_newest 0s ago: target (free disk space rose by about 512 B meanwhile; a revived task rebuilds it)\nFILE result.json\n{\"generation\": 1, \"schema_version\": 1}"), "{text}");
        let header = render_work_show(&composite(), NOW);
        for label in [
            "generation",
            "cursor",
            "state_version",
            "waiting_on_you",
            "schema_version",
            "execution_generation",
            "tail",
            "activity:",
            "OLD FAILURE MUST NOT LEAK",
        ] {
            assert!(!header.contains(label), "{label} leaked: {header}");
        }
    }

    #[test]
    fn list_asks_use_promptable_ids_and_truncate_only_the_first_line_at_110() {
        let question = format!("{}\nNEVER THE SECOND LINE", "q".repeat(120));
        let value = json!({"waiting_on_you": [
            {"kind": "answer_ask", "requestID": "ask_internal", "backgroundTaskId": "bg_internal", "promptId": "wi_question", "question": question},
            {"kind": "answer_ask", "requestID": "owner-loop-ct_owner-r1", "promptId": "ct_owner", "question": "Owner question?\nMore details"},
            {"kind": "answer_ask", "requestID": "clarify-ct_clarify-n1", "promptId": "ct_clarify", "question": "Clarify question?"}
        ]});
        let text = render_scoped_list(value.as_object().unwrap(), NOW);
        let expected_question = format!("wi_question: \"{}…\"", "q".repeat(109));
        assert_eq!(
            text.lines().collect::<Vec<_>>(),
            vec![
                "3 waiting on you",
                "",
                "WAITING ON YOU",
                &expected_question,
                "ct_owner: \"Owner question?\"",
                "ct_clarify: \"Clarify question?\""
            ]
        );
        assert!(!text.contains("ask_internal"));
        assert!(!text.contains("bg_internal"));
        assert!(!text.contains("SECOND LINE"));
        assert_eq!(
            render_scoped_list(json!({}).as_object().unwrap(), NOW),
            "No work items in scope."
        );
    }

    #[test]
    fn campaign_readiness_tokens_use_first_match_order() {
        let cases = [
            (
                json!({"status": "done", "strikeCancelled": true, "newestExecution": {"state": "running"}, "blockedOn": ["wi_dep"]}),
                "done",
            ),
            (
                json!({"status": "cancelled", "strikeCancelled": true, "newestExecution": {"state": "running"}}),
                "strike-cancelled (run wi_slice to re-arm)",
            ),
            (
                json!({"status": "cancelled", "newestExecution": {"state": "running"}}),
                "cancelled",
            ),
            (
                json!({"newestExecution": {"state": "running"}, "blockedOn": ["wi_dep"]}),
                "running",
            ),
            (json!({"newestExecution": {"state": "queued"}}), "running"),
            (json!({"newestExecution": {"state": "starting"}}), "running"),
            (json!({"newestExecution": {"state": "unbound"}}), "running"),
            (
                json!({"newestExecution": {"state": "completed", "finalized": false}, "blockedOn": ["wi_dep"]}),
                "delivered",
            ),
            (
                json!({"newestExecution": {"state": "completed", "finalized": true}, "blockedOn": ["wi_dep"]}),
                "rejected",
            ),
            (
                json!({"newestExecution": {"state": "error"}, "blockedOn": ["wi_dep"]}),
                "failed (error)",
            ),
            (
                json!({"newestExecution": {"state": "cancelled"}}),
                "failed (cancelled)",
            ),
            (
                json!({"newestExecution": {"state": "interrupt"}}),
                "failed (interrupt)",
            ),
            (
                json!({"blockedOn": ["wi_dep", "wi_other"]}),
                "blocked on wi_dep, wi_other",
            ),
            (json!({"newestExecution": null}), "ready"),
        ];
        for (mut row, token) in cases {
            // Only a row with a launched execution names its demand and model.
            let routing = if row.get("newestExecution").is_some_and(Value::is_object) {
                " · iq unknown · unknown"
            } else {
                ""
            };
            row["id"] = json!("wi_slice");
            row["title"] = json!("Slice title");
            let view = json!({"campaign": {"id": "ct_plan", "phase": "dispatch", "round": 2, "cap": 3, "epicId": "wi_epic"},
                "rows": [{"id": "wi_epic", "title": "Epic", "status": "open"}, row]});
            let expected =
                format!("ct_plan · dispatch · round 2/3\nepic wi_epic · open · campaign dispatch\nwi_slice · Slice title · {token}{routing}");
            assert_eq!(
                render_scoped_list(view.as_object().unwrap(), NOW),
                format!(
                    "epic wi_epic · open · campaign dispatch\nwi_slice · Slice title · {token}{routing}"
                ),
                "{view}"
            );
            assert_eq!(render_work_show(&view, NOW), expected, "{view}");
        }
        let premint = json!({"campaign": {"id": "ct_pre", "phase": "clarify", "round": 1, "cap": null, "epicId": null}, "rows": []});
        assert_eq!(
            render_scoped_list(premint.as_object().unwrap(), NOW),
            "ct_pre · clarify · round 1\nno slices yet"
        );
        assert_eq!(
            render_work_show(&premint, NOW),
            "ct_pre · clarify · round 1\nno slices yet"
        );
    }

    #[test]
    fn campaign_pause_marks_the_header_and_only_ready_slices() {
        let mut view = json!({
            "campaign":{"id":"ct_paused", "phase":"dispatch", "round":0, "cap":4, "epicId":"wi_epic", "paused":true},
            "rows":[
                {"id":"wi_epic", "status":"open"},
                {"id":"wi_ready", "title":"Ready slice", "status":"open", "blockedOn":[], "campaignPaused":true},
                {"id":"wi_blocked", "title":"Blocked slice", "status":"open", "blockedOn":["wi_ready"]},
                {"id":"wi_done", "title":"Settled slice", "status":"done"}
            ]
        });
        let rows = "epic wi_epic · open · campaign dispatch\nwi_ready · Ready slice · ready (campaign paused)\nwi_blocked · Blocked slice · blocked on wi_ready\nwi_done · Settled slice · done";
        assert_eq!(
            render_work_show(&view, NOW),
            format!("ct_paused · dispatch · paused · round 0/4\n{rows}")
        );
        assert_eq!(render_scoped_list(view.as_object().unwrap(), NOW), rows);

        view["campaign"].as_object_mut().unwrap().remove("paused");
        view["rows"][1]
            .as_object_mut()
            .unwrap()
            .remove("campaignPaused");
        let rows = "epic wi_epic · open · campaign dispatch\nwi_ready · Ready slice · ready\nwi_blocked · Blocked slice · blocked on wi_ready\nwi_done · Settled slice · done";
        assert_eq!(
            render_work_show(&view, NOW),
            format!("ct_paused · dispatch · round 0/4\n{rows}")
        );
        assert_eq!(render_scoped_list(view.as_object().unwrap(), NOW), rows);
    }

    #[test]
    fn parked_campaign_views_list_review_artifact_paths_and_say_when_none_exist() {
        let report =
            "/project/.cortexkit/prefrontal/task-outputs/consult-ct_parked/owner-loop-round-0.md";
        let parked = json!({
            "campaign": {"id": "ct_parked", "phase": "escalation_parked", "round": 0, "cap": null, "epicId": null,
                "reviewArtifacts": [report]},
            "rows": []
        });
        let expected = format!(
            "ct_parked · escalation_parked · round 0\nno slices yet\nreview artifacts:\n{report}"
        );
        assert_eq!(render_work_show(&parked, NOW), expected);
        assert_eq!(
            render_scoped_list(parked.as_object().unwrap(), NOW),
            expected
        );

        let no_files = json!({
            "campaign": {"id": "ct_parked", "phase": "owner_decision", "round": 0, "cap": null, "epicId": null,
                "reviewArtifacts": []},
            "rows": []
        });
        let expected_none =
            "ct_parked · owner_decision · round 0\nno slices yet\nreview artifacts: none exist yet";
        assert_eq!(render_work_show(&no_files, NOW), expected_none);
        assert_eq!(
            render_scoped_list(no_files.as_object().unwrap(), NOW),
            expected_none
        );

        let running = json!({
            "campaign": {"id": "ct_running", "phase": "fanout", "round": 1, "cap": 3, "epicId": null},
            "rows": []
        });
        assert_eq!(
            render_work_show(&running, NOW),
            "ct_running · fanout · round 1/3\nno slices yet"
        );
        assert_eq!(
            render_scoped_list(running.as_object().unwrap(), NOW),
            "ct_running · fanout · round 1/3\nno slices yet"
        );
    }

    #[test]
    fn failed_campaign_show_and_list_name_the_failure() {
        let reason = "MINT received an invalid slice plan: fence overlap: crates/a/tests/";
        let failed = json!({
            "campaign": {"id": "ct_failed", "phase": "failed", "round": -1, "cap": null, "epicId": null,
                "failureReason": reason},
            "rows": []
        });
        let expected = format!("ct_failed · failed · round -1\nno slices yet\nfailed: {reason}");
        assert_eq!(render_work_show(&failed, NOW), expected);
        assert_eq!(
            render_scoped_list(failed.as_object().unwrap(), NOW),
            expected
        );
    }
}

#[cfg(test)]
mod unreadable_seating_tests {
    use super::render_campaign_view;
    use serde_json::json;

    #[test]
    fn campaign_work_show_renders_unreadable_seating_as_unknown() {
        let view = json!({
            "campaign": {
                "id": "ct_unknown_seating",
                "phase": "fanout",
                "round": 1,
                "cap": 3,
                "seating": {"requested": null, "seated": null}
            },
            "rows": []
        });
        let rendered = render_campaign_view(view.as_object().unwrap(), true, 0);
        assert!(rendered.contains("panel seating: unknown"), "{rendered}");
        assert!(!rendered.contains("0 seated"), "{rendered}");
    }

    /// A campaign held on a pinned route shows the hold's line under its header.
    #[test]
    fn campaign_work_show_renders_a_pinned_route_hold() {
        let hold = "Waiting for anthropic-platform/claude-opus-5-5 until 2026-10-24T01:18:05Z: routing reports it unavailable (cooldown_active). The campaign resumes by itself.";
        let view = json!({
            "campaign": {"id": "ct_held", "phase": "synthesize", "round": 0, "cap": null,
                         "routingHold": hold},
            "rows": []
        });
        let rendered = render_campaign_view(view.as_object().unwrap(), true, 0);
        assert!(rendered.lines().any(|line| line == hold), "{rendered}");
    }
}

#[cfg(test)]
mod fence_wait_summary_tests {
    use super::render_campaign_view;
    use serde_json::{json, Value};

    fn overlapping_campaign() -> Value {
        let campaign_id = "ct_fa4e0000-0000-4000-8000-000000000024";
        let item = |slice| format!("wi:{campaign_id}:1:s{slice}");
        let rows = (1..=24)
            .map(|slice| {
                json!({
                    "id": item(slice),
                    "title": format!("Slice {slice}"),
                    "status": "open",
                    "blockedOn": (1..slice).map(item).collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        let waits = (1..=24)
            .flat_map(|later| {
                (1..later).map(move |earlier| {
                    json!({
                        "slice": format!("s{later}"),
                        "waitsFor": format!("s{earlier}"),
                        "sharedPaths": ["crates/occipital-lang/"]
                    })
                })
            })
            .collect::<Vec<_>>();
        json!({
            "campaign": {"id": campaign_id, "phase": "fanout", "round": 1},
            "rows": rows,
            "fenceWaits": waits
        })
    }

    #[test]
    fn campaign_show_overlap_summary_and_capped_blockers() {
        let view = overlapping_campaign();
        let text = render_campaign_view(view.as_object().unwrap(), true, 0);
        println!(
            "large campaign show: {} lines, {} bytes",
            text.lines().count(),
            text.len()
        );
        assert_eq!(text.lines().count(), 26, "{text}");
        assert_eq!(
            text.lines().last().unwrap(),
            "Mint ordered s1-s24 one after another because their fences all include crates/occipital-lang/. The plan did not order them."
        );
        for slice in 1..=24 {
            let state = match slice {
                1 => "ready".to_string(),
                2 => "blocked on s1".to_string(),
                3 => "blocked on s1, s2".to_string(),
                4 => "blocked on s1, s2, s3".to_string(),
                _ => format!("blocked on s1, s2, s3 and {} more", slice - 4),
            };
            assert_eq!(
                text.lines().nth(slice).unwrap(),
                format!("wi:ct_fa4e0000-0000-4000-8000-000000000024:1:s{slice} · Slice {slice} · {state}")
            );
        }
        assert!(!text.contains(" waits for "), "{text}");
    }

    #[test]
    fn campaign_show_mixed_overlap_groups_identical_shared_paths() {
        let view = json!({
            "campaign": {"id": "ct_mixed", "phase": "fanout", "round": 1},
            "rows": [],
            "fenceWaits": [
                {"slice": "s9", "waitsFor": "s3", "sharedPaths": ["c.rs", "b.rs"]},
                {"slice": "s2", "waitsFor": "s1", "sharedPaths": ["a.rs"]},
                {"slice": "s5", "waitsFor": "s3", "sharedPaths": ["b.rs", "c.rs"]},
                {"slice": "s3", "waitsFor": "s1", "sharedPaths": ["a.rs"]},
                {"slice": "s9", "waitsFor": "s5", "sharedPaths": ["b.rs", "c.rs"]}
            ]
        });
        let text = render_campaign_view(view.as_object().unwrap(), true, 0);
        assert_eq!(text.lines().skip(1).collect::<Vec<_>>(), [
            "Mint added 2 waits between 3 slices because their fences share a.rs. The plan did not order them.",
            "Mint ordered s3, s5 and s9 one after another because their fences all include b.rs and 1 more paths. The plan did not order them."
        ]);
    }

    #[test]
    fn slice_show_keeps_every_blocker_and_its_own_wait_details() {
        let campaign = overlapping_campaign();
        let row = &campaign["rows"][23];
        let waits = campaign["fenceWaits"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|wait| wait["slice"] == "s24")
            .cloned()
            .collect::<Vec<_>>();
        let view = json!({"item": row, "blockedOn": row["blockedOn"], "fenceWaits": waits});
        let text = super::render(&view, 0, false);
        let blockers = row["blockedOn"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_str().unwrap())
            .collect::<Vec<_>>()
            .join(", ");
        assert!(
            text.lines()
                .any(|line| line == format!("blocked on {blockers}")),
            "{text}"
        );
        let details = text
            .lines()
            .filter(|line| line.contains(" waits for "))
            .collect::<Vec<_>>();
        assert_eq!(details.len(), 23, "{text}");
        for (index, line) in details.iter().enumerate() {
            assert_eq!(*line, format!(
                "s24 waits for s{} because both fences include crates/occipital-lang/. Mint added this wait; the plan did not order these slices.", index + 1
            ));
        }
    }
}
