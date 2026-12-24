//! The text of the notices that tell an agent how its worker ended.

use crate::delivery_review::declaration::work_surface_delivery_value;
use crate::worktree::task_checkout::{parse_worktree, worktree_commits_ahead, worktree_git_output};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::{Map, Value};

const RESEARCH_AGENTS: [&str; 2] = ["explore", "librarian"];

const ASK_PREFIX: &str = "Reply with `background_prompt(\"";

const ASK_SUFFIX: &str = "\", \"<your answer>\")`.";

pub fn current_run_delivery(
    result: &prefrontal_core::manager::task_record::TaskResultRecord,
    run_started_at: i64,
) -> bool {
    result.snapshotted_at >= run_started_at
        && work_surface_delivery_value(result.result_text.as_deref())["delivery_source"]
            != "system_cancellation"
        && result
            .result_text
            .as_deref()
            .is_some_and(|text| !text.trim().is_empty())
}

/// Failure notices can wait behind a disconnected or busy host while reclaim
/// saves dirt and a retry launches. Refresh those observations at delivery; the
/// old attempt's failure remains historical, but its recovery advice must be current.
pub fn refresh_terminal_failure_payload(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    payload: &mut Value,
) -> Result<(), String> {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::work_graph::store::WorkGraphStore;
    let Some(task_id) = payload.get("source_task_id").and_then(Value::as_str) else {
        return Ok(());
    };
    let legacy_failure = payload
        .pointer("/parts/0/text")
        .and_then(Value::as_str)
        .is_some_and(|text| text.contains(&format!("Background task {task_id} failed (")));
    if payload.get("terminal_failure").is_none() && !legacy_failure {
        return Ok(());
    }
    let Some(task) = store.get_task(task_id).map_err(|error| error.to_string())? else {
        return Ok(());
    };
    let snapshot = payload.get("terminal_failure").cloned().unwrap_or_else(|| {
        // Older recorded failures predate the refresh metadata. Only remove
        // recognizable recovery lines; never reinterpret arbitrary notice text.
        let text = payload.pointer("/parts/0/text").and_then(Value::as_str).unwrap_or("");
        let notice = text.lines().filter(|line| line.starts_with("The task branch ") || line.starts_with("worktree holds ") || line.starts_with("a prior generation produced"))
            .collect::<Vec<_>>().join("\n");
        let advice = text.lines().find(|line| line.starts_with("No delivery was declared,") || *line == "The output was not captured." || *line == "Inspect the delivery with work(show).")
            .unwrap_or("");
        serde_json::json!({"run_started_at":task.started_at.unwrap_or(task.time_created), "notice":notice, "recovery_advice":advice})
    });
    if snapshot["run_started_at"].as_i64() != Some(task.started_at.unwrap_or(task.time_created)) {
        return Ok(());
    }
    let commits = crate::delivery_review::task_record_branch_commits(&task);
    let mut notice = commits
        .as_ref()
        .map(branch_commits_notice_line)
        .unwrap_or_else(|| {
            "Current branch commits were not observed; inspect work(show) for retained work.".into()
        });
    // A complete earlier declaration is durable evidence, unlike an old count
    // of worktree edits. Preserve that evidence when replacing the branch snapshot.
    if let Some(prior) = snapshot["notice"].as_str().and_then(|text| {
        text.lines()
            .find(|line| line.starts_with("a prior generation produced"))
    }) {
        notice = format!("{prior}\n{notice}");
    } else if matches!(
        task.terminal_reason.as_deref(),
        Some(
            "zombie_start"
                | "initial_prompt_undelivered"
                | "session_error"
                | "declared_uncommitted"
        )
    ) {
        if let Some(worktree) = failure_notice_worktree_line(&task) {
            notice = format!("{worktree}\n{notice}");
        }
    }
    let item_id = store
        .work_item_for_execution(task_id)
        .map_err(|error| error.to_string())?;
    let newer = if let Some(item) = item_id.as_deref() {
        let executions = store.executions(item).map_err(|error| error.to_string())?;
        executions
            .iter()
            .position(|id| id == task_id)
            .and_then(|index| {
                executions
                    .last()
                    .filter(|id| *id != &executions[index])
                    .cloned()
            })
    } else {
        None
    };
    let advice = if let Some(newer) = newer {
        format!("Newer attempt {newer} already exists for {}; do not relaunch from this old failure notice. Inspect work(show) for the newer attempt.", item_id.as_deref().unwrap_or(task_id))
    } else if task.terminal_reason.as_deref()
        == Some(prefrontal_core::manager::provider_policy::PROVIDER_POLICY_REFUSAL)
    {
        prefrontal_core::manager::provider_policy::ProviderPolicyRefusal::from_task(&task)
            .zip(item_id.as_deref())
            .map(|(refusal, item)| {
                // A plain retry reuses the item's pin, so the advice depends on it.
                let pin = store
                    .get_item(item)
                    .ok()
                    .flatten()
                    .and_then(|item| item.model_pin);
                refusal.retry_advice(
                    item,
                    crate::llm_runner_consumer::refused_send_input(&task),
                    pin.as_deref(),
                )
            })
            .unwrap_or_else(|| {
                "Relaunch on a different provider; the same provider refused this input.".into()
            })
    } else if task.terminal_reason.as_deref()
        == Some(crate::worker_run_limits::PROVIDER_QUOTA_EXHAUSTED)
    {
        snapshot["recovery_advice"]
            .as_str()
            .unwrap_or("Inspect work(show) for quota recovery advice.")
            .to_string()
    } else {
        let result = store
            .get_result(task_id)
            .map_err(|error| error.to_string())?;
        let current = result.is_some_and(|result| {
            current_run_delivery(&result, task.started_at.unwrap_or(task.time_created))
        });
        if current {
            "A current-run delivery is recorded; inspect work(show) before retrying.".into()
        } else {
            "No current-run delivery was declared for this attempt; inspect the retained work with work(show) before retrying.".into()
        }
    };
    let Some(parts) = payload.get_mut("parts").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    if let Some(text) = parts
        .iter_mut()
        .find_map(|part| part.get_mut("text").filter(|text| text.is_string()))
    {
        let mut body = text.as_str().unwrap().to_string();
        for key in ["notice", "recovery_advice"] {
            if let Some(old) = snapshot[key].as_str().filter(|old| !old.is_empty()) {
                body = body.replacen(&format!("\n{old}"), "", 1);
            }
        }
        *text = Value::String(append_completion_hint(
            &body,
            &format!("{notice}\n{advice}"),
        ));
        payload["terminal_failure"] = snapshot;
        payload["terminal_failure"]["notice"] = Value::String(notice);
        payload["terminal_failure"]["recovery_advice"] = Value::String(advice);
        // A payload may already have been composed by another dispatch layer.
        payload.as_object_mut().unwrap().remove("composed_text");
    }
    Ok(())
}

/// Add module-composed text to a host effect without changing legacy parts.
pub fn compose_effect_payload(effect_type: &str, mut payload: Value) -> Value {
    let Some(object) = payload.as_object_mut() else {
        return payload;
    };
    let Some(parts) = object.get("parts").and_then(Value::as_array) else {
        return payload;
    };

    let mut text = parts
        .iter()
        .filter_map(|part| {
            let part = part.as_object()?;
            (part.get("type").and_then(Value::as_str) == Some("text"))
                .then(|| part.get("text").and_then(Value::as_str).map(str::to_owned))?
        })
        .collect::<Vec<_>>();
    let text_part_count = parts
        .iter()
        .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
        .count();
    if text.len() != text_part_count {
        return payload;
    }

    compose_completion_text(effect_type, object, &mut text);
    for item in &mut text {
        *item = compose_ask_instructions(item);
    }
    object.insert(
        "composed_text".to_string(),
        Value::Array(text.into_iter().map(Value::String).collect()),
    );
    payload
}

fn compose_completion_text(effect_type: &str, payload: &Map<String, Value>, text: &mut [String]) {
    if effect_type != "notify_parent" {
        return;
    }
    compose_worker_completion_text(payload, text, &|_| true);
}

pub(crate) fn completion_notice_text_with_tools(
    payload: &Value,
    served: &dyn Fn(&str) -> bool,
) -> String {
    let Some(object) = payload.as_object() else {
        return String::new();
    };
    let mut text = object
        .get("parts")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|part| part.get("text").and_then(Value::as_str).map(str::to_owned))
        .collect::<Vec<_>>();
    compose_worker_completion_text(object, &mut text, served);
    let parts = text
        .iter()
        .map(|item| serde_json::json!({"type": "text", "text": compose_ask_instructions(item)}))
        .collect::<Vec<_>>();
    prefrontal_core_store::inbox::legacy_payload_text(
        &serde_json::json!({ "parts": parts }).to_string(),
    )
}

pub fn worker_completion_header(task_id: &str, verb: &str, reason: &str) -> String {
    format!("Background task {task_id} {verb} ({reason}).")
}

/// The first words of [`crate::delivery::declared_unfinished_header`] after the task's name. They
/// differ from the header of a run that failed on its own, because that one's
/// notice gets recovery advice added at delivery.
pub const DECLARED_END_MARKER: &str = "ended as ";

/// Rewrite a worker completion's text parts for the reader: name the work item,
/// keep the execution on failures, and add a `work("show")` pointer for a finished task.
fn compose_worker_completion_text(
    payload: &Map<String, Value>,
    text: &mut [String],
    served: &dyn Fn(&str) -> bool,
) {
    use crate::fetch_plan::head_text_tools::HeadText;
    let Some(source_task_id) = payload.get("source_task_id").and_then(Value::as_str) else {
        return;
    };
    if source_task_id.is_empty() {
        return;
    }

    let marker = format!("Background task {source_task_id} ");
    if !text.iter().any(|part| part.contains(&marker)) {
        return;
    }
    let display_id = payload
        .get("source_work_item_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("wi_sk_{source_task_id}"));
    let title = payload
        .get("source_work_item_title")
        .and_then(Value::as_str)
        .filter(|title| !title.trim().is_empty())
        .map(format_work_item_title);
    let work_label = title
        .map(|title| format!("Work {display_id} \"{title}\" "))
        .unwrap_or_else(|| format!("Work {display_id} "));
    let failure_label = format!("{work_label}— execution {source_task_id} ");
    let source_agent = payload
        .get("source_agent")
        .and_then(Value::as_str)
        .map(str::to_lowercase);
    let finished_marker = format!("{marker}finished (");
    let declared_marker = format!("{marker}{DECLARED_END_MARKER}");
    let failed_marker = format!("{marker}failed (");
    let legacy_failed_marker = format!("{marker}finished (failed)");
    let hint = text
        .iter()
        .any(|part| part.contains(&finished_marker) || part.contains(&declared_marker))
        .then(|| {
            HeadText::CompletionPointer.when_available(served, || {
                if source_agent
                    .as_deref()
                    .is_some_and(|agent| RESEARCH_AGENTS.contains(&agent))
                {
                    format!("Read the result with work(\"show\", id={display_id})")
                } else {
                    format!("Review the delivery with work(\"show\", id={display_id})")
                }
            })
        });

    for part in text.iter_mut() {
        let label = if part.contains(&failed_marker) || part.contains(&legacy_failed_marker) {
            &failure_label
        } else {
            &work_label
        };
        *part = part.replace(&marker, label);
    }
    if let Some(hint) = hint {
        for part in text.iter_mut() {
            *part = part.replace("\nInspect the delivery with work(show).", "");
        }
        if !text.iter().any(|part| part.contains(&hint)) {
            if let Some(last) = text.last_mut() {
                *last = append_completion_hint(last, &hint);
            }
        }
    }
}

pub fn format_work_item_title(title: &str) -> String {
    use prefrontal_core::wakes::render::sanitize_wake_value;

    let sanitized = sanitize_wake_value(title);
    let mut chars = sanitized.chars();
    let prefix: String = chars.by_ref().take(100).collect();
    if chars.next().is_some() {
        let mut clipped: String = sanitized.chars().take(99).collect();
        clipped.push('…');
        clipped
    } else {
        prefix
    }
}

fn append_completion_hint(text: &str, hint: &str) -> String {
    const CLOSING: &str = "\n</system-reminder>";
    match text.rfind(CLOSING) {
        Some(index) => format!("{}\n{hint}{}", &text[..index], &text[index..]),
        None => format!("{text}\n{hint}"),
    }
}

fn compose_ask_instructions(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(prefix_index) = rest.find(ASK_PREFIX) {
        output.push_str(&rest[..prefix_index]);
        let after_prefix = &rest[prefix_index + ASK_PREFIX.len()..];
        let Some(id_end) = after_prefix.find('"') else {
            output.push_str(&rest[prefix_index..]);
            return output;
        };
        let id = &after_prefix[..id_end];
        let tail = &after_prefix[id_end..];
        let valid_id = (id.starts_with("bg_") || id.starts_with("ct_"))
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
        if valid_id && tail.starts_with(ASK_SUFFIX) {
            output.push_str(&format!(
                "Reply with `work(action=\"prompt\", id=\"{id}\", prompt=\"<your answer>\")`."
            ));
            rest = &tail[ASK_SUFFIX.len()..];
        } else {
            output.push_str(ASK_PREFIX);
            rest = after_prefix;
        }
    }
    output.push_str(rest);
    output
}

/// Summarize recoverable work without claiming that a clean or missing worktree contains work.
/// Status and history are independent evidence: if one Git read fails, the other can still keep a
/// dirty or committed deliverable from being described as a total loss.
pub fn failure_notice_worktree_line(task: &ManagerTaskRecord) -> Option<String> {
    let worktree = parse_worktree(task)?;
    let changed_files = worktree_git_output(&worktree, &["status", "--porcelain"]).map(|status| {
        status
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count()
    });
    let commits_ahead = worktree_commits_ahead(&worktree);
    if changed_files.is_none() && commits_ahead.is_none() {
        return None;
    }
    let changed_files = changed_files.unwrap_or(0);
    let commits_ahead = commits_ahead.unwrap_or(0);
    if changed_files == 0 && commits_ahead == 0 {
        return None;
    }
    Some(format!(
        "worktree holds {changed_files} changed files / {commits_ahead} commits ahead of base at {}; committed work is on {} in {}; uncommitted changes are kept in that worktree and auto-preserved on reclaim (if the branch is removed, retained ref {})",
        worktree.path, worktree.branch, worktree.repo_root, crate::worktree::reclaimed_delivery_ref(&task.background_task_id)
    ))
}

/// The failure-notice sentence naming a task branch's commits, capitalized to start a line.
pub fn branch_commits_notice_line(commits: &crate::delivery_review::TaskBranchCommits) -> String {
    let summary = commits.summary_marking("");
    let mut chars = summary.chars();
    let capitalized = chars
        .next()
        .map(|first| first.to_uppercase().collect::<String>() + chars.as_str())
        .unwrap_or_default();
    let preserved = commits
        .newest
        .iter()
        .filter(|commit| commit.preserved)
        .map(|commit| {
            format!(
                " Unreviewed auto-preserve {}: saved working changes, not a reviewed delivery.",
                commit.sha
            )
        })
        .collect::<String>();
    format!("{capitalized}; review and settle them before relaunching, the work is not lost.{preserved}")
}
