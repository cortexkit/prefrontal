//! Module-owned composition for host prompt effects.
//!
//! Effect producers keep the legacy `parts` array byte-for-byte so an older
//! bundle can continue applying its delivery formatter. The module adds a
//! parallel `composed_text` array for a current bundle to forward without
//! owning wording or completion-hint policy.

use crate::worktree::task_checkout::{parse_worktree, worktree_commits_ahead, worktree_git_output};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_record::TaskResultRecord;
use serde_json::{json, Map, Value};

pub(crate) mod path_history;

const RESEARCH_AGENTS: [&str; 2] = ["explore", "librarian"];
const ASK_PREFIX: &str = "Reply with `background_prompt(\"";
const ASK_SUFFIX: &str = "\", \"<your answer>\")`.";

pub fn work_surface_delivery_value(text: Option<&str>) -> Value {
    let Some(text) = text else { return Value::Null };
    crate::finalization_contract::declaration_value(text).unwrap_or(Value::Null)
}

fn work_surface_mutation_evidence(value: &Value) -> Option<Value> {
    let entries = value.get("mutation_evidence")?.as_array()?;
    Some(Value::Array(entries.iter().map(|entry| {
        if !entry.is_object() {
            return entry.clone();
        }
        let text = |key| entry.get(key).and_then(Value::as_str).unwrap_or_default().trim();
        let mut header = json!({
            "control": text("control"),
            "expectedRed": text("expected_red"),
            "capturedOutput": text("captured_output"),
            "appliedEvidence": text("applied_evidence"),
            "outcome": entry.get("outcome").and_then(Value::as_str).filter(|v| matches!(*v, "reddened" | "undefended" | "not_reached" | "hung")).unwrap_or_default(),
        });
        for (declared, served) in [("proof_id", "proofId"), ("obligation_id", "obligationId"), ("obligation_bindings", "obligationBindings")] {
            if let Some(value) = entry.get(declared) {
                header[served] = value.clone();
            }
        }
        header
    }).collect()))
}

fn work_surface_least_confident(value: &Value) -> Option<Value> {
    let entries = value.get("least_confident").and_then(Value::as_array)?;
    Some(Value::Array(
            entries
                .iter()
                .filter_map(Value::as_object)
                .map(|entry| {
                    json!({
                        "path": entry.get("path").and_then(Value::as_str).unwrap_or_default().trim(),
                        "hunkOrSymbol": entry.get("hunk_or_symbol").and_then(Value::as_str).unwrap_or_default().trim(),
                        "why": entry.get("why").and_then(Value::as_str).unwrap_or_default().trim(),
                    })
                })
                .collect(),
        ))
}

pub fn work_surface_delivery_header(text: Option<&str>) -> Value {
    let value = work_surface_delivery_value(text);
    if value.is_null() {
        return Value::Null;
    }
    let changed = value
        .get("changed_files")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let mut header = json!({
        "schema_version": 1,
        "sha": value.get("commit_sha").cloned().unwrap_or(Value::Null),
        "branch": value.pointer("/artifacts/branch").cloned().unwrap_or(Value::Null),
        "repoPath": value.pointer("/artifacts/repo_path").cloned().unwrap_or(Value::Null),
        "worktreePath": value.pointer("/artifacts/worktree_path").cloned().unwrap_or(Value::Null),
        "baseSha": value.pointer("/artifacts/base_sha").cloned().unwrap_or(Value::Null),
        "executionBinding": value.pointer("/artifacts/executionBinding").cloned().unwrap_or(Value::Null),
        "deliveryObserved": value.get("delivery_observed").cloned().unwrap_or(Value::Null),
        "deliverySource": value.get("delivery_source").cloned().unwrap_or_else(|| json!("worker_declared")),
        "declarationSource": value.get("declaration_source").cloned().unwrap_or_else(|| json!("text")),
        "completionArm": value.get("completion_arm").cloned().unwrap_or(Value::Null),
        "changedFileCount": changed,
        "verified": value.get("verified").cloned().unwrap_or_else(|| json!([])),
        "acceptanceSummary": value.get("notes").cloned().unwrap_or(Value::Null),
        "status": value.get("status").cloned().unwrap_or(Value::Null),
    });
    if let Some(evidence) = work_surface_mutation_evidence(&value) {
        header["mutationEvidence"] = evidence;
    }
    if let Some(confidence) = value
        .get("confidence")
        .and_then(Value::as_u64)
        .filter(|confidence| *confidence <= 100)
    {
        header["confidence"] = json!(confidence);
    }
    if let Some(least_confident) = work_surface_least_confident(&value) {
        header["leastConfident"] = least_confident;
    }
    if let Some(stray) = value
        .get("stray_dirty_paths")
        .or_else(|| value.get("strayDirtyPaths"))
        .and_then(Value::as_array)
    {
        let paths: Vec<Value> = stray
            .iter()
            .filter_map(Value::as_str)
            .map(|path| json!(path.trim()))
            .filter(|path| path.as_str().is_some_and(|value| !value.is_empty()))
            .collect();
        if !paths.is_empty() {
            header["strayDirtyPaths"] = Value::Array(paths);
        }
    }
    header
}

pub fn work_surface_delivery_projection(results: &[TaskResultRecord]) -> Value {
    let Some(newest) = results.last() else {
        return Value::Null;
    };
    let mut delivery = work_surface_delivery_header(newest.result_text.as_deref());
    if results.len() < 2 || !delivery.is_object() {
        return delivery;
    }
    let previous = work_surface_delivery_header(results[results.len() - 2].result_text.as_deref());
    let superseded_sha = previous
        .get("sha")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|sha| !sha.is_empty())
        .unwrap_or("unknown");
    let compact_sha = superseded_sha.chars().take(8).collect::<String>();
    delivery["revisionOrdinal"] = json!(results.len());
    delivery["supersedesSha"] = json!(superseded_sha);
    // A second declaration whose head is the head it claims to supersede is
    // not a revision: nothing was committed between them. Labelling it one,
    // beside gates copied from the first, read as "reviewed again and still
    // green" for a follow-up that never reached the model.
    let newest_sha = delivery
        .get("sha")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|sha| !sha.is_empty());
    if superseded_sha != "unknown" && newest_sha == Some(superseded_sha) {
        delivery["unchangedSinceSupersededSha"] = json!(true);
        delivery["revision"] = json!(format!(
                "declaration {} of this execution carries NO new commits: head is still {compact_sha}, the previous delivery's head; treat it as the previous delivery, not a revision",
                results.len()
            ));
        return delivery;
    }
    delivery["revision"] = json!(format!(
        "revision {} of this execution (supersedes {compact_sha})",
        results.len()
    ));
    delivery
}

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
        .map(crate::delivery::branch_commits_notice_line)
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
        if let Some(worktree) = crate::delivery::failure_notice_worktree_line(&task) {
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
        == Some(crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED)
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

/// How a run ended when its worker declared `blocked` or `failed`. The task
/// itself completed, but the worker says it did not do the work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredUnfinished {
    pub status: &'static str,
    /// The declaration's notes in one bounded line; empty when it has none.
    pub reason: String,
}

/// The unfinished end that a run's recorded result declares, or `None` when it
/// declares `completed` or nothing.
pub fn declared_unfinished(result_text: Option<&str>) -> Option<DeclaredUnfinished> {
    let declaration = crate::finalization_contract::mason_declaration_value(result_text?)?;
    let status = match declaration["status"].as_str()? {
        "blocked" => "blocked",
        "failed" => "failed",
        _ => return None,
    };
    // The contract gives the reason no field of its own; it is one of the notes.
    let notes = declaration["notes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|note| !note.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    Some(DeclaredUnfinished {
        status,
        reason: crate::task_lifecycle::work_session_items::sanitize_broca_text(&notes),
    })
}

/// The first words of [`declared_unfinished_header`] after the task's name. They
/// differ from the header of a run that failed on its own, because that one's
/// notice gets recovery advice added at delivery.
const DECLARED_END_MARKER: &str = "ended as ";

/// The completion header of a run whose worker declared it unfinished.
pub fn declared_unfinished_header(task_id: &str, declared: &DeclaredUnfinished) -> String {
    let status = declared.status;
    if declared.reason.is_empty() {
        format!(
            "Background task {task_id} {DECLARED_END_MARKER}{status}. The worker gave no reason."
        )
    } else {
        format!(
            "Background task {task_id} {DECLARED_END_MARKER}{status}: {}",
            declared.reason
        )
    }
}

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

pub fn work_execution_identity_line(
    execution_id: &str,
    work_item_id: Option<&str>,
    title: Option<&str>,
) -> String {
    let Some(work_item_id) = work_item_id else {
        return format!("Execution {execution_id}");
    };
    let title = title
        .filter(|title| !title.trim().is_empty())
        .map(|title| format!(" \"{}\"", format_work_item_title(title)))
        .unwrap_or_default();
    format!("Work {work_item_id}{title} — execution {execution_id}")
}

fn format_work_item_title(title: &str) -> String {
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
    let summary = commits.summary();
    let mut chars = summary.chars();
    let capitalized = chars
        .next()
        .map(|first| first.to_uppercase().collect::<String>() + chars.as_str())
        .unwrap_or_default();
    let preserved = commits
        .newest
        .iter()
        .filter(|(_, subject)| crate::worktree::is_preservation_commit_subject(subject))
        .map(|(sha, _)| {
            format!(
                " Unreviewed auto-preserve {sha}: saved working changes, not a reviewed delivery."
            )
        })
        .collect::<String>();
    format!("{capitalized}; review and settle them before relaunching, the work is not lost.{preserved}")
}

#[cfg(test)]
mod tests {
    use super::compose_effect_payload;
    use serde_json::{json, Value};

    fn composed_notice(title: Option<&str>, status: &str) -> String {
        let mut payload = json!({
            "source_task_id": "bg_123",
            "source_work_item_id": "wi_123",
            "parts": [{
                "type": "text",
                "text": format!("Background task bg_123 {status}.")
            }]
        });
        if let Some(title) = title {
            payload["source_work_item_title"] = Value::String(title.to_string());
        }
        let composed = compose_effect_payload("notify_parent", payload);
        composed["composed_text"][0].as_str().unwrap().to_string()
    }

    #[test]
    fn execution_identity_uses_the_same_title_limits_and_keeps_unlinked_execution_visible() {
        assert_eq!(
            super::work_execution_identity_line("bg_123", Some("wi_123"), None),
            "Work wi_123 — execution bg_123"
        );
        assert_eq!(
            super::work_execution_identity_line("bg_123", None, None),
            "Execution bg_123"
        );
        assert_eq!(
            super::work_execution_identity_line("bg_123", Some("wi_123"), Some(&"界".repeat(101))),
            format!("Work wi_123 \"{}…\" — execution bg_123", "界".repeat(99))
        );
    }

    #[test]
    fn completion_notice_shows_the_stored_work_item_title() {
        assert_eq!(
            composed_notice(Some("Check delivery"), "finished (completed)"),
            "Work wi_123 \"Check delivery\" finished (completed).\nReview the delivery with work(\"show\", id=wi_123)"
        );
    }

    #[test]
    fn a_worker_that_declares_blocked_or_failed_is_announced_with_its_reason() {
        use super::{declared_unfinished, declared_unfinished_header};
        let result = |declaration: Value| {
            format!(
                "Stopped.\n<alfonso_background_result>{declaration}</alfonso_background_result>"
            )
        };
        for status in ["blocked", "failed"] {
            let text = result(serde_json::json!({
                "status": status, "changed_files": [], "commit_sha": "",
                "notes": ["The schema file is missing.\nIt was never committed.", " ", "Commit it and retry."],
            }));
            let declared = declared_unfinished(Some(&text)).unwrap();
            let header = declared_unfinished_header("bg_123", &declared);
            let status_and_reason = header.strip_prefix("Background task bg_123 ").unwrap();
            assert!(status_and_reason.starts_with(&format!("ended as {status}: ")));
            // `composed_notice` ends its header with a period.
            let notice = composed_notice(
                Some("Check delivery"),
                status_and_reason.trim_end_matches('.'),
            );
            assert_eq!(
                notice,
                format!("Work wi_123 \"Check delivery\" ended as {status}: The schema file is missing. It was never committed. Commit it and retry.\nReview the delivery with work(\"show\", id=wi_123)")
            );
        }
        let long = result(serde_json::json!({
            "status": "blocked", "changed_files": [], "notes": ["x".repeat(5_000)],
        }));
        let header =
            declared_unfinished_header("bg_123", &declared_unfinished(Some(&long)).unwrap());
        assert!(header.len() < 400, "{}", header.len());
        let silent = result(serde_json::json!({"status": "blocked", "changed_files": []}));
        assert_eq!(
            declared_unfinished_header("bg_123", &declared_unfinished(Some(&silent)).unwrap()),
            "Background task bg_123 ended as blocked. The worker gave no reason."
        );
        let done = result(serde_json::json!({"status": "completed", "changed_files": []}));
        assert_eq!(declared_unfinished(Some(&done)), None);
        assert_eq!(declared_unfinished(Some("plain text")), None);
    }

    #[test]
    fn completion_notice_names_the_refused_execution() {
        let notice = composed_notice(
            Some("Check delivery"),
            "failed (routing_launch_refused: no_route)",
        );
        assert_eq!(
            notice,
            "Work wi_123 \"Check delivery\" — execution bg_123 failed (routing_launch_refused: no_route)."
        );
        assert!(composed_notice(None, "finished (failed)")
            .starts_with("Work wi_123 — execution bg_123 finished (failed)."));
    }

    #[test]
    fn completion_notice_sanitizes_title_markup_and_newlines() {
        assert_eq!(
            composed_notice(
                Some("Check <output>\n\"now\" and `tick`"),
                "failed (stalled)"
            ),
            "Work wi_123 \"Check ‹output> 'now' and 'tick'\" — execution bg_123 failed (stalled)."
        );
    }

    #[test]
    fn completion_notice_caps_long_titles_with_an_ellipsis() {
        let title = "t".repeat(120);
        let notice = composed_notice(Some(&title), "failed (cancelled)");
        let displayed = notice
            .split_once("Work wi_123 \"")
            .unwrap()
            .1
            .split_once('"')
            .unwrap()
            .0;
        assert_eq!(displayed.chars().count(), 100);
        assert!(displayed.ends_with('…'));
        assert_eq!(
            notice,
            format!(
                "Work wi_123 \"{}…\" — execution bg_123 failed (cancelled).",
                "t".repeat(99)
            )
        );
    }

    #[test]
    fn completion_notice_omits_missing_titles() {
        assert_eq!(
            composed_notice(None, "finished (completed)"),
            "Work wi_123 finished (completed).\nReview the delivery with work(\"show\", id=wi_123)"
        );
    }
}
