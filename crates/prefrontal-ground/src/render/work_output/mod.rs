//! Views of a wait on background tasks and of a prompt sent to one.
//!
//! The caller reads the task facts first. These operations only turn them into
//! text and don't read files or call other services.

use std::path::Path;

use chrono::{DateTime, SecondsFormat};
use prefrontal_core::ask::AskRequest;
use prefrontal_core::effects::{store::EffectStore, types::EffectStatus};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

use crate::clock::age_since;

pub const OP_RENDER_WAIT: &str = "work.render_wait";
pub const OP_RENDER_PROMPT: &str = "work.render_prompt";

const DEFAULT_WAIT_TIMEOUT_MS: i64 = 120_000;
const MAX_WAIT_TIMEOUT_MS: i64 = 600_000;
const WAIT_POLL_INTERVAL_MS: i64 = 1_000;

pub fn handles(method: &str) -> bool {
    matches!(method, OP_RENDER_WAIT | OP_RENDER_PROMPT)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderError {
    pub code: &'static str,
    pub message: String,
}

impl RenderError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
}

pub fn dispatch(method: &str, input: &Value) -> Result<Value, RenderError> {
    match method {
        OP_RENDER_WAIT => render_wait(input),
        OP_RENDER_PROMPT => Ok(json!({ "rendered_text": render_prompt(input)? })),
        other => Err(RenderError {
            code: "unknown_method",
            message: format!("unknown method '{other}'"),
        }),
    }
}

/// Answer views read durable receipts, not the host's cached `delivered` label.
pub fn dispatch_with_store(
    method: &str,
    input: &Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, RenderError> {
    let mut input = input.clone();
    if method == OP_RENDER_PROMPT && input["view"] == "answered" {
        let task_id = input["task_id"].as_str().unwrap_or("");
        input["answer_receipt"] =
            match store
                .latest_answered_ask_for_task(task_id)
                .map_err(|error| {
                    RenderError::invalid(format!("answer receipt lookup failed: {error}"))
                })? {
                Some(ask) => answer_receipt(store, &ask)?,
                None => json!({"state": "unknown"}),
            };
    }
    dispatch(method, &input)
}

/// A consumption claim and an armed intent are not delivery evidence.
pub fn answer_receipt(store: &AlfonsoCoreStore, ask: &AskRequest) -> Result<Value, RenderError> {
    let error =
        |error: String| RenderError::invalid(format!("answer receipt lookup failed: {error}"));
    let mut receipt = json!({"ask_id": ask.request_id, "answer": ask.answer, "state": "pending"});
    for prefix in ["ask-answer-", "parent-answer-"] {
        let intent = store
            .get_intent(&format!("{prefix}{}", ask.request_id))
            .map_err(|e| error(e.to_string()))?;
        let Some(intent) = intent else {
            continue;
        };
        receipt["state"] = json!(match intent.status {
            EffectStatus::Completed => "delivered",
            EffectStatus::Terminal => "refused",
            EffectStatus::WaitingOnRun => {
                receipt["run_id"] = json!(intent.waiting_run_id());
                "accepted_into_run"
            }
            EffectStatus::SentPending | EffectStatus::OutcomeUnknown => {
                let admitted = match ask.task_id.as_deref() {
                    Some(task_id) => store
                        .get_task(task_id)
                        .map_err(|e| error(e.to_string()))?
                        .and_then(|task| task.substrate_run_json)
                        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                        .and_then(|state| state["pending_answer_ids"].as_array().cloned())
                        .is_some_and(|ids| {
                            ids.iter()
                                .any(|id| id.as_str() == Some(intent.effect_id.as_str()))
                        }),
                    None => false,
                };
                if admitted {
                    "queued"
                } else {
                    "pending"
                }
            }
            EffectStatus::NotSent | EffectStatus::Superseded => "pending",
        });
        receipt["reason"] = json!(intent.terminal_reason.or(intent.error_code));
        return Ok(receipt);
    }
    if store
        .ask_wire_projection(ask)
        .map_err(|e| error(e.to_string()))?["resolution"]
        == "answered_delivered"
    {
        receipt["state"] = json!("delivered");
    }
    Ok(receipt)
}

pub fn answer_receipt_text(receipt: &Value) -> String {
    let id = receipt["ask_id"].as_str().unwrap_or("unknown");
    match receipt["state"].as_str().unwrap_or("unknown") {
        "accepted_into_run" => format!("answered ask {id}; accepted into run {}; core waits for this run's delivery accounting, do not resend", receipt["run_id"].as_str().unwrap_or("(id unavailable)")),
        "delivered" => format!("answered ask {id}; delivered"),
        "queued" => format!("answered ask {id}; queued behind the worker's running turn; delivery pending. The worker may re-ask before it lands. Core recovery confirms delivery or retries the same send id; an exhausted delivery is reported as refused"),
        "pending" => format!("answered ask {id}; queued; delivery pending. Core's answer-delivery sweep retries until accepted; no delivery receipt yet"),
        "refused" => format!("answered ask {id}; delivery refused ({})", receipt["reason"].as_str().unwrap_or("delivery failed")),
        _ => format!("ask {id}; delivery unknown; no durable answer receipt found"),
    }
}

pub fn state_after(input: &Value) -> Result<Value, RenderError> {
    let task_ids = input
        .get("task_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| RenderError::invalid("work.render_wait requires task_ids array"))?;
    let requested_timeout = input["timeout_ms"]
        .as_i64()
        .unwrap_or(DEFAULT_WAIT_TIMEOUT_MS);
    let timeout = requested_timeout.min(MAX_WAIT_TIMEOUT_MS);
    let started = input["wait_started_at_ms"]
        .as_i64()
        .ok_or_else(|| RenderError::invalid("work.render_wait requires wait_started_at_ms"))?;
    let visible = input
        .get("visible")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut cursors = Vec::new();
    let mut resume_ids = Vec::new();
    let mut remaining_ids = Vec::new();
    let mut terminal_count = 0usize;
    for (index, id_value) in task_ids.iter().enumerate() {
        let id = id_value.as_str().unwrap_or("");
        let entry = visible
            .iter()
            .find(|entry| entry.get("id").and_then(Value::as_str) == Some(id));
        let task = entry
            .and_then(|entry| entry.get("task"))
            .filter(|task| task.is_object());
        let task_status = task.map(status).unwrap_or("not_found");
        let source = entry
            .and_then(|entry| entry.get("source"))
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let terminal = is_terminal(task_status);
        let resume_required = task.is_some_and(|task| needs_explicit_resume(task, source));
        if terminal {
            terminal_count += 1;
        } else if task.is_some() {
            remaining_ids.push(id.to_string());
        }
        if resume_required {
            resume_ids.push(id.to_string());
        }
        cursors.push(json!({
            "id": id,
            "index": index,
            "status": task_status,
            "source": source,
            "terminal": terminal,
            "resume_required": resume_required,
        }));
    }
    let decision = if terminal_count > 0 {
        "terminal"
    } else if !resume_ids.is_empty() {
        "resume"
    } else if input["interruption"] == "user_message" {
        "user_message"
    } else if input["interruption"] == "aborted" {
        "aborted"
    } else {
        let now = input["now_ms"].as_i64().unwrap_or(started);
        if now.saturating_sub(started) >= timeout {
            "timeout"
        } else {
            "wait"
        }
    };
    Ok(json!({
        "decision": decision,
        "wait": {
            "requested_timeout_ms": requested_timeout,
            "timeout_ms": timeout,
            "poll_interval_ms": WAIT_POLL_INTERVAL_MS,
            "started_at_ms": started,
            "deadline_ms": started.saturating_add(timeout),
        },
        "cursors": cursors,
        "resume_ids": resume_ids,
        "remaining_ids": remaining_ids,
    }))
}

fn research_pages(input: &Value, bytes: usize, lines: usize) -> Result<Value, RenderError> {
    use crate::tool_result_pages as pages;
    let mut input = input.clone();
    let offset = crate::tool_result_pages::offset(&input).map_err(RenderError::invalid)?;
    let Some(visible) = input.get_mut("visible").and_then(Value::as_array_mut) else {
        return Ok(input);
    };
    for entry in visible {
        let Some(task) = entry.get_mut("task").filter(|task| task.is_object()) else {
            continue;
        };
        if task["researchRequest"] != true {
            continue;
        }
        let Some(answer) = task["researchResult"].as_str() else {
            continue;
        };
        if offset == 0 && pages::fits_text(answer, bytes, lines) {
            continue;
        }
        let id = task["id"].as_str().unwrap_or("");
        let source = match task.get("researchResultPath") {
            // A worker may have no checkout copy even though work(show) can page the answer.
            Some(Value::Null) => Value::Null,
            Some(Value::String(path)) => json!({"path": path}),
            _ => json!({"path": format!(
                "{}/{}.md",
                crate::sidekick_answers::DIRECTORY,
                id.strip_prefix("wi_").unwrap_or(id)
            )}),
        };
        let page = pages::page_fitting(
            answer,
            offset,
            &[],
            source,
            |end| json!({"action":"show", "id":id, "offset":end}),
            |page| {
                pages::fits_text(&page.to_string(), bytes, lines)
                    && pages::fits_text(&pages::page_text(page), bytes, lines)
            },
        )
        .map_err(RenderError::invalid)?;
        task["researchResult"] = json!(page.to_string());
    }
    Ok(input)
}

fn render_wait(input: &Value) -> Result<Value, RenderError> {
    use crate::tool_result_pages as pages;
    let mut frame = input.clone();
    let mut answers = 0;
    for entry in frame
        .get_mut("visible")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if entry["task"]["researchRequest"] == true && entry["task"]["researchResult"].is_string() {
            entry["task"]["researchResult"] = json!("");
            answers += 1;
        }
    }
    if answers == 0 {
        return render_wait_inner(input);
    }
    // Measure the actual summary and headings, rather than assuming a fixed
    // overhead per task. Multiple answers share the remaining text budget.
    let frame = render_wait_inner(&frame)?;
    let frame = frame["rendered_text"].as_str().unwrap_or_default();
    let overhead = frame.len();
    let result_count = input["result_count"].as_u64().unwrap_or(1).max(1) as usize;
    let frame_bytes = input["result_frame_bytes"].as_u64().unwrap_or(0) as usize;
    let total_budget = pages::MAX_MODEL_VISIBLE_BYTES.saturating_sub(frame_bytes) / result_count;
    let budget = total_budget.saturating_sub(overhead) / answers;
    let frame_lines = input["result_frame_lines"].as_u64().unwrap_or(0) as usize;
    let total_lines = pages::MAX_MODEL_VISIBLE_LINES.saturating_sub(frame_lines) / result_count;
    let lines = total_lines.saturating_sub(pages::text_lines(frame)) / answers;
    let paged = research_pages(input, budget, lines)?;
    let result = render_wait_inner(&paged)?;
    if result["rendered_text"]
        .as_str()
        .is_some_and(|text| !pages::fits_text(text, total_budget, total_lines))
    {
        return Err(RenderError::invalid(
            "this result is too large to return even without its answers; wait on fewer ids at once",
        ));
    }
    Ok(result)
}

fn render_wait_inner(input: &Value) -> Result<Value, RenderError> {
    let task_ids = input
        .get("task_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| RenderError::invalid("work.render_wait requires task_ids array"))?;
    if task_ids.is_empty() {
        return Ok(
            json!({ "rendered_text": "Error: task_ids array is required and must not be empty." }),
        );
    }
    let ids = task_ids
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    let bash_ids = ids
        .iter()
        .copied()
        .filter(|id| is_bash_task_id(id))
        .collect::<Vec<_>>();
    if !bash_ids.is_empty() {
        return Ok(json!({ "rendered_text": format!(
            "Wrong tool: background_wait only accepts Fonso background task IDs (bg_...). You passed AFT bash job ID(s). Use bash_status for bash jobs, or wait for the bash completion reminder.\nbash task IDs: {}",
            bash_ids.join(", ")
        ) }));
    }
    let visible = input
        .get("visible")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let forbidden = visible
        .iter()
        .filter(|entry| entry["kind"] == "forbidden")
        .filter_map(|entry| entry["id"].as_str())
        .collect::<Vec<_>>();
    if !forbidden.is_empty() {
        return Ok(json!({ "rendered_text": format!(
            "Background task ID(s) are not visible from the current session.\nforbidden: {}",
            forbidden.join(", ")
        ) }));
    }
    if let Some(message) = visible
        .iter()
        .find(|entry| entry["kind"] == "missing_session")
        .and_then(|entry| entry["message"].as_str())
    {
        return Ok(json!({ "rendered_text": message }));
    }
    let known = visible
        .iter()
        .filter(|entry| entry["kind"] == "visible")
        .filter_map(|entry| entry["id"].as_str())
        .collect::<Vec<_>>();
    let unknown = visible
        .iter()
        .filter(|entry| entry["kind"] == "not_found")
        .filter_map(|entry| entry["id"].as_str())
        .collect::<Vec<_>>();
    if known.is_empty() && ids.iter().any(|id| id.starts_with("wi_sk_")) {
        return Ok(
            json!({ "rendered_text": format!("Unknown research handle(s): {}", ids.join(", ")) }),
        );
    }
    if known.is_empty() {
        return Ok(json!({ "rendered_text": format!(
            "No Fonso background tasks found for the provided task_ids. background_wait only accepts Fonso background task IDs (bg_...).\nprovided: {}",
            ids.join(", ")
        ) }));
    }
    if !unknown.is_empty() {
        return Ok(json!({ "rendered_text": format!(
            "Unknown Fonso background task ID(s). background_wait requires all provided non-bash IDs to resolve before waiting.\nknown: {} · unknown: {}\nremaining: {}",
            known.join(", "),
            unknown.join(", "),
            ids.join(", ")
        ) }));
    }

    let state = state_after(input)?;
    let decision = state["decision"].as_str().unwrap_or("wait");
    let remaining = state["remaining_ids"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    let now = input["now_ms"]
        .as_i64()
        .ok_or_else(|| RenderError::invalid("work.render_wait requires integer now_ms"))?;
    let text = match decision {
        "resume" => {
            let resume = state["resume_ids"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>();
            Some(format!(
                "Worker(s) are not alive: their runtime stopped (e.g. an OpenCode restart) and they were recovered as detached. They will never complete on their own. Resume each with work(action=\"prompt\", id=...) (omit prompt for the default resume nudge), then wait again, or cancel it with work(action=\"cancel\", id=...).\nneeds resume: {}{}",
                resume.join(", "),
                if remaining.is_empty() {
                    String::new()
                } else {
                    format!("\nremaining: {}", remaining.join(", "))
                }
            ))
        }
        "terminal" => Some(render_wait_terminal(input, &ids, &remaining, now)),
        "user_message" => {
            let label = if remaining.len() == 1 {
                "task still running"
            } else {
                "tasks still running"
            };
            let listed = if remaining.is_empty() {
                String::new()
            } else {
                format!(" ({})", remaining.join(", "))
            };
            Some(format!(
                "wait interrupted because you sent a message; {} {}{} · completion notifications will still arrive · use work show to re-check",
                remaining.len(), label, listed
            ))
        }
        "timeout" | "aborted" => Some(render_wait_progress(
            input,
            &ids,
            &remaining,
            now,
            decision == "timeout",
            decision == "aborted",
        )),
        _ => None,
    };
    if let Some(text) = text {
        Ok(json!({ "rendered_text": text, "state_after": state }))
    } else {
        let deadline = state["wait"]["deadline_ms"].as_i64().unwrap_or(now);
        let wait_for = WAIT_POLL_INTERVAL_MS.min(deadline.saturating_sub(now).max(1));
        Ok(json!({
            "wait_for_ms": wait_for,
            "continuation": {
                "wait_started_at_ms": state["wait"]["started_at_ms"],
                "deadline_ms": state["wait"]["deadline_ms"],
                "cursors": state["cursors"],
            },
            "state_after": state,
        }))
    }
}

#[cfg(test)]
mod result_page_tests {
    use super::*;

    #[test]
    fn work_wait_shares_one_budget_across_large_sidekick_answers() {
        let answer = "évidence \"quoted\"\n".repeat(10_000);
        let ids = ["wi_sk_one", "wi_sk_two", "wi_sk_three"];
        let visible = ids.iter().map(|id| json!({"id":id,"kind":"visible","source":"research","task":{
            "id":id,"researchRequest":true,"status":"completed","researchResult":answer,
            "researchResultPath":format!(".cortexkit/sidekick-answers/{}.md", id.strip_prefix("wi_").unwrap())
        }})).collect::<Vec<_>>();
        let input = json!({"task_ids":ids,"visible":visible,"timeout_ms":0,"wait_started_at_ms":100,"now_ms":100});
        let reply = render_wait(&input).unwrap();
        let text = reply["rendered_text"].as_str().unwrap();
        assert!(text.len() <= crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
        let first = text
            .lines()
            .filter(|line| line.starts_with('{'))
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(first.len(), ids.len());
        for (i, page) in first.into_iter().enumerate() {
            let mut joined = page["text"].as_str().unwrap().to_owned();
            let mut next = page["next"].clone();
            while !next.is_null() {
                let input = json!({"task_ids":[ids[i]],"visible":[visible[i]],"offset":next["offset"],"timeout_ms":0,"wait_started_at_ms":100,"now_ms":100});
                let reply = render_wait(&input).unwrap();
                let text = reply["rendered_text"].as_str().unwrap();
                assert!(text.len() <= crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
                let page: Value = serde_json::from_str(text.rsplit_once('\n').unwrap().1).unwrap();
                assert_eq!(page["offset"], joined.len());
                joined.push_str(page["text"].as_str().unwrap());
                next = page["next"].clone();
            }
            assert_eq!(joined, answer);
        }
    }

    #[test]
    fn work_wait_reserves_budget_for_outer_controller_blocks() {
        let answer = "saved answer line\n".repeat(10_000);
        let mut combined = String::new();
        for id in ["wi_sk_first", "wi_sk_second"] {
            let input = json!({"task_ids":[id],"visible":[{"id":id,"kind":"visible","source":"research","task":{
                "id":id,"researchRequest":true,"status":"completed","researchResult":answer
            }}],"result_count":2,"result_frame_bytes":29,"timeout_ms":0,"wait_started_at_ms":100,"now_ms":100});
            let result = render_wait(&input).unwrap();
            if !combined.is_empty() {
                combined.push_str("\n\n");
            }
            combined.push_str(&format!(
                "{id}:\n{}",
                result["rendered_text"].as_str().unwrap()
            ));
        }
        assert!(combined.len() <= crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
    }

    #[test]
    fn work_wait_model_budget_preserves_research_continuation() {
        use crate::tool_result_pages as pages;
        let id = "wi_sk_one";
        for answer in ["x\n".repeat(2001), "é".repeat(25_601)] {
            let mut input = json!({"task_ids":[id],"visible":[{"id":id,"kind":"visible","source":"research","task":{
                "id":id,"researchRequest":true,"status":"completed","researchResult":answer
            }}],"timeout_ms":0,"wait_started_at_ms":100,"now_ms":100});
            let first = render_wait(&input).unwrap();
            let shown = first["rendered_text"].as_str().unwrap();
            assert!(pages::fits(shown, pages::MAX_MODEL_VISIBLE_BYTES));
            let page: Value = serde_json::from_str(shown.rsplit_once('\n').unwrap().1).unwrap();
            assert_eq!(page["next"]["action"], "show");
            assert_eq!(page["next"]["id"], id);
            input["offset"] = page["next"]["offset"].clone();
            let second = render_wait(&input).unwrap();
            let rest: Value = serde_json::from_str(
                second["rendered_text"]
                    .as_str()
                    .unwrap()
                    .rsplit_once('\n')
                    .unwrap()
                    .1,
            )
            .unwrap();
            assert_eq!(
                format!(
                    "{}{}",
                    page["text"].as_str().unwrap(),
                    rest["text"].as_str().unwrap()
                ),
                answer
            );
        }
    }
}

fn render_wait_terminal(input: &Value, ids: &[&str], remaining: &[&str], now_ms: i64) -> String {
    let visible = input.get("visible").and_then(Value::as_array);
    let terminal = visible
        .into_iter()
        .flatten()
        .filter(|entry| {
            entry
                .get("task")
                .is_some_and(|task| task.is_object() && is_terminal(status(task)))
        })
        .collect::<Vec<_>>();
    let blocks = terminal
        .iter()
        .filter_map(|entry| entry.get("task").filter(|task| task.is_object()))
        .map(|task| format_background_task_block(task, entry_source(task, visible), now_ms, false))
        .collect::<Vec<_>>();
    join_wait_sections(
        format!("{} waited · {} terminal", ids.len(), terminal.len()),
        blocks,
        remaining,
    )
}

fn entry_source<'a>(task: &Value, visible: Option<&'a Vec<Value>>) -> &'a str {
    let id = task["id"].as_str();
    visible
        .into_iter()
        .flatten()
        .find(|entry| entry["id"].as_str() == id)
        .and_then(|entry| entry["source"].as_str())
        .unwrap_or("unknown")
}

fn render_wait_progress(
    input: &Value,
    ids: &[&str],
    remaining: &[&str],
    now_ms: i64,
    timeout: bool,
    aborted: bool,
) -> String {
    let visible = input.get("visible").and_then(Value::as_array);
    let blocks = ids
        .iter()
        .filter_map(|id| {
            let entry = visible?
                .iter()
                .find(|entry| entry["id"].as_str() == Some(id))?;
            let task = entry.get("task").filter(|task| task.is_object())?;
            Some(format_background_task_block(
                task,
                entry["source"].as_str().unwrap_or("unknown"),
                now_ms,
                !is_terminal(status(task)),
            ))
        })
        .collect::<Vec<_>>();
    let terminal = visible
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.get("task").filter(|task| task.is_object()))
        .filter(|task| is_terminal(status(task)))
        .count();
    let mut header = format!("{} waited · {} terminal", ids.len(), terminal);
    if timeout {
        header.push_str(" · timeout");
    }
    if aborted {
        header.push_str(" · aborted");
    }
    join_wait_sections(header, blocks, remaining)
}

fn join_wait_sections(header: String, blocks: Vec<String>, remaining: &[&str]) -> String {
    let mut sections = vec![header];
    if !blocks.is_empty() {
        sections.push(blocks.join("\n\n"));
    }
    if !remaining.is_empty() {
        sections.push(format!("remaining: {}", remaining.join(", ")));
    }
    sections.join("\n\n")
}

fn format_background_task_block(
    task: &Value,
    source: &str,
    now_ms: i64,
    show_progress: bool,
) -> String {
    let task_status = status(task);
    if task["researchRequest"] == true {
        let id = task["id"].as_str().unwrap_or("");
        let progress = crate::sidekick_task_progress::suffix(&task["researchTasks"]);
        let context = task["researchAsker"]
            .as_str()
            .map_or_else(String::new, |asker| {
                let question = task["researchQuestion"].as_str();
                format!(
                    "\n{}",
                    prefrontal_core_store::sidekick_progress::describe_sidekick_request(
                        asker, question
                    )
                )
            });
        let pause = task
            .get("researchPauses")
            .and_then(Value::as_array)
            .filter(|pauses| !pauses.is_empty())
            .map_or_else(String::new, |pauses| {
                format!(
                    "\n{}",
                    prefrontal_core_store::sidekick_progress::describe_sidekick_pauses(pauses)
                )
            });
        return if is_terminal(task_status) {
            let checkout_path = task["researchResultPath"]
                .as_str()
                .filter(|path| Path::new(path).starts_with(crate::sidekick_answers::DIRECTORY))
                .map(|path| format!(" · {path}"))
                .unwrap_or_default();
            format!(
                "{id}  SIDEKICK {}{progress}{checkout_path}{context}\n{}",
                task_status.to_uppercase(),
                task["researchResult"]
                    .as_str()
                    .unwrap_or("No research answer available.")
            )
        } else {
            let answers = if let Some(answers) = task["researchResult"].as_str() {
                format!("\n\nAnswered so far:\n{answers}")
            } else if task["researchTasks"]
                .as_array()
                .is_some_and(|tasks| tasks.iter().any(|task| task["state"] == "answered"))
            {
                format!("\nRead the answers that are already there with work(action=\"show\", id=\"{id}\").")
            } else {
                String::new()
            };
            format!("{id}  SIDEKICK still running{context}{pause}{progress}{answers}")
        };
    }
    let finalized = !task["finalizedAt"].is_null();
    let mut header = vec![
        task["id"].as_str().unwrap_or("").to_string(),
        task["agent"].as_str().unwrap_or("").to_string(),
        format!(
            "{}{}",
            task_status.to_uppercase(),
            if finalized { "+FINALIZED" } else { "" }
        ),
    ];
    if let Some(timing) = task_timing(task, now_ms) {
        header.push(timing);
    }
    let id = task["id"].as_str().unwrap_or("");
    let mut lines = vec![
        header.join("  "),
        format!("  {}", nonempty(task, "description").unwrap_or(id)),
    ];
    if let Some(action) = task_action(task, source) {
        lines.push(format!("  {action}"));
    }
    if let Some(progress) = task_progress(task, now_ms, show_progress) {
        lines.push(format!("  {progress}"));
    }
    if let Some(error) = nonempty(task, "error") {
        lines.push(format!("  error: {}", inline_text(error, 200)));
    }
    let hydration = task["worktree"]["hydrationErrors"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();
    if !hydration.is_empty() {
        lines.push(format!(
            "  hydration errors: {}",
            inline_text(&hydration.join("; "), 200)
        ));
    }
    if let Some(path) = nonempty(task, "outputFilePath") {
        lines.push(format!("  output: {path}"));
    }
    if is_terminal(task_status) && !finalized {
        lines.push("  not finalized".to_string());
    }
    lines.join("\n")
}

fn task_timing(task: &Value, now_ms: i64) -> Option<String> {
    let completed = task["completedAt"].as_i64();
    let duration = task["startedAt"]
        .as_i64()
        .map(|started| age_since(completed.unwrap_or(now_ms), started));
    match status(task) {
        status if is_terminal(status) => {
            let parts = [
                duration.map(|duration| format!("ran {duration}")),
                completed.map(|completed| format!("{} ago", age_since(now_ms, completed))),
            ];
            let parts = parts.into_iter().flatten().collect::<Vec<_>>();
            (!parts.is_empty()).then(|| parts.join(", "))
        }
        "running" | "stalled_suspect" => duration.map(|duration| format!("{duration} elapsed")),
        "pending" => task["queuedAt"]
            .as_i64()
            .map(|queued| format!("{} queued", age_since(now_ms, queued))),
        _ => None,
    }
}

fn task_action(task: &Value, source: &str) -> Option<String> {
    if let Some(question) = nonempty(&task["awaitingParent"], "question") {
        let id = nonempty(&task["awaitingParent"], "requestID")
            .map(|id| format!(", id=\"{id}\""))
            .unwrap_or_default();
        return Some(format!(
            "awaiting parent: {} · answer via work(action=\"prompt\"{id})",
            inline_text(question, 200)
        ));
    }
    let worktree = if task["worktree"].is_object() {
        " · worktree active"
    } else {
        ""
    };
    if needs_explicit_resume(task, source) {
        return Some(format!("needs resume: work(action=\"prompt\"){worktree}"));
    }
    nonempty(task, "sessionID")?;
    match status(task) {
        "running" | "stalled_suspect" if source == "live" => {
            Some(format!("steerable: work(action=\"prompt\"){worktree}"))
        }
        "completed" | "error" if task["finalizedAt"].is_null() => {
            Some("followup: work(action=\"prompt\")".to_string())
        }
        _ => None,
    }
}

fn task_progress(task: &Value, now_ms: i64, show: bool) -> Option<String> {
    let progress = &task["progress"];
    let mut parts = Vec::new();
    if show {
        if let Some(session) = nonempty(task, "sessionState") {
            parts.push(format!("session: {session}"));
        }
        if task["awaitingParent"].is_null() {
            if let Some(last) = progress["lastUpdate"].as_i64() {
                parts.push(format!("last activity {} ago", age_since(now_ms, last)));
            }
        }
    }
    if let Some(calls) = progress["toolCalls"].as_i64().filter(|calls| *calls > 0) {
        parts.push(format!("tool calls: {calls}"));
    }
    (!parts.is_empty()).then(|| parts.join(" · "))
}

/// A worker whose runtime stopped never completes on its own. One that waits
/// for its parent's answer continues with that answer instead.
fn needs_explicit_resume(task: &Value, source: &str) -> bool {
    source == "detached"
        && task["awaitingParent"].is_null()
        && matches!(status(task), "pending" | "running" | "stalled_suspect")
        && task["resumeAllowed"] != false
        && matches!(
            task["taskState"].as_str(),
            Some("detached_pending" | "detached_running")
        )
}

fn render_prompt(input: &Value) -> Result<String, RenderError> {
    match input["view"].as_str().unwrap_or("") {
        "continuation" => Ok(format!(
            "<background-task-continuation>\nThe primary Fonso session explicitly chose to resume or continue this background task and did not provide extra instructions.\n\nContinue from the existing session context and complete the requested follow-up. If this is an mason worktree task and you make changes, commit them on the task branch and include the new commit_sha in the final result.\n\nTask: {}\n</background-task-continuation>",
            input["description"].as_str().unwrap_or("")
        )),
        "prompted" => {
            let task_id = input["task_id"].as_str().unwrap_or("");
            let action = input["action"].as_str().unwrap_or("");
            let status = input["status"].as_str().unwrap_or("");
            let has_session = input["has_session"] == true;
            if let Some(wait) = input["accountWait"].as_str() {
                return Ok(format!("{task_id} {wait}"));
            }
            if input["delivery"] == "quota_stop_notice" {
                // The prompt was refused; the worker's completion
                // notice owns the quota facts and recovery advice.
                return Ok(format!("{task_id} prompt not delivered: routing refused it for lack of quota on the pinned model. One completion notice follows with the reset time and how to continue; sending the prompt again does not help."));
            }
            // A startup steer is durably queued, not delivered and not refused. Keep this
            // receipt distinct from a slow follow-up preflight that has not been claimed.
            if input["delivery"] == "queued_until_resume" {
                return Ok(format!("{task_id} prompt queued; delivers with the owner's work(resume) turn"));
            }
            if input["delivery"] == "queued_slot" {
                let model = input["model"].as_str().unwrap_or("model");
                let position = input["position"].as_u64().unwrap_or(1);
                return Ok(format!("{task_id} queued: waiting for a {model} slot, position {position}; nothing delivered yet, do not resend"));
            }
            if action == "queued" || input["delivery"] == "queued_startup" {
                return Ok(format!("{task_id} prompt queued; delivers after the worker's first turn starts"));
            }
            // A `starting` receipt means the module answered inside its reply
            // budget while the prompt's preflight (session status, worktree,
            // transcript baseline) is still running: nothing has been claimed
            // or dispatched, and the preflight may still refuse. Rendering that
            // as accepted would tell the caller a delivery happened when none
            // may.
            let state = input["state"].as_str().unwrap_or("");
            if state == "starting" {
                return Ok(format!(
                    "{task_id} {action} starting · preflight continuing in background (reply budget reached); nothing delivered yet; a failure will arrive as a notice, re-read with work(show) for its eventual state",
                    action = action.replace('_', "-")
                ));
            }
            // A `delivery_pending` steer is held by core, which delivers it later without
            // the caller sending it again (after a runner restart, or when the runner
            // deferred the dispatch). The reply's note says why and what happens next; the
            // generic pending receipt below would hide why delivery hasn't reached
            // the worker yet.
            if state == "delivery_pending" {
                let note = input["note"].as_str().unwrap_or("");
                let retry = input["retryAtMs"].as_i64().map_or_else(String::new, |at| {
                    let at = DateTime::from_timestamp_millis(at).unwrap_or_default();
                    format!(
                        " · next delivery attempt at {}",
                        at.to_rfc3339_opts(SecondsFormat::Millis, true)
                    )
                });
                return Ok(format!("{task_id} steered · {note}{retry}"));
            }
            let run = nonempty(input, "runId");
            if input["delivery"] == "accepted_into_run" {
                if let Some((run, calls)) = run.zip(held_calls_text(&input["heldCalls"])) {
                    return Ok(format!("{task_id} prompt: accepted into run {run}, but the worker reads it only when this is over: {calls}. Don't resend it. If you don't expect it to end, cancel the worker with work(action=\"cancel\", id=\"{task_id}\")."));
                }
            }
            let unconfirmed = || format!("{task_id} prompt: delivery is not confirmed yet; don't resend.");
            let receipt = match input["delivery"].as_str() {
                Some("accepted_into_run") => Some(run.map_or_else(unconfirmed, |run| {
                    format!("{task_id} prompt: accepted into run {run}; delivery is not confirmed yet; don't resend.")
                })),
                // A step delivery's reference identifies a stored row, not a model step ID.
                Some("delivered_step") => Some(match nonempty(input, "deliveryRef") {
                    Some(reference) => format!("{task_id} prompt: delivered into a step of the running turn (runner receipt {reference})."),
                    None => format!("{task_id} prompt: delivered into a step of the running turn."),
                }),
                Some("delivered_turn") => Some(match run {
                    Some(run) => format!("{task_id} prompt: delivered as a new turn (run {run})."),
                    None => format!("{task_id} prompt: delivered as a new turn."),
                }),
                Some("queued_next_turn") => Some(format!("{task_id} prompt: queued for a new turn; don't resend.")),
                Some("pending" | "unverified") => Some(unconfirmed()),
                _ => None,
            };
            if let Some(receipt) = receipt {
                return Ok(receipt);
            }
            Ok(match action {
                "requeued" => format!("{task_id} requeued · worker restarts from its launch brief (no session existed to receive new text)"),
                "steered" | "follow_up" | "already_delivered" => unconfirmed(),
                _ if status == "pending" || !has_session => {
                    format!("{task_id} resumed · worker queued to continue")
                }
                _ => unconfirmed(),
            })
        }
        "answered" => {
            let task_id = input["task_id"].as_str().unwrap_or("");
            let receipt = input.get("answer_receipt").cloned().unwrap_or(json!({"state": "unknown"}));
            let mut parts = vec![format!("{task_id} {}", answer_receipt_text(&receipt))];
            if input["already_answered"] == true {
                parts.push("already answered earlier".to_string());
            }
            if let Some(next) = input.get("next_question").filter(|next| next.is_object()) {
                let question = next["question"].as_str().unwrap_or("");
                parts.push(format!(
                    "ANOTHER question is now waiting (asked one at a time): {}",
                    prefrontal_core::wakes::render::truncate_wake_question(question)
                ));
                parts.push("answer it the same way to continue".to_string());
            }
            if let Some(caveat) = nonempty(input, "caveat") {
                parts.push(format!("Caveat: {caveat}"));
            }
            Ok(parts.join(" · "))
        }
        view => Err(RenderError::invalid(format!(
            "work.render_prompt view '{view}' is unknown"
        ))),
    }
}

/// Why a message the runner accepted into a run waits, for work(show).
pub fn waiting_message_note(task_id: &str, held_calls: &Value) -> String {
    let calls = held_calls_text(held_calls).unwrap_or_else(|| "a tool call".into());
    format!("The worker reads this message only when this is over: {calls}. If you don't expect it to end, cancel the worker with work(action=\"cancel\", id=\"{task_id}\").")
}

/// The calls a run is held in, as "its bash call since ... (reason consent)".
fn held_calls_text(calls: &Value) -> Option<String> {
    let calls = calls
        .as_array()?
        .iter()
        .filter_map(|call| {
            let since = DateTime::from_timestamp_millis(call["heldAtMs"].as_i64()?)?;
            Some(format!(
                "its {} call since {} (reason {})",
                nonempty(call, "tool")?,
                since.format("%Y-%m-%d %H:%M UTC"),
                call["reason"].as_str().unwrap_or("not given")
            ))
        })
        .collect::<Vec<_>>();
    (!calls.is_empty()).then(|| calls.join(" and "))
}

fn is_bash_task_id(id: &str) -> bool {
    let Some(rest) = id
        .strip_prefix("bash-")
        .or_else(|| id.strip_prefix("bash_"))
        .or_else(|| id.strip_prefix("bgb-"))
        .or_else(|| id.strip_prefix("bgb_"))
    else {
        return false;
    };
    !rest.is_empty()
        && rest
            .chars()
            .all(|character| character.is_ascii_alphanumeric())
}

fn status(task: &Value) -> &str {
    task["status"].as_str().unwrap_or("pending")
}

fn nonempty<'a>(value: &'a Value, field: &str) -> Option<&'a str> {
    value[field].as_str().filter(|text| !text.is_empty())
}

/// `text` on one line, cut after `max_chars` characters.
fn inline_text(text: &str, max_chars: usize) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(max_chars) {
        Some((end, _)) => format!("{}...", &line[..end]),
        None => line,
    }
}

fn is_terminal(status: &str) -> bool {
    matches!(
        status,
        "completed" | "error" | "cancelled" | "timed_out" | "interrupt"
    )
}

#[cfg(test)]
mod prompt_receipt_tests {
    use super::*;
    #[test]
    fn a_message_accepted_into_a_held_run_names_the_call_and_the_way_out() {
        let text = render_prompt(
            &json!({"view":"prompted", "task_id":"bg_held", "action":"steered",
            "state":"running", "delivery":"accepted_into_run", "runId":"run-held",
            "heldCalls":[{"tool":"bash", "reason":"consent", "heldAtMs":1_790_000_000_000_i64}]}),
        )
        .unwrap();
        for fact in [
            "run run-held",
            "its bash call since 2026-09-21 14:13 UTC (reason consent)",
            "work(action=\"cancel\", id=\"bg_held\")",
        ] {
            assert!(text.contains(fact), "{fact}: {text}");
        }
    }

    #[test]
    fn a_held_steer_receipt_names_confirmed_run_admission_not_unconfirmed_delivery() {
        let text = render_prompt(&json!({"view":"prompted", "task_id":"bg_held", "action":"steered", "state":"running", "delivery":"accepted_into_run", "runId":"run-held"})).unwrap();
        assert_eq!(text, "bg_held prompt: accepted into run run-held; delivery is not confirmed yet; don't resend.");
    }

    /// A steer core still holds renders its own note and next try, never the
    /// generic "delivery accepted" line that would say it already reached the worker.
    #[test]
    fn a_pending_steer_receipt_shows_its_note_and_next_try_not_accepted() {
        let deferred = render_prompt(&json!({"view":"prompted", "task_id":"bg_pending",
            "action":"steered", "state":"delivery_pending", "note":"pending note",
            "retryAtMs": 1_704_074_400_000_i64}))
        .unwrap();
        assert!(
            deferred.starts_with("bg_pending steered · pending note"),
            "{deferred}"
        );
        assert!(deferred.contains("2024-01-01T02:00:00"), "{deferred}");
        assert!(!deferred.contains("accepted"), "{deferred}");

        let outage = render_prompt(&json!({"view":"prompted", "task_id":"bg_pending",
            "action":"steered", "state":"delivery_pending", "note":"outage note"}))
        .unwrap();
        assert_eq!(outage, "bg_pending steered · outage note");
    }

    #[test]
    fn prompt_receipt_does_not_report_pre_send_activity_as_delivery_evidence() {
        for delivery in [Value::Null, json!("accepted_into_run")] {
            let text = render_prompt(&json!({"view":"prompted", "task_id":"bg_live",
                "action":"steered", "state":"running", "runId":"run-live",
                "activity":"model step 3 (attempt 1)", "delivery":delivery}))
            .unwrap();
            assert_eq!(
                text.contains("run-live"),
                delivery == "accepted_into_run",
                "{text}"
            );
            assert!(!text.contains("model step 3 (attempt 1)"), "{text}");
        }
    }

    #[test]
    fn queued_startup_prompt_is_not_rendered_as_delivered_or_refused() {
        let queued = render_prompt(&json!({
            "view": "prompted",
            "task_id": "bg_starting",
            "action": "queued",
            "state": "starting",
            "delivery": "queued_startup",
        }))
        .unwrap();
        assert_eq!(
            queued,
            "bg_starting prompt queued; delivers after the worker's first turn starts"
        );
        assert!(
            !queued.contains("delivered") && !queued.contains("refused"),
            "{queued}"
        );
    }

    #[test]
    fn slot_prompt_receipt_names_model_and_queue_position() {
        let text = render_prompt(&json!({"view":"prompted", "task_id":"bg_waiting",
            "action":"queued", "state":"queued", "delivery":"queued_slot",
            "model":"openai/gpt-6.1-sol", "position":3}))
        .unwrap();
        assert_eq!(text, "bg_waiting queued: waiting for a openai/gpt-6.1-sol slot, position 3; nothing delivered yet, do not resend");
        assert!(!text.contains("accepted"));
    }

    /// A `starting` receipt names a preflight still running, not a delivery,
    /// whatever action the follow-up would have taken.
    #[test]
    fn a_starting_receipt_never_renders_as_accepted() {
        let starting = render_prompt(&json!({
            "view": "prompted",
            "task_id": "bg_x",
            "action": "follow_up",
            "status": "completed",
            "has_session": true,
            "state": "starting",
        }))
        .unwrap();
        assert!(starting.contains("nothing delivered yet"), "{starting}");
        assert!(
            starting.contains("a failure will arrive as a notice"),
            "{starting}"
        );
        assert!(!starting.contains("accepted"), "{starting}");

        let unconfirmed = render_prompt(&json!({
            "view": "prompted",
            "task_id": "bg_x",
            "action": "follow_up",
            "status": "running",
            "has_session": true,
        }))
        .unwrap();
        assert_eq!(
            unconfirmed,
            "bg_x prompt: delivery is not confirmed yet; don't resend."
        );
    }

    #[test]
    fn answer_render_reads_the_durable_receipt_instead_of_the_hosts_label() {
        use prefrontal_core::ask::{store::AskStore, RecordAskInput};
        use prefrontal_core::effects::types::{IntentOutcome, RecordIntentInput};
        use prefrontal_core::manager::task_record::RecordTaskInput;
        let scratch = prefrontal_test_support::ScratchDir::new("answer-render");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "answer-render",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        store
            .record(&serde_json::from_value::<RecordAskInput>(json!({"requestID":"ask_render", "recipientKind":"parent_session", "askerSessionID":"bg_render", "taskID":"bg_render", "question":"Proceed?"})).unwrap())
            .unwrap();
        store
            .persist_answer("ask_render", "Keep the durable stack", 100)
            .unwrap();
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "ask-answer-ask_render".into(),
                    effect_type: "prompt_session".into(),
                    owner_provider: "substrate:broca".into(),
                    payload_json: "{}".into(),
                    intent_epoch: 0,
                    task_id: Some("bg_render".into()),
                    target_session: Some("bg_render".into()),
                    transport: Some("in_process".into()),
                    reconcile_deadline: Some(1_000),
                },
                101,
            )
            .unwrap();
        let render = |label: &str| {
            dispatch_with_store(
                OP_RENDER_PROMPT,
                &json!({"view":"answered","task_id":"bg_render","delivered":label}),
                &store,
            )
            .unwrap()["rendered_text"]
                .as_str()
                .unwrap()
                .to_string()
        };
        let dispatching = render("live");
        assert!(
            dispatching.contains("no delivery receipt yet")
                && !dispatching.contains("queued behind"),
            "{dispatching}"
        );
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_render".into(),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                100,
            )
            .unwrap();
        store
            .set_task_substrate_run_json(
                "bg_render",
                Some("{\"pending_answer_ids\":[\"ask-answer-ask_render\"]}"),
                101,
            )
            .unwrap();
        let pending = render("live");
        assert!(
            pending.contains("ask ask_render; queued behind the worker's running turn"),
            "{pending}"
        );
        assert!(
            pending.contains("may re-ask before it lands") && pending.contains("recovery"),
            "{pending}"
        );
        assert!(!pending.contains("; delivered") && !pending.contains("recorded for asynchronous"));
        store
            .settle_intent(
                "ask-answer-ask_render",
                0,
                &IntentOutcome::Completed {
                    result_json: "{}".into(),
                },
                102,
            )
            .unwrap();
        let delivered = render("recorded");
        assert!(
            delivered.contains("answered ask ask_render; delivered"),
            "{delivered}"
        );
        // A delivery that exhausts recovery is a refusal, not 'asynchronous'.
        // Use another answer's terminal receipt: settled intents are immutable.
        store
            .record(&serde_json::from_value::<RecordAskInput>(json!({"requestID":"ask_refused", "recipientKind":"parent_session", "askerSessionID":"bg_render", "taskID":"bg_render", "question":"Next?"})).unwrap())
            .unwrap();
        store.persist_answer("ask_refused", "No", 103).unwrap();
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "ask-answer-ask_refused".into(),
                    effect_type: "prompt_session".into(),
                    owner_provider: "substrate:broca".into(),
                    payload_json: "{}".into(),
                    intent_epoch: 0,
                    task_id: Some("bg_render".into()),
                    target_session: Some("bg_render".into()),
                    transport: Some("in_process".into()),
                    reconcile_deadline: Some(1_000),
                },
                104,
            )
            .unwrap();
        store
            .settle_intent(
                "ask-answer-ask_refused",
                0,
                &IntentOutcome::OutcomeUnknown,
                104,
            )
            .unwrap();
        store
            .terminalize_reconciled_intent(
                "ask-answer-ask_refused",
                "undelivered_reconcile_exhausted",
                105,
            )
            .unwrap();
        let refused = render("live");
        assert!(
            refused.contains("delivery refused (undelivered_reconcile_exhausted)"),
            "{refused}"
        );
    }
}
