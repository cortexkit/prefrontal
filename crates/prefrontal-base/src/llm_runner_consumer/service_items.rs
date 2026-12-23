use crate::clock::now_ms;
use crate::llm_runner_consumer::oneshot::LlmOneshotOutcome;
use crate::llm_runner_consumer::LlmRunnerCancelOutcome;
use crate::llm_runner_consumer::LlmRunnerConsumer;
use crate::llm_runner_consumer::LlmRunnerConsumerError;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::llm_runner_consumer::LlmRunnerReadPage;
use crate::llm_runner_consumer::LlmRunnerReadPagePart;
use crate::llm_runner_consumer::LlmRunnerReadSnapshot;
use crate::llm_runner_consumer::LlmRunnerRetractOutcome;
use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
use crate::llm_runner_consumer::BROCA_MASON_WORKLOAD;
use crate::routing_cooldown::CompletionKind;
use crate::routing_cooldown::RouteSelectInput;
use crate::routing_cooldown::SelectedRoute;
use crate::routing_wire::RouteOutcome;
use crate::task_lifecycle::work_launch_items::INITIAL_PROMPT_UNDELIVERED;
use crate::task_lifecycle::work_launch_items::WORKTREE_PREPARATION_STUCK;
use crate::text_bounds::truncate_utf8_bytes;
use crate::work_run_state::task_workload;
use crate::worker_liveness::service_items::SILENT_HANG_MIN_DURATION_MS;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::canonical::TranscriptOrder;
use prefrontal_core::manager::rate_limit::RateLimitSignalInput;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
/// never turn a page read into an unbounded wait behind an unhealthy provider.
pub const TRANSCRIPT_ACTIVITY_STATUS_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmOneshotError {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerTranscriptRoute {
    pub project_root: PathBuf,
    pub session: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TranscriptRoute {
    Opencode,
    Broca(RunnerTranscriptRoute),
    IdentityUnsupported,
}

pub fn transcript_lookup_session(session: &str) -> &str {
    crate::llm_runner_consumer::unwrap_broca_session(session)
}

pub fn runner_wire_session(session: &str) -> String {
    if session.starts_with("alfonso:") {
        session.to_string()
    } else {
        format!("alfonso:{session}")
    }
}

pub fn runner_transcript_page(page: LlmRunnerReadPage) -> Value {
    // The lineage terminal rides the page (absent-never-fabricated per field).
    // Attempts can end superseded, failed or dead as well as cleanly, and without
    // this marker a consult transcript simply stops with nothing distinguishing
    // "done" from "died". The phone renders them as the LAST RUN'S outcome. A
    // session may hold several runs: one run per session is how callers use the
    // runner, not something it enforces.
    let last_run = json_object_without_nulls([
        (
            "lastRunId",
            page.lineage_state.last_run_id.clone().map(Value::from),
        ),
        (
            "state",
            page.lineage_state
                .state
                .and_then(|state| serde_json::to_value(state).ok()),
        ),
        ("reason", page.lineage_state.reason.clone().map(Value::from)),
        (
            "error",
            page.lineage_state.error.as_ref().and_then(|error| {
                json_object_without_nulls([
                    ("class", Some(Value::from(error.class.clone()))),
                    ("retryAfterSecs", error.retry_after_secs.map(Value::from)),
                ])
            }),
        ),
    ]);
    let outcomes = runner_tool_outcomes(&page.messages);
    let messages = page
        .messages
        .into_iter()
        .enumerate()
        .map(|(message_index, message)| {
            runner_transcript_message(message, |part_index| {
                outcomes.get(&(message_index, part_index)).copied()
            })
        })
        .collect::<Vec<_>>();
    let next_before_ordinal = page
        .next_from_ordinal
        .and_then(|ordinal| i64::try_from(ordinal).ok());
    let mut reply = json!({
        "messages": messages,
        "nextBeforeOrdinal": next_before_ordinal,
    });
    if let Some(version) = page.history_version {
        reply["history_version"] = json!(version);
    }
    if let Some(incarnation) = page.incarnation {
        reply["incarnation"] = json!(incarnation);
    }
    if let (Some(object), Some(reply_map)) = (last_run, reply.as_object_mut()) {
        reply_map.insert("lastRun".to_string(), object);
    }
    reply
}

pub(super) fn runner_transcript_matches(
    page: LlmRunnerReadPage,
    filter: &str,
    limit: usize,
) -> Value {
    let mut hits = Vec::new();
    let newest_ordinal = page.messages.iter().map(|message| message.ordinal).max();
    for (index, message) in page.messages.iter().enumerate() {
        let mut matched = false;
        let mut result_bytes = None;
        let mut frames = message.verified_frames().iter().peekable();
        for (part_index, part) in message.parts.iter().enumerate() {
            if let Some((_, frame)) = frames.next_if(|(index, _)| *index == part_index) {
                matched |= frame.words.contains(filter);
                continue;
            }
            match part {
                LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text })
                | LlmRunnerReadPagePart::Injected { text } => matched |= text.contains(filter),
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { input, .. }) => {
                    matched |= transcript_value_contains(input, filter);
                }
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult { content, .. }) => {
                    let text =
                        super::full_message::text_output(content).or_else(|| content.as_str());
                    let bytes = match text {
                        Some(text) => text.contains(filter).then_some(text.len()),
                        None if transcript_value_contains(content, filter) => {
                            Some(runner_tool_result_body(content).len())
                        }
                        None => None,
                    };
                    if let Some(bytes) = bytes {
                        result_bytes = Some(result_bytes.unwrap_or(0) + bytes);
                        matched = true;
                    }
                }
                _ => {}
            }
        }
        if matched {
            hits.push((message.ordinal, index, result_bytes));
        }
    }
    hits.sort_unstable_by_key(|row| std::cmp::Reverse(row.0));
    let omitted = hits.len().saturating_sub(limit);
    hits.truncate(limit);
    // Pair calls on the original range, not just the matching rows. Keep only
    // a matching result's byte count here; the exact-message reader owns its body.
    let outcomes = runner_tool_outcomes(&page.messages);
    let mut messages = page.messages.into_iter().map(Some).collect::<Vec<_>>();
    let matches = hits
        .into_iter()
        .map(|(_, index, result_bytes)| {
            let mut message = runner_transcript_message(messages[index].take().unwrap(), |part| {
                outcomes.get(&(index, part)).copied()
            });
            if let Some(bytes) = result_bytes {
                message["matchingToolResultBytes"] = json!(bytes);
            }
            message
        })
        .collect::<Vec<_>>();
    json!({"messages": matches, "matchesOmitted": omitted, "newestOrdinal": newest_ordinal})
}

fn transcript_value_contains(value: &Value, filter: &str) -> bool {
    fn contains_string(value: &Value, filter: &str) -> bool {
        match value {
            Value::String(text) => text.contains(filter),
            Value::Array(items) => items.iter().any(|item| contains_string(item, filter)),
            Value::Object(fields) => fields
                .iter()
                .any(|(key, value)| key.contains(filter) || contains_string(value, filter)),
            _ => false,
        }
    }
    contains_string(value, filter) || (!value.is_string() && value.to_string().contains(filter))
}

/// Build a JSON object from present-only fields; None when every field is
/// absent, so an empty lastRun never renders as `{}` (a present-but-empty
/// object would read as "a run with no properties" rather than "no run").
pub fn json_object_without_nulls<const N: usize>(
    fields: [(&str, Option<Value>); N],
) -> Option<Value> {
    let map: serde_json::Map<String, Value> = fields
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key.to_string(), value)))
        .collect();
    if map.is_empty() {
        None
    } else {
        Some(Value::Object(map))
    }
}

/// Per-call argument cap, the same 2 KiB the OpenCode arm applies
/// (`TRANSCRIPT_TOOL_ARGUMENT_CAP_BYTES` in the OpenCode host bridge), so a tool
/// chip shows the same argument text whichever harness ran the session.
pub const RUNNER_TRANSCRIPT_TOOL_ARGUMENT_CAP_BYTES: usize = 2_048;

/// What a tool call's result contributes to the phone row: its size and whether
/// it failed. The result body itself never leaves the machine, matching the
/// OpenCode arm, which sends only `outputBytes` for a tool's output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunnerToolOutcome {
    pub output_bytes: usize,
    pub is_error: bool,
}

/// Pair every tool result on the page with the call it answers, keyed by
/// (message index, part index) of the call.
///
/// Broca stores a call in the assistant message and its result in a later `tool`
/// message, while the phone draws one chip per call. Results pair by Broca's
/// `tool_call_id`; a result without an id falls back to the oldest unanswered
/// call. A result whose call is not on this page (it fell on an older page) pairs
/// with nothing and is dropped; its call, on that other page, then reports no
/// `outputBytes`, which means "unknown", never zero.
pub fn runner_tool_outcomes(
    messages: &[crate::llm_runner_consumer::LlmRunnerReadPageMessage],
) -> HashMap<(usize, usize), RunnerToolOutcome> {
    let mut order = (0..messages.len()).collect::<Vec<_>>();
    order.sort_by_key(|&index| messages[index].ordinal);
    let mut unanswered: Vec<(usize, usize, Option<&str>)> = Vec::new();
    let mut outcomes = HashMap::new();
    for message_index in order {
        let message = &messages[message_index];
        for (part_index, part) in message.parts.iter().enumerate() {
            let call_id = message.tool_call_ids.get(&part_index).map(String::as_str);
            match part {
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { .. }) => {
                    unanswered.push((message_index, part_index, call_id));
                }
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
                    content,
                    is_error,
                    ..
                }) => {
                    let slot = match call_id {
                        Some(id) => unanswered
                            .iter()
                            .position(|(_, _, call)| *call == Some(id))
                            .or_else(|| unanswered.iter().position(|(_, _, call)| call.is_none())),
                        None => (!unanswered.is_empty()).then_some(0),
                    };
                    if let Some(slot) = slot {
                        let (call_message, call_part, _) = unanswered.remove(slot);
                        outcomes.insert(
                            (call_message, call_part),
                            RunnerToolOutcome {
                                output_bytes: runner_tool_result_body(content).len(),
                                is_error: *is_error,
                            },
                        );
                    }
                }
                _ => {}
            }
        }
    }
    outcomes
}

/// One tool call as the phone sees it, shared by the call's `parts` entry and
/// its `toolCalls` entry so the two can never disagree.
pub struct RunnerToolCallView {
    pub name: String,
    pub arguments: String,
    pub arguments_truncated: bool,
    pub outcome: Option<RunnerToolOutcome>,
}

pub fn runner_tool_call_view(
    name: &str,
    input: &Value,
    outcome: Option<RunnerToolOutcome>,
) -> RunnerToolCallView {
    // The OpenCode arm serializes `input ?? {}`, so a missing input reads as an
    // empty object there; do the same here rather than sending the text `null`.
    let serialized = if input.is_null() {
        "{}".to_string()
    } else {
        serde_json::to_string(input).unwrap_or_else(|_| "\"<unserializable>\"".to_string())
    };
    let arguments = truncate_utf8_bytes(&serialized, RUNNER_TRANSCRIPT_TOOL_ARGUMENT_CAP_BYTES);
    RunnerToolCallView {
        name: if name.is_empty() { "unknown" } else { name }.to_string(),
        arguments_truncated: arguments.len() < serialized.len(),
        arguments: arguments.to_string(),
        outcome,
    }
}

pub fn runner_transcript_message(
    message: crate::llm_runner_consumer::LlmRunnerReadPageMessage,
    outcome_for: impl Fn(usize) -> Option<RunnerToolOutcome>,
) -> Value {
    let text: String = if message.host_frames.is_some() || message.host_frame.is_some() {
        message
            .verified_frames()
            .iter()
            .map(|(_, frame)| frame.words.as_str())
            .collect()
    } else {
        message
            .parts
            .iter()
            .filter_map(|part| match part {
                LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text })
                | LlmRunnerReadPagePart::Injected { text } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    };
    // The phone draws one chip per `blockSummaries` entry, so like the OpenCode
    // arm it holds tool names only: one per call, nothing for results or for
    // part kinds this module does not know (those still render as text parts).
    let tool_calls = message
        .parts
        .iter()
        .enumerate()
        .filter_map(|(part_index, part)| match part {
            LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { name, input, .. }) => {
                Some(runner_tool_call_view(name, input, outcome_for(part_index)))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let block_summaries = tool_calls
        .iter()
        .map(|call| call.name.clone())
        .collect::<Vec<_>>();
    let mut frames = message.verified_frames().iter().peekable();
    let parts = message
        .parts
        .iter()
        .enumerate()
        .filter_map(|(part_index, part)| {
            if let Some((_, frame)) = frames.next_if(|(index, _)| *index == part_index) {
                let mut part = json!({"type": "text", "text": frame.words});
                if message.host_frames.is_some() {
                    part["messageId"] = json!(frame.part_message_id(message.ordinal));
                }
                return Some(part);
            }
            runner_transcript_part(part, outcome_for(part_index), &message.role)
        })
        .collect::<Vec<_>>();
    let files = parts
        .iter()
        .filter(|part| part.get("type").and_then(Value::as_str) == Some("file"))
        .map(|part| {
            let mut descriptor = part.clone();
            descriptor
                .as_object_mut()
                .expect("runner file part is an object")
                .remove("type");
            descriptor
        })
        .collect::<Vec<_>>();
    let mut entry = json!({
        "ordinal": message.ordinal,
        "role": message.role,
        "text": text,
        "blockSummaries": block_summaries,
        "parts": parts,
    });
    if message.notice {
        entry["notice"] = json!(true);
    }
    if message.host_frames.is_some() {
        entry["personPartsOnly"] = json!(true);
    }
    // Present only when the message made calls, as in the OpenCode arm.
    if !tool_calls.is_empty() {
        entry["toolCalls"] = Value::Array(
            tool_calls
                .iter()
                .map(|call| {
                    let mut value = json!({
                        "name": call.name,
                        "arguments": call.arguments,
                        "argumentsTruncated": call.arguments_truncated,
                    });
                    if let Some(outcome) = call.outcome {
                        value["outputBytes"] = json!(outcome.output_bytes);
                    }
                    value
                })
                .collect(),
        );
    }
    if !files.is_empty() {
        entry["files"] = Value::Array(files);
    }
    if let Some(message_id) = message.mid {
        entry["messageId"] = json!(message_id);
    }
    if let Some(created_at_ms) = message.created_at_ms {
        entry["createdAtMs"] = json!(created_at_ms);
    }
    if let Some(completed_at_ms) = message.completed_at_ms {
        entry["completedAtMs"] = json!(completed_at_ms);
    }
    entry
}

/// `outcome` is the paired result of this part when it is a tool call; it is
/// ignored for every other part kind.
pub fn runner_transcript_part(
    part: &LlmRunnerReadPagePart,
    outcome: Option<RunnerToolOutcome>,
    role: &str,
) -> Option<Value> {
    match part {
        LlmRunnerReadPagePart::Host {
            kind,
            text,
            host_code,
        } => crate::llm_runner_consumer::runner_host_display_part(role, kind, text, host_code),
        LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text }) => Some(json!({
            "type": if text.trim_start().starts_with("<system-reminder>") {
                "injected"
            } else {
                "text"
            },
            "text": text,
        })),
        LlmRunnerReadPagePart::Canonical(CanonicalPart::Reasoning { text }) => {
            Some(json!({ "type": "reasoning", "text": text }))
        }
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { name, input, .. }) => {
            let call = runner_tool_call_view(name, input, outcome);
            let mut value = json!({
                "type": "tool",
                "tool": call.name,
                "arguments": call.arguments,
                "argumentsTruncated": call.arguments_truncated,
            });
            if let Some(outcome) = call.outcome {
                value["outputBytes"] = json!(outcome.output_bytes);
                // The OpenCode arm's tool-call parts carry no error flag; its
                // result parts spell it `isError`. Broca knows the outcome, so
                // the call part carries that same field, and only when the call
                // failed: absent next to `outputBytes` reads as succeeded.
                if outcome.is_error {
                    value["isError"] = json!(true);
                }
            }
            Some(value)
        }
        // A result is folded into its call (size and error flag above). Its body
        // never rides the page: worker command and file output would otherwise
        // reach the phone, over the relay when it is away.
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult { .. }) => None,
        LlmRunnerReadPagePart::ToolNotExecuted { name, reason } => Some(
            super::read_message::not_executed_tool_view(name, reason.as_deref()),
        ),
        LlmRunnerReadPagePart::Canonical(CanonicalPart::TurnEnd { .. }) => None,
        LlmRunnerReadPagePart::Injected { text } => {
            Some(json!({ "type": "injected", "text": text }))
        }
        LlmRunnerReadPagePart::File { part_index, raw } => {
            Some(runner_transcript_file_part(*part_index, raw))
        }
        // Unknown bodies have no model attribution. Do not quote their raw JSON
        // as assistant text, including signatures and opaque media descriptors.
        LlmRunnerReadPagePart::Unknown { .. } => None,
    }
}

pub fn runner_transcript_file_part(part_index: usize, raw: &Value) -> Value {
    let Some(map) = raw.as_object() else {
        return json!({ "type": "file", "partIndex": part_index });
    };
    let pointer = map
        .get("artifact")
        .and_then(Value::as_object)
        .unwrap_or(map);
    let string_field = |camel: &str, snake: &str| {
        pointer
            .get(camel)
            .or_else(|| pointer.get(snake))
            .or_else(|| map.get(camel))
            .or_else(|| map.get(snake))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let integer_field = |camel: &str, snake: &str| {
        pointer
            .get(camel)
            .or_else(|| pointer.get(snake))
            .or_else(|| map.get(camel))
            .or_else(|| map.get(snake))
            .and_then(Value::as_u64)
    };
    let mut descriptor = json!({ "type": "file", "partIndex": part_index });
    for (field, value) in [
        ("mime", string_field("mime", "mime")),
        ("filename", string_field("filename", "filename")),
        (
            "attachmentId",
            string_field("attachmentId", "attachment_id"),
        ),
        ("artifactId", string_field("artifactId", "artifact_id")),
        ("title", string_field("title", "title")),
    ] {
        if let Some(value) = value {
            descriptor[field] = json!(value);
        }
    }
    for (field, value) in [
        ("byteCount", integer_field("byteCount", "byte_count")),
        ("width", integer_field("width", "width")),
        ("height", integer_field("height", "height")),
    ] {
        if let Some(value) = value {
            descriptor[field] = json!(value);
        }
    }
    if let Some(sealed) = pointer
        .get("sealed")
        .or_else(|| map.get("sealed"))
        .and_then(Value::as_bool)
    {
        descriptor["sealed"] = json!(sealed);
    }
    descriptor
}

pub fn runner_tool_result_body(content: &Value) -> String {
    if let Some(text) = crate::llm_runner_consumer::full_message::text_output(content) {
        return text.to_owned();
    }
    match content {
        Value::String(text) => text.clone(),
        _ => serde_json::to_string(content).unwrap_or_else(|_| "null".to_string()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRouteIdentity {
    pub route_key: String,
    pub capacity_key: String,
}

pub fn route_outcome_for_terminal(terminal_reason: &str, succeeded: bool) -> Option<RouteOutcome> {
    if succeeded && terminal_reason == "completed" {
        return Some(RouteOutcome::Completed);
    }
    match terminal_reason {
        "session_error" => Some(RouteOutcome::SessionError),
        "zombie_start" => Some(RouteOutcome::LaunchFailed),
        // The host never delivered the first prompt, or the task's own worktree preparation
        // never finished: neither says anything about the model route, so nothing is recorded.
        INITIAL_PROMPT_UNDELIVERED | WORKTREE_PREPARATION_STUCK => None,
        _ => None,
    }
}

pub fn route_identity_for_task(task: &ManagerTaskRecord) -> Option<TaskRouteIdentity> {
    let routing_route_key = task
        .routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|v| {
            v.get("routeKey")
                .and_then(Value::as_str)
                .map(str::to_string)
        });
    let model = task
        .model_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let provider = model
        .as_ref()
        .and_then(|v| v.get("providerID").or_else(|| v.get("providerId")))
        .and_then(Value::as_str)
        .map(str::to_string);
    let model_id = model
        .as_ref()
        .and_then(|v| v.get("modelID").or_else(|| v.get("modelId")))
        .and_then(Value::as_str)
        .map(str::to_string);
    let variant = model
        .as_ref()
        .and_then(|v| v.get("variant"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let model_capacity_key = match (provider.as_deref(), model_id.as_deref()) {
        (Some(provider), Some(model_id)) => Some(format!("{provider}/{model_id}")),
        _ => None,
    };

    match (routing_route_key, model_capacity_key) {
        (Some(route_key), Some(model_capacity_key)) => {
            if let Some(route_capacity_key) = capacity_from_route_key(&route_key) {
                if route_capacity_key != model_capacity_key {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: task {} route metadata mismatch: routeKey {} implies capacity {} but model_json said {}: trusting routeKey",
                        task.background_task_id, route_key, route_capacity_key, model_capacity_key
                    );
                }
                Some(TaskRouteIdentity {
                    route_key,
                    capacity_key: route_capacity_key,
                })
            } else {
                Some(TaskRouteIdentity {
                    route_key,
                    capacity_key: model_capacity_key,
                })
            }
        }
        (Some(route_key), None) => {
            capacity_from_route_key(&route_key).map(|capacity_key| TaskRouteIdentity {
                route_key,
                capacity_key,
            })
        }
        (None, Some(capacity_key)) => {
            let provider = provider?;
            let model_id = model_id?;
            Some(TaskRouteIdentity {
                route_key: match variant {
                    Some(v) if !v.is_empty() => format!("{provider}/{model_id}/{v}"),
                    _ => capacity_key.clone(),
                },
                capacity_key,
            })
        }
        (None, None) => None,
    }
}

pub fn capacity_from_route_key(route_key: &str) -> Option<String> {
    let mut parts = route_key.split('/');
    let provider = parts.next()?.trim();
    let model = parts.next()?.trim();
    if provider.is_empty() || model.is_empty() {
        None
    } else {
        Some(format!("{provider}/{model}"))
    }
}

pub fn json_status_code(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_i64().and_then(|n| u64::try_from(n).ok()))
        .or_else(|| {
            value.as_str().and_then(|s| {
                s.trim().parse::<u64>().ok().or_else(|| {
                    s.trim()
                        .parse::<i64>()
                        .ok()
                        .and_then(|n| u64::try_from(n).ok())
                })
            })
        })
}

pub fn json_value_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(text) => (!text.trim().is_empty()).then(|| text.clone()),
        _ => Some(value.to_string()),
    }
}

pub fn json_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|value| value.is_finite())
                .map(|value| value as i64)
        }),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    }
}

pub fn normalize_epoch_ms(value: i64) -> Option<i64> {
    (value > 0).then(|| {
        if value < 100_000_000_000 {
            value.saturating_mul(1_000)
        } else {
            value
        }
    })
}

/// The structured error and every nested object the rate-limit reader looks inside, in
/// breadth-first order: providers and adapters wrap the typed error under varying keys.
pub fn rate_limit_error_sources(structured_error: Option<&Value>) -> Vec<&Value> {
    let mut sources = Vec::new();
    if let Some(error) = structured_error.filter(|value| !value.is_null()) {
        sources.push(error);
        let mut source_index = 0;
        while source_index < sources.len() {
            let source = sources[source_index];
            source_index += 1;
            if let Some(object) = source.as_object() {
                for key in [
                    "quota",
                    "quota_error",
                    "quotaError",
                    "structured_quota",
                    "structuredQuota",
                    "rate_limit",
                    "rateLimit",
                    "quota_info",
                    "quotaInfo",
                    "provider_error",
                    "providerError",
                    "structured_error",
                    "structuredError",
                    "error",
                    "details",
                    "metadata",
                    "data",
                ] {
                    if let Some(value) = object.get(key) {
                        sources.push(value);
                    }
                }
            }
        }
    }
    sources
}

pub fn structured_rate_limit_signal(
    structured_error: Option<&Value>,
) -> (RateLimitSignalInput, String) {
    let mut input = RateLimitSignalInput::default();
    let sources = rate_limit_error_sources(structured_error);
    // One account's exhausted window is not a route signal. Its 429 status and multi-day
    // retry-after would otherwise wall the whole model route, for every caller, while the
    // route's other accounts still have room; so it yields no signal at all.
    if sources.iter().any(|source| {
        source
            .get("code")
            .and_then(Value::as_str)
            .is_some_and(|code| matches!(code, "context_ceiling" | "budget_exhausted"))
            || crate::llm_runner_consumer::account_scoped_limit(source).is_some()
            || crate::routing_wait::terminal_account_limit(source)
            || ["code", "provider_code"].iter().any(|key| {
                source.get(key).and_then(Value::as_str).is_some_and(|code| {
                    code != "account_limit_exhausted"
                        && crate::routing_wait::account_refusal_code(code)
                })
            })
    }) {
        let diagnostic = structured_error
            .filter(|value| !value.is_null())
            .map(Value::to_string)
            .unwrap_or_default();
        return (input, diagnostic);
    }
    for source in &sources {
        if input.status.is_none() {
            input.status = [
                "status",
                "status_code",
                "statusCode",
                "http_status",
                "httpStatus",
            ]
            .iter()
            .find_map(|key| source.get(*key).and_then(json_i64))
            .and_then(|value| u16::try_from(value).ok());
        }
        if input.retry_after.is_none() {
            input.retry_after = [
                "retry_after_secs",
                "retryAfterSecs",
                "retry_after",
                "retryAfter",
            ]
            .iter()
            .find_map(|key| source.get(*key).and_then(json_value_text));
        }
        if input.retry_after.is_none() {
            input.retry_after = ["retry_after_ms", "retryAfterMs"].iter().find_map(|key| {
                source
                    .get(*key)
                    .and_then(json_i64)
                    .map(|value| (value as f64 / 1_000.0).to_string())
            });
        }
        if input.reset_at.is_none() {
            input.reset_at = [
                "reset_at",
                "resetAt",
                "quota_exhausted_until",
                "quotaExhaustedUntil",
                "cooldown_until",
                "cooldownUntil",
                "next",
            ]
            .iter()
            .find_map(|key| {
                source
                    .get(*key)
                    .and_then(json_i64)
                    .and_then(normalize_epoch_ms)
            });
        }
    }

    let mut names = Vec::new();
    for source in &sources {
        for key in [
            "provider_code",
            "providerCode",
            "code",
            "class",
            "kind",
            "category",
            "type",
            "reason",
        ] {
            if let Some(text) = source.get(key).and_then(json_value_text) {
                names.push(text);
            }
        }
    }
    // Only typed provider codes authorize classification. Error prose may explain
    // a failure, but can also quote user content or discuss quota without a wall.
    input.error_name = names.iter().find_map(|name| match name.as_str() {
        "quota"
        | "quota_exhausted"
        | "provider_quota_error"
        | "account_limit_exhausted"
        | "usage_limit_reached" => Some("quota".to_owned()),
        // `billing_exhausted` and its legacy spelling `insufficient_quota` say the
        // account is out of credit: a billing wall, which the shared classifier reads
        // from this phrase.
        code if crate::llm_runner_consumer::is_billing_wall_code(code) => {
            Some("insufficient credits".to_owned())
        }
        "billing_error" | "insufficient_credits" => Some("insufficient credits".to_owned()),
        "rate_limit_error" | "rate_limited" => Some("rate_limit".to_owned()),
        "overloaded"
        | "overloaded_error"
        | "server_is_overloaded"
        | "service_unavailable_error" => Some("overloaded".to_owned()),
        _ => None,
    });
    // A typed billing code is a billing wall for the bounded re-probe horizon: credit
    // does not refill at a reset time, so no retry hint sets the wall's length.
    input.typed_billing_wall = names
        .iter()
        .any(|name| crate::llm_runner_consumer::is_billing_wall_code(name));

    // A generic transient admission refusal is retryable, not evidence of a provider
    // overload. Only typed provider errors or an HTTP status may trigger a routing cooldown.

    // A transient rate-limit retry uses its retry hint, not the account's quota
    // reset. Its account-local fallback matches the worker's retry interval.
    if input.status == Some(429)
        && sources.iter().any(|source| {
            source["class"]
                .as_str()
                .is_some_and(|class| class.eq_ignore_ascii_case("transient"))
                && source["credential_id"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty())
        })
    {
        input.reset_at = None;
        let seconds = input
            .retry_after
            .as_deref()
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|seconds| {
                seconds.is_finite() && *seconds >= 0.0 && *seconds * 1_000.0 < i64::MAX as f64
            })
            .unwrap_or(prefrontal_core::manager::rate_limit::TRANSIENT_BACKOFF_MS as f64 / 1_000.0);
        input.retry_after = Some(seconds.to_string());
    }

    let diagnostic = structured_error
        .filter(|value| !value.is_null())
        .map(Value::to_string)
        .unwrap_or_else(|| format!("{:?}:{:?}", input.error_name, input.error_message));
    (input, diagnostic)
}

pub fn silent_provider_hang_duration_ms(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
) -> Option<i64> {
    messages
        .iter()
        .filter(|m| !m.is_compaction && m.role == "assistant" && m.parts.is_empty())
        .filter_map(|m| m.completed_at.map(|completed| completed - m.created_at))
        .filter(|duration| *duration >= SILENT_HANG_MIN_DURATION_MS)
        .max()
}

pub fn zombie_reselect_input(
    task: &ManagerTaskRecord,
    task_ref: Option<String>,
) -> Option<(RouteSelectInput, Vec<String>, Value)> {
    let routing = task
        .routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())?;
    let route_key = routing.get("routeKey")?.as_str()?.to_string();
    // Recovery may lower effort on the same model, but never replaces a model the
    // launch pinned (`modelPin`) with another one.
    if routing.get("modelPin").and_then(Value::as_str).is_some() {
        return None;
    }
    let mut exclude_route_keys = string_array(&routing, "excludedRouteKeys");
    if !exclude_route_keys.iter().any(|key| key == &route_key) {
        exclude_route_keys.push(route_key);
    }
    let mut input = routing_select_input(
        &routing,
        Some(task.background_task_id.clone()),
        task_ref,
        task.parent_session_id.clone(),
        task_route_completion(task),
    )?;
    input.project_root = input
        .project_root
        .or_else(|| parse_worktree(task).map(|worktree| worktree.repo_root))
        .or_else(|| task.parent_directory.clone());
    input.exclude_route_keys = exclude_route_keys.clone();
    // A Broca worker's next route must be one Broca reaches, sent through
    // routing's runner, exactly as its launch was selected: over Broca's served
    // routes, not the launching head's model list.
    if let Some(substrate) = WorkerSubstrate::parse(task.substrate.as_deref())
        .filter(|substrate| substrate.is_llm_runner())
    {
        input.run_on(substrate);
    }
    Some((input, exclude_route_keys, routing))
}

/// Shared input shape for a fresh retry and in-session model repair. Provider ids
/// are exclusion specs in the same field as exact route keys.
pub fn routing_select_input(
    routing: &Value,
    task_id: Option<String>,
    task_ref: Option<String>,
    parent_session_id: Option<String>,
    completion: Option<CompletionKind>,
) -> Option<RouteSelectInput> {
    Some(RouteSelectInput {
        tier_consumer: None,
        project_root: routing
            .get("project_root")
            .and_then(Value::as_str)
            .map(str::to_owned),
        service_tier: routing
            .get("service_tier")
            .and_then(Value::as_str)
            .and_then(cortexkit_role_routing::service_tier::ServiceTier::parse),
        target_agent: routing
            .get("targetAgent")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string(),
        consumer: routing
            .get("consumer")
            .and_then(Value::as_str)
            .or_else(|| {
                // Older task records predate explicit consumer identity. Only worker
                // keys with a known role can recover a consumer-specific fence.
                match routing.get("targetAgent").and_then(Value::as_str) {
                    Some("mason") => Some(prefrontal_core::module_name!(".mason")),
                    Some("explore" | "librarian") => {
                        Some(prefrontal_core::module_name!(".sidekick"))
                    }
                    _ => None,
                }
            })
            .map(str::to_string),
        executor: None,
        workload: None,
        completion,
        pin: None,
        pin_origin: None,
        pin_fallback: None,
        requirements: routing.get("requirements")?.clone(),
        available_models: string_array(routing, "availableModels"),
        substrate: None,
        exclude_route_keys: string_array(routing, "excludedRouteKeys"),
        required_capabilities: routing.get("requiredCapabilities").cloned(),
        subscription_keys: string_array(routing, "subscriptionKeys"),

        prefer_prompt_cache: false,
        task_id,
        task_ref,
        parent_session_id,
        send_id: None,
        concurrency_slots: None,
    })
}

pub fn task_route_completion(task: &ManagerTaskRecord) -> Option<CompletionKind> {
    (task_workload(task).as_deref() == Some(BROCA_MASON_WORKLOAD)
        || task.agent.as_deref() == Some("mason"))
    .then_some(CompletionKind::SubmitTool)
}

pub fn string_array(value: &Value, key: &str) -> Vec<String> {
    value
        .get(key)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

pub fn selected_model_json(selected: &SelectedRoute) -> String {
    if selected.prompt_params.is_object() {
        selected.prompt_params.to_string()
    } else {
        selected.model.to_string()
    }
}

pub fn mint_oneshot_session_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed) as u128;
    let pid = std::process::id() as u128;
    let mut value = nanos ^ (counter << 64) ^ (pid << 32);
    value &= !(0xf_u128 << 76);
    value |= 0x4_u128 << 76;
    value &= !(0b11_u128 << 62);
    value |= 0b10_u128 << 62;
    format!(
        "oneshot-{:#010x}-{:#06x}-{:#06x}-{:#06x}-{:#014x}",
        (value >> 96) as u32,
        ((value >> 80) & 0xffff) as u16,
        ((value >> 64) & 0xffff) as u16,
        ((value >> 48) & 0xffff) as u16,
        value & 0xffff_ffff_ffff
    )
    .replace("0x", "")
}

/// Owns cleanup while a short-call waiter owns the send. If the caller stops
/// waiting, dropping this guard still cancels the run or retracts its send.
pub struct AbandonedSendGuard {
    pub consumer: Arc<LlmRunnerConsumer>,
    pub root: PathBuf,
    pub session: String,
    pub send_id: String,
    pub active_run: Option<String>,
    pub pending_submission: Option<String>,
    pub send_fence: ShortSendFence,
    pub armed: bool,
    pub routes: Option<crate::llm_runner_consumer::EphemeralSessionRoutes>,
    pub preserve_on_shutdown: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Something whose drop ends the session's scope, kept alive until this
    /// guard's cancellation is answered or `bound` passes, whichever is first.
    /// Ending the scope while the run still has a tool call in flight makes
    /// the daemon close that call's route, so the runner records the call as
    /// indeterminate and interrupts the run instead of cancelling it.
    pub scope_hold: Option<ScopeHold>,
}

/// A session scope kept open until its run's cancellation is answered.
pub struct ScopeHold {
    pub hold: Box<dyn Send + Sync>,
    /// The longest the scope waits for the cancellation's answer.
    pub bound: Duration,
}

/// Keeps only the in-flight admission attempt alive after its waiter drops.
/// The enclosing routing loop still stops, so abandonment cannot start a retry.
#[derive(Clone, Default)]
pub struct ShortSendFence(Arc<std::sync::Mutex<Option<InFlightShortSend>>>);

struct InFlightShortSend {
    finished: tokio::sync::oneshot::Receiver<()>,
    abandoned: Arc<std::sync::atomic::AtomicBool>,
}

tokio::task_local! {
    static SHORT_SEND_ABANDONED: Arc<std::sync::atomic::AtomicBool>;
}

impl ShortSendFence {
    pub async fn send<T: Send + 'static>(
        &self,
        attempt: impl std::future::Future<Output = Result<T, LlmRunnerConsumerError>> + Send + 'static,
    ) -> Result<T, LlmRunnerConsumerError> {
        let (completed, waiting) = tokio::sync::oneshot::channel();
        let abandoned = Arc::new(std::sync::atomic::AtomicBool::new(false));
        *self.0.lock().unwrap() = Some(InFlightShortSend {
            finished: waiting,
            abandoned: abandoned.clone(),
        });
        tokio::spawn(SHORT_SEND_ABANDONED.scope(abandoned, async move {
            let result = attempt.await;
            let _ = completed.send(());
            result
        }))
        .await
        .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
    }

    fn abandon(&self) {
        if let Some(attempt) = self.0.lock().unwrap().as_ref() {
            attempt
                .abandoned
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    pub(super) fn check_before_send() -> Result<(), subc_client_rs::CallError> {
        if SHORT_SEND_ABANDONED
            .try_with(|abandoned| abandoned.load(std::sync::atomic::Ordering::Acquire))
            .unwrap_or(false)
        {
            return Err(subc_client_rs::CallError::NotSent(
                "the short send waiter has left".into(),
            ));
        }
        Ok(())
    }

    async fn wait(self) {
        let waiting = self.0.lock().unwrap().take();
        if let Some(waiting) = waiting {
            let _ = waiting.finished.await;
        }
    }
}

impl AbandonedSendGuard {
    pub fn new(
        consumer: Arc<LlmRunnerConsumer>,
        root: &Path,
        session: &str,
        send_id: &str,
        routes: crate::llm_runner_consumer::EphemeralSessionRoutes,
    ) -> Self {
        let mut guard = Self {
            consumer,
            root: root.to_path_buf(),
            session: session.to_owned(),
            send_id: String::new(),
            active_run: None,
            pending_submission: None,
            send_fence: ShortSendFence::default(),
            armed: false,
            routes: Some(routes),
            preserve_on_shutdown: None,
            scope_hold: None,
        };
        guard.begin_send(send_id);
        guard
    }

    pub fn begin_send(&mut self, send_id: &str) {
        self.send_id = send_id.to_owned();
        self.active_run = None;
        self.pending_submission = None;
        self.armed = true;
    }

    pub fn admitted(&mut self, response: &crate::llm_runner_consumer::LlmRunnerSendResponse) {
        self.pending_submission = None;
        match response {
            crate::llm_runner_consumer::LlmRunnerSendResponse::Active { run_id }
            | crate::llm_runner_consumer::LlmRunnerSendResponse::Paused { run_id, .. } => {
                self.active_run = Some(run_id.clone())
            }
            crate::llm_runner_consumer::LlmRunnerSendResponse::Pending {
                submission_id, ..
            } => {
                self.pending_submission = submission_id.clone();
            }
            crate::llm_runner_consumer::LlmRunnerSendResponse::Finished { .. }
            | crate::llm_runner_consumer::LlmRunnerSendResponse::DeliveredStepWithoutRun
            | crate::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered { .. } => {
                self.disarm()
            }
            crate::llm_runner_consumer::LlmRunnerSendResponse::Unknown => self.disarm(),
        }
    }

    pub fn disarm(&mut self) {
        self.armed = false;
    }

    pub fn spawn_abort(
        &mut self,
        reason: &str,
        cleanup_timeout: Option<Duration>,
    ) -> Option<tokio::task::JoinHandle<Result<(), LlmRunnerConsumerError>>> {
        if reason == "caller cancellation"
            && self
                .preserve_on_shutdown
                .as_ref()
                .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst))
        {
            self.disarm();
        }
        if !self.armed {
            return None;
        }
        self.disarm();
        let consumer = self.consumer.clone();
        let root = self.root.clone();
        let session = self.session.clone();
        let send_id = self.send_id.clone();
        let active_run = self.active_run.clone();
        let pending = self.pending_submission.clone();
        let send_fence = self.send_fence.clone();
        send_fence.abandon();
        let runner = consumer.session_runner_name(&session);
        let routes = self.routes.take().expect("armed send owns a route lease");
        // Budget for the in-flight send to finish, the status read, and cancellation.
        let call_timeout = crate::llm_runner_consumer::CALL_TIMEOUT;
        let cleanup_timeout = cleanup_timeout.unwrap_or(call_timeout * 3);
        // The scope moves into the cancellation task: it ends once the runner has
        // answered the cancel (or its bound passed), never before the cancel is sent.
        let scope_hold = self.scope_hold.take();
        eprintln!("[{PREFRONTAL_MODULE_ID}] short call abandoned ({reason}); scheduling {runner} cancellation: session={session} send={send_id} run={active_run:?}");
        Some(tokio::spawn(async move {
            let cleanup = tokio::time::timeout(cleanup_timeout, async {
                send_fence.wait().await;
                abort_llm_oneshot(
                    &consumer,
                    &root,
                    &session,
                    active_run.as_deref(),
                    pending.as_deref(),
                    Some(&send_id),
                    Instant::now() + call_timeout,
                )
                .await
            });
            tokio::pin!(cleanup);
            let cleaned = match scope_hold {
                Some(ScopeHold { hold, bound }) => {
                    let answered = tokio::time::timeout(bound, &mut cleanup).await;
                    drop(hold);
                    match answered {
                        Ok(cleaned) => cleaned,
                        Err(_) => cleanup.await,
                    }
                }
                None => cleanup.await,
            };
            let result = match cleaned {
                Ok(result) => {
                    if let Err(error) = &result {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN {runner} cancellation failed: session={session} send={send_id}: {error}");
                    }
                    result
                }
                Err(_) => {
                    let message = format!(
                        "{runner} cancellation cleanup timed out: session={session} send={send_id}"
                    );
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN {message}");
                    Err(LlmRunnerConsumerError::Message(message))
                }
            };
            routes.close().await;
            result
        }))
    }

    pub fn abandon(&mut self, reason: &str) {
        let _ = self.spawn_abort(reason, None);
    }

    pub async fn cancelled_outcome(&mut self, provider: &str) -> LlmOneshotOutcome {
        if self.active_run.is_some() {
            // Once Broca has named a run, cancellation is best-effort cleanup:
            // its reply or refusal must not delay or replace the caller's outcome.
            // Cleanup does not need to discover a run id, so one call budget is enough.
            let _ = self.spawn_abort("caller cancellation", Some(Duration::from_secs(10)));
            return LlmOneshotOutcome::Cancelled;
        }
        if let Err(error) = self.abort().await {
            if crate::llm_runner_consumer::is_scope_owner_mismatch_error(&error) {
                return LlmOneshotOutcome::Emit(llm_oneshot_error_value(
                    llm_oneshot_scope_owner_mismatch_error(provider, &error),
                ));
            }
        }
        LlmOneshotOutcome::Cancelled
    }

    // Cancellation before admission still reports ownership refusals to its
    // caller. The spawned cleanup survives if that caller also stops waiting.
    pub async fn abort(&mut self) -> Result<(), LlmRunnerConsumerError> {
        match self.spawn_abort("caller cancellation", None) {
            Some(task) => task
                .await
                .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?,
            None => Ok(()),
        }
    }
}

impl Drop for AbandonedSendGuard {
    fn drop(&mut self) {
        if self
            .preserve_on_shutdown
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst))
        {
            self.disarm();
        }
        self.abandon("waiter dropped");
    }
}

pub async fn abort_llm_oneshot(
    consumer: &Arc<LlmRunnerConsumer>,
    project_root: &Path,
    session_id: &str,
    active_run_id: Option<&str>,
    queued_submission_id: Option<&str>,
    send_id: Option<&str>,
    deadline: Instant,
) -> Result<(), LlmRunnerConsumerError> {
    use crate::llm_runner_consumer::LlmRunnerSendResponse;
    use cortexkit_role_llm_runner::{capabilities, ops, send_status::SendStatusRequest};

    let groups = consumer.advertised_groups().await;
    let declares = |group: &str| groups.iter().any(|value| value == group);
    let runner = consumer.session_runner_name(session_id);
    let mut logged_skip = false;
    let mut skipped = || {
        if std::mem::replace(&mut logged_skip, true) {
            return;
        }
        eprintln!("[{PREFRONTAL_MODULE_ID}] cancellation skipped: runner={runner} session={session_id} send={send_id:?}; the runner does not declare the operation needed to cancel this send or run");
    };
    let mut runs = BTreeSet::new();
    runs.extend(active_run_id.map(str::to_owned));
    let mut pending = queued_submission_id.map(str::to_owned);
    let mut errors = Vec::new();
    let mut needs_follow = pending.is_some() || active_run_id.is_none();
    let mut followed = false;
    let mut backoff = Duration::from_millis(100);
    while needs_follow {
        if let Some(submission) = pending.take().filter(|_| declares(capabilities::RETRACT)) {
            match consumer
                .retract(project_root, session_id, &submission, send_id)
                .await
            {
                Ok(LlmRunnerRetractOutcome::Retracted) => break,
                Ok(LlmRunnerRetractOutcome::Expired) => return Ok(()),
                Ok(
                    LlmRunnerRetractOutcome::AlreadyStarted | LlmRunnerRetractOutcome::NotPending,
                ) => {}
                Err(error) if crate::llm_runner_consumer::is_scope_owner_mismatch_error(&error) => {
                    return Err(error)
                }
                Err(error) => errors.push(format!("retract {submission}: {error}")),
            }
        }
        let Some(send_id) = send_id.filter(|_| declares(capabilities::SEND_STATUS)) else {
            skipped();
            break;
        };
        if followed {
            tokio::time::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(backoff),
            )
            .await;
            backoff = (backoff * 2).min(Duration::from_secs(1));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            errors.push(format!(
                "cancel_unconfirmed: send {send_id} unresolved at its attempt deadline"
            ));
            break;
        }
        let params =
            serde_json::to_value(SendStatusRequest::new(send_id)).expect("send status serializes");
        followed = true;
        let read = async {
            let reply: Value = consumer
                .call_typed(project_root, session_id, ops::SESSION_SEND_STATUS, params)
                .await?;
            // Without retraction, cancellation cannot stop a send that is still pending.
            if !declares(capabilities::RETRACT)
                && reply["state"] == cortexkit_role_llm_runner::send::states::PENDING
            {
                return Ok(None);
            }
            serde_json::from_value::<LlmRunnerSendResponse>(reply)
                .map(Some)
                .map_err(LlmRunnerConsumerError::Json)
        };
        match tokio::time::timeout(
            remaining,
            crate::bus::broca_run_events::read_as("send_abort", read),
        )
        .await
        {
            Ok(Ok(Some(
                LlmRunnerSendResponse::Active { run_id }
                | LlmRunnerSendResponse::Paused { run_id, .. },
            ))) => {
                runs.insert(run_id);
                needs_follow = false;
            }
            Ok(Ok(Some(LlmRunnerSendResponse::Pending { submission_id, .. }))) => {
                pending = submission_id;
            }
            Ok(Ok(None)) => {
                skipped();
                break;
            }
            Ok(Ok(Some(
                LlmRunnerSendResponse::Finished { .. }
                | LlmRunnerSendResponse::NotDelivered { .. }
                | LlmRunnerSendResponse::DeliveredStepWithoutRun,
            ))) => break,
            Ok(Err(LlmRunnerConsumerError::Module { code, .. })) if code == "unknown_send" => break,
            Ok(Err(error)) if crate::llm_runner_consumer::is_scope_owner_mismatch_error(&error) => {
                return Err(error)
            }
            Ok(Err(error)) => {
                errors.push(format!(
                    "cancel_unconfirmed: send {send_id} follow failed: {error}"
                ));
                break;
            }
            Ok(Ok(Some(LlmRunnerSendResponse::Unknown))) => {
                errors.push(format!(
                    "cancel_unconfirmed: send {send_id} has no recognized receipt"
                ));
                break;
            }
            Err(_) => {
                errors.push(format!(
                    "cancel_unconfirmed: send {send_id} follow timed out"
                ));
                break;
            }
        }
        if needs_follow && Instant::now() >= deadline {
            errors.push(format!(
                "cancel_unconfirmed: send {send_id} unresolved at its attempt deadline"
            ));
            break;
        }
    }
    if !runs.is_empty() && !declares(capabilities::RUN_CANCEL) {
        skipped();
    } else {
        for run_id in runs {
            match consumer.cancel(project_root, session_id, &run_id).await {
                Ok(LlmRunnerCancelOutcome::Stopped | LlmRunnerCancelOutcome::AlreadyEnded { .. }) => {}
                Ok(LlmRunnerCancelOutcome::Missed { state }) => errors.push(format!(
                    "cancel {run_id} missed: {runner} did not stop it and its run.status is {state:?}"
                )),
                Err(error) if crate::llm_runner_consumer::is_scope_owner_mismatch_error(&error) => return Err(error),
                Err(error) => errors.push(format!("cancel {run_id}: {error}")),
            }
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(LlmRunnerConsumerError::Message(errors.join("; ")))
    }
}

/// Upper bound on the extra `run.status` read a contract call makes after its reply is in
/// hand. The reply is already decided; this read only learns how Broca enforced the schema.
pub const ONESHOT_STRUCTURED_STATUS_TIMEOUT: Duration = Duration::from_secs(5);

/// Record a terminal snapshot's report as the run's Mason submission. Answers
/// whether it recorded one; any other snapshot leaves `state` unchanged.
pub fn record_mason_submission(
    task: &ManagerTaskRecord,
    state: &mut crate::llm_runner_consumer::LlmRunnerRunState,
    snapshot: &LlmRunnerStatusSnapshot,
) -> bool {
    if crate::finalization_contract::contract_agent(task.agent.as_deref())
        != Some(crate::finalization_contract::ContractAgent::Mason)
        || !matches!(
            snapshot.state,
            Some(
                LlmRunnerLineageRunState::Completed
                    | LlmRunnerLineageRunState::BudgetExhausted
                    | LlmRunnerLineageRunState::ContextCeiling
                    | LlmRunnerLineageRunState::Error
                    | LlmRunnerLineageRunState::Cancelled
                    | LlmRunnerLineageRunState::Interrupted
                    | LlmRunnerLineageRunState::MaxSteps
            )
        )
    {
        return false;
    }
    let Some(run_id) = snapshot.run_id.as_deref() else {
        return false;
    };
    if !state.mason_run_anchors.get(run_id).is_some_and(|at| {
        crate::finalization_contract::mason_run_in_task_window(task, state, run_id, *at)
    }) {
        return false;
    }
    let Some(report) = snapshot.structured_output.as_ref().filter(|report| {
        matches!(report.validation.as_str(), "failed" | "absent")
            || report.submitted_reply().is_some()
    }) else {
        return false;
    };
    if crate::finalization_contract::mason_report_captured(task, state, run_id) {
        return false;
    }
    state.mason_submissions.insert(
        run_id.to_owned(),
        crate::finalization_contract::MasonSubmission {
            run_id: run_id.to_owned(),
            started_at: task.started_at.unwrap_or(task.time_created),
            snapshotted_at: now_ms(),
            report: serde_json::to_value(report).expect("a run report is plain JSON"),
        },
    );
    state.mason_report_retries.remove(run_id);
    true
}

/// What Broca reported about a contract call's structured output. A per-run status already
/// read for the outcome is the answer, whether or not it carries a `structured_output`
/// member; otherwise the run's own status is read once. `None` when Broca says nothing (the
/// runner did not admit the schema, or the read failed): the call's observation row then
/// records enforcement `none`.
pub async fn oneshot_structured_output_report(
    consumer: &Arc<LlmRunnerConsumer>,
    project_root: &Path,
    session_id: &str,
    run_id: Option<&str>,
    status: Option<&crate::llm_runner_consumer::LlmRunnerStatusSnapshot>,
) -> Option<crate::structured_output::RunReport> {
    if let Some(status) =
        status.filter(|status| status.structured_output.is_some() || status.run_id.is_some())
    {
        return status.structured_output.clone();
    }
    let run_id = run_id?;
    match tokio::time::timeout(
        ONESHOT_STRUCTURED_STATUS_TIMEOUT,
        crate::bus::broca_run_events::read_as(
            "oneshot",
            consumer.status_snapshot(project_root, session_id, Some(run_id)),
        ),
    )
    .await
    {
        Ok(Ok(status)) => status.structured_output,
        _ => None,
    }
}

pub fn llm_oneshot_pause_outcome(
    provider: &str,
    reason: Option<&str>,
    error: Option<&Value>,
) -> LlmOneshotError {
    let reason_label = llm_oneshot_pause_reason_label(reason);
    let detail = llm_oneshot_pause_detail(reason, error);
    LlmOneshotError {
        code: "oneshot_paused".to_string(),
        message: format!("run paused ({reason_label}) on provider {provider}: {detail}"),
    }
}

pub fn llm_oneshot_pause_reason_label(reason: Option<&str>) -> String {
    let Some(reason) = reason.map(str::trim).filter(|reason| !reason.is_empty()) else {
        return "Unknown".to_string();
    };
    if reason.eq_ignore_ascii_case("auth_required") || reason == "authRequired" {
        return "AuthRequired".to_string();
    }
    let label = reason
        .split(['_', '-', ' '])
        .filter(|segment| !segment.is_empty())
        .map(|segment| {
            let mut chars = segment.chars();
            match chars.next() {
                Some(first) => {
                    let mut word = String::new();
                    word.extend(first.to_uppercase());
                    word.push_str(chars.as_str());
                    word
                }
                None => String::new(),
            }
        })
        .collect::<String>();
    if label.is_empty() {
        "Unknown".to_string()
    } else {
        label
    }
}

pub fn llm_oneshot_pause_detail(reason: Option<&str>, error: Option<&Value>) -> String {
    if let Some(message) = error.and_then(|error| match error {
        Value::String(message) => Some(message.clone()),
        Value::Object(map) => map
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| Some(Value::Object(map.clone()).to_string())),
        other => Some(other.to_string()),
    }) {
        if !message.trim().is_empty() {
            return message;
        }
    }
    match reason {
        Some("auth_required") | Some("AuthRequired") | Some("authRequired") => {
            "credential needs re-auth".to_string()
        }
        Some(reason) if !reason.trim().is_empty() => format!("pause reason {reason}"),
        _ => "pause reason unavailable".to_string(),
    }
}

pub fn llm_oneshot_scope_owner_mismatch_error(
    provider: &str,
    error: &crate::llm_runner_consumer::LlmRunnerConsumerError,
) -> LlmOneshotError {
    LlmOneshotError {
        code: "scope_owner_mismatch".to_string(),
        message: with_provider(provider, &error.to_string()),
    }
}

pub fn llm_oneshot_cancelled_error(provider: &str) -> LlmOneshotError {
    LlmOneshotError {
        code: "aborted".to_string(),
        message: with_provider(provider, "llm.oneshot was cancelled before completion"),
    }
}

/// Broca stopped the run itself: a tool dispatch came back ambiguous, or a Broca restart
/// ended the run in flight. Either way it is distinct from a cancel (`aborted`), and the
/// caller decides whether to resend. The message names any calls whose side effects may
/// have happened, so a person knows what to check.
pub fn llm_oneshot_interrupted_error(provider: &str, calls: Option<&[String]>) -> LlmOneshotError {
    let calls = match calls {
        Some([]) => "no tool call was in doubt".to_string(),
        Some(calls) => format!(
            "tool calls that may have taken effect: {}",
            calls.join(", ")
        ),
        None => "Broca did not list the tool calls in doubt".to_string(),
    };
    LlmOneshotError {
        code: "interrupted".to_string(),
        message: with_provider(
            provider,
            &format!(
                "llm.oneshot was interrupted by Broca before completion (a Broca restart or an ambiguous tool dispatch); {calls}"
            ),
        ),
    }
}

pub fn llm_oneshot_unknown_run_error(provider: &str) -> LlmOneshotError {
    LlmOneshotError {
        code: "run_state_unknown".to_string(),
        message: with_provider(
            provider,
            "Broca reported no known state for the llm.oneshot run; its outcome is unknown",
        ),
    }
}

pub fn llm_finished_send_error(provider: &str, reason: &str) -> LlmOneshotError {
    LlmOneshotError {
        code: "finished_run_status".to_string(),
        message: with_provider(provider, &format!("Broca finished the run with reason {reason}, but its status did not provide a recognized terminal outcome")),
    }
}

pub fn llm_send_outcome_unknown() -> LlmOneshotError {
    LlmOneshotError {
        code: "outcome_unknown".into(),
        message:
            "Broca accepted the send but cannot confirm delivery; the send will not be repeated"
                .into(),
    }
}

pub(super) fn llm_oneshot_no_output(provider: &str) -> LlmOneshotError {
    LlmOneshotError {
        code: "no_output".to_string(),
        message: with_provider(provider, "llm.oneshot finished without assistant text"),
    }
}

pub fn llm_oneshot_status_outcome(
    provider: &str,
    read: &LlmRunnerReadSnapshot,
    status: &LlmRunnerStatusSnapshot,
) -> Option<Result<String, LlmOneshotError>> {
    if status.runner_wait() || status.state == Some(LlmRunnerLineageRunState::Unrecognized) {
        return None;
    }
    if let Some(code) = status.resource_limit_end() {
        return Some(Err(LlmOneshotError {
            code: code.into(),
            message: status.resource_limit_report().unwrap_or_default(),
        }));
    }
    let lineage_error = read
        .lineage_state
        .error
        .as_ref()
        .and_then(|error| serde_json::to_value(error).ok());
    if matches!(status.state, Some(LlmRunnerLineageRunState::Paused)) {
        if matches!(
            status.pause_reason,
            Some(
                crate::llm_runner_consumer::LlmRunnerPauseReason::Restart
                    | crate::llm_runner_consumer::LlmRunnerPauseReason::AccountLimit
                    | crate::llm_runner_consumer::LlmRunnerPauseReason::Other(_)
            )
        ) {
            return None;
        }
        return Some(Err(llm_oneshot_pause_outcome(
            provider,
            status
                .reason
                .as_deref()
                .or(read.lineage_state.reason.as_deref()),
            status.error.as_ref().or(lineage_error.as_ref()),
        )));
    }
    if let Some(error) = status.error.as_ref() {
        return Some(Err(llm_oneshot_error_from_value(provider, error)));
    }
    // A refused run finished cleanly at Broca and may have left the model's reasoning;
    // that reasoning is not an answer.
    if status.provider_refused()
        && matches!(
            status.state,
            Some(
                LlmRunnerLineageRunState::Idle
                    | LlmRunnerLineageRunState::Completed
                    | LlmRunnerLineageRunState::MaxSteps
            )
        )
    {
        return Some(Err(llm_oneshot_provider_refused_error(provider)));
    }
    match status.state {
        Some(LlmRunnerLineageRunState::Idle | LlmRunnerLineageRunState::Completed) => Some(
            latest_assistant_text(&read.messages).ok_or_else(|| llm_oneshot_no_output(provider)),
        ),
        // A run ends `max_steps` only when the step that reached the limit asked for
        // another tool call; a text-only step at the limit ends `completed`. Any text
        // the run left is therefore an unfinished turn, never the answer.
        Some(LlmRunnerLineageRunState::MaxSteps) => Some(Err(LlmOneshotError {
            code: "max_steps".to_string(),
            message: with_provider(
                provider,
                "llm.oneshot ended at the model step limit: the model asked for another tool call instead of answering.",
            ),
        })),
        Some(LlmRunnerLineageRunState::BudgetExhausted | LlmRunnerLineageRunState::ContextCeiling) => unreachable!("resource limits handled above"),
        Some(LlmRunnerLineageRunState::Cancelled) => Some(Err(llm_oneshot_cancelled_error(provider))),
        Some(LlmRunnerLineageRunState::Interrupted) => Some(Err(llm_oneshot_interrupted_error(
            provider,
            status.indeterminate_tool_calls.as_deref(),
        ))),
        Some(LlmRunnerLineageRunState::Error) => Some(Err(LlmOneshotError {
            code: "llm_runner_error".to_string(),
            message: with_provider(provider, "Broca reported a terminal error"),
        })),
        // Broca holds no record of the run it just accepted: never a success.
        Some(LlmRunnerLineageRunState::Unknown) => Some(Err(llm_oneshot_unknown_run_error(provider))),
        Some(LlmRunnerLineageRunState::TransformUnavailable) => Some(Err(LlmOneshotError {
            code: "transform_unavailable".into(),
            message: with_provider(provider, "Broca ended the run because its transform is unavailable"),
        })),
        Some(
            LlmRunnerLineageRunState::Active
            | LlmRunnerLineageRunState::Paused
            | LlmRunnerLineageRunState::Unrecognized,
        )
        | None => None,
    }
}

pub fn latest_assistant_text(messages: &[CanonicalMessage]) -> Option<String> {
    latest_assistant_reply(messages).map(|reply| reply.text)
}

/// The text [`latest_assistant_reply`] found, and whether it is the model's answer or only
/// its reasoning. A record that stores the text says which, so a reader does not take the
/// model's thinking for its reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssistantReply {
    pub text: String,
    pub reasoning_only: bool,
}

pub fn latest_assistant_reply(messages: &[CanonicalMessage]) -> Option<AssistantReply> {
    let ordered = TranscriptOrder::oldest_first(messages);
    // Prefer the newest assistant message that actually contains text. A trailing
    // reasoning-only message must not hide an earlier final answer.
    if let Some(text) = ordered
        .iter()
        .rev()
        .filter(|message| message.role == "assistant")
        .find_map(|message| {
            let text = message
                .parts
                .iter()
                .filter_map(|part| match part {
                    CanonicalPart::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("");
            (!text.trim().is_empty()).then_some(text)
        })
    {
        return Some(AssistantReply {
            text,
            reasoning_only: false,
        });
    }

    // Reasoning is a last-resort fallback only when no assistant message anywhere
    // has text; feeding it alongside a real answer corrupts JSON contract replies.
    ordered
        .iter()
        .rev()
        .find(|message| message.role == "assistant")
        .and_then(|message| {
            let reasoning = message
                .parts
                .iter()
                .filter_map(|part| match part {
                    CanonicalPart::Reasoning { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("");
            (!reasoning.trim().is_empty()).then_some(AssistantReply {
                text: reasoning,
                reasoning_only: true,
            })
        })
}

/// The error a oneshot-shaped call reports when the provider refused its input.
pub fn llm_oneshot_provider_refused_error(provider: &str) -> LlmOneshotError {
    LlmOneshotError {
        code: crate::llm_runner_consumer::PROVIDER_REFUSED.to_string(),
        message: format!(
            "{} (Broca reported the final step's finish reason as content_filter); the same model refuses the same input again, so it was not retried on it",
            crate::llm_runner_consumer::provider_refusal_reason(provider)
        ),
    }
}

pub fn llm_oneshot_error_from_consumer(
    provider: &str,
    error: LlmRunnerConsumerError,
) -> LlmOneshotError {
    match error {
        LlmRunnerConsumerError::RunPaused(paused) => LlmOneshotError {
            code: "run_paused".into(),
            message: with_provider(
                provider,
                &format!(
                    "run_paused: run {} is paused ({})",
                    paused.run_id, paused.reason
                ),
            ),
        },
        LlmRunnerConsumerError::Module {
            code,
            message,
            detail,
            ..
        } => {
            if let Some(reason) =
                crate::llm_runner_consumer::wal_newer_writer_reason(&code, detail.as_ref())
            {
                return LlmOneshotError {
                    code,
                    message: reason,
                };
            }
            if let Some(reason) =
                crate::llm_runner_consumer::scope_refusal_reason(&code, detail.as_ref())
            {
                return LlmOneshotError {
                    code,
                    message: reason,
                };
            }
            LlmOneshotError {
                code,
                message: with_provider(provider, &message),
            }
        }
        other => LlmOneshotError {
            code: "llm_runner_error".to_string(),
            message: with_provider(provider, &other.to_string()),
        },
    }
}

pub fn llm_oneshot_error_from_value(provider: &str, error: &Value) -> LlmOneshotError {
    let provider_code = error
        .get("provider_code")
        .or_else(|| error.get("providerCode"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| error.to_string());
    let code = provider_code.unwrap_or("llm_runner_error").to_string();
    let message = if provider_code == Some("request_invalid") {
        crate::llm_runner_consumer::describe_broca_run_error(error).unwrap_or(message)
    } else {
        message
    };
    LlmOneshotError {
        code,
        message: with_provider(provider, &message),
    }
}

pub fn with_provider(provider: &str, message: &str) -> String {
    if message
        .to_ascii_lowercase()
        .contains(&provider.to_ascii_lowercase())
    {
        message.to_string()
    } else {
        format!("provider {provider}: {message}")
    }
}

pub fn llm_oneshot_error_value(error: LlmOneshotError) -> Value {
    json!({ "error": { "code": error.code, "message": error.message } })
}

use super::{hold_worker_send, parse_run_state, LlmRunnerEffectExecutor};
impl LlmRunnerEffectExecutor {
    pub async fn hold_new_message(
        &self,
        session: &str,
        effect_id: &str,
        payload: Value,
    ) -> Result<(), String> {
        let task = self.task_for_session(session).map_err(|e| e.to_string())?;
        let lock = self.run_state_lock(&task.background_task_id).await;
        let _guard = lock.lock().await;
        let task = self.task_for_session(session).map_err(|e| e.to_string())?;
        let mut state = parse_run_state(&task);
        hold_worker_send(&mut state, effect_id, payload);
        self.update_run_state(&task.background_task_id, state)
            .map_err(|e| e.to_string())
    }
}

/// Keep the route identity selected by routing beside an attempt. Cooldown capture
/// must use this identity rather than rebuilding a provider/model key from the
/// normalized send payload, which omits route variants and capacity aliases.
///
/// `decision_id` is the routing decision this attempt runs under, and it is what
/// lets the attempt's terminal outcome reach routing once it settles. `None` means
/// this attempt selected no route of its own (a roster or operator pin, a leg that
/// replays a frozen route), and any decision id inherited from a predecessor's
/// context is dropped rather than carried under a decision that did not choose
/// this attempt's route. `decision_surface` is the routing surface that made the
/// decision, stored beside it as `decisionSurface` so its outcome can go back to
/// that surface. `project_id` is the connection that selected it, not a folder
/// inferred during a later report. Both are dropped with the decision id.
pub fn route_metadata_json(
    context_json: Option<String>,
    route_key: &str,
    capacity_key: Option<&str>,
    decision_id: Option<&str>,
    decision_surface: crate::routing_cooldown::DecisionSurface,
    project_id: Option<&str>,
) -> Option<String> {
    let mut context = context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    let Some(object) = context.as_object_mut() else {
        return context_json;
    };
    object.insert("routeKey".to_string(), json!(route_key));
    if let Some(capacity_key) = capacity_key.filter(|key| !key.trim().is_empty()) {
        object.insert("capacityKey".to_string(), json!(capacity_key));
    }
    let surface_key = crate::routing_cooldown::DecisionSurface::RECORD_KEY;
    match decision_id.filter(|decision_id| !decision_id.trim().is_empty()) {
        Some(decision_id) => {
            object.insert("decisionId".to_string(), json!(decision_id));
            object.insert(surface_key.to_string(), json!(decision_surface));
            match project_id {
                Some(project) => {
                    object.insert("project_id".into(), json!(project));
                }
                None => {
                    object.remove("project_id");
                }
            }
        }
        None => {
            object.remove("decisionId");
            object.remove(surface_key);
            object.remove("project_id");
        }
    }
    Some(context.to_string())
}

/// The exhausted account a structured error names, wherever the typed Broca error sits
/// inside it (see [`crate::llm_runner_consumer::account_scoped_limit`]).
pub fn account_scoped_limit_in(
    structured_error: Option<&Value>,
) -> Option<crate::llm_runner_consumer::AccountScopedLimit> {
    rate_limit_error_sources(structured_error)
        .into_iter()
        .find_map(crate::llm_runner_consumer::account_scoped_limit)
}

pub fn llm_runner_error_value(error: &LlmRunnerConsumerError) -> Value {
    match error {
        LlmRunnerConsumerError::Module {
            method,
            code,
            message,
            ..
        } => json!({
            "method": method,
            "code": code,
            "message": message,
        }),
        LlmRunnerConsumerError::RunPaused(paused) => {
            json!({"code": "run_paused", "detail": paused, "message": error.to_string()})
        }
        LlmRunnerConsumerError::Message(message) | LlmRunnerConsumerError::Unavailable(message) => {
            json!({"message": message})
        }
        LlmRunnerConsumerError::Json(error) => json!({"message": error.to_string()}),
        LlmRunnerConsumerError::HistoryChanged => json!({"message": error.to_string()}),
    }
}

pub fn mint_uuid_like() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed) as u128;
    let pid = std::process::id() as u128;
    let mut value = nanos ^ (counter << 64) ^ (pid << 32);
    value &= !(0xf_u128 << 76);
    value |= 0x4_u128 << 76;
    value &= !(0b11_u128 << 62);
    value |= 0b10_u128 << 62;
    format!(
        "{:#010x}-{:#06x}-{:#06x}-{:#06x}-{:#014x}",
        (value >> 96) as u32,
        ((value >> 80) & 0xffff) as u16,
        ((value >> 64) & 0xffff) as u16,
        ((value >> 48) & 0xffff) as u16,
        value & 0xffff_ffff_ffff
    )
    .replace("0x", "")
}

use crate::llm_runner_consumer::{broca_usage_from_value, BrocaUsage};
use prefrontal_core::consult::types::LlmAttemptRecord;
use prefrontal_core_store::AlfonsoCoreStore;

pub struct ObserveRunGuard {
    pub store: Arc<AlfonsoCoreStore>,
    pub kind: &'static str,
    pub run_key: String,
    /// The bind session the run sends to.
    pub session_id: String,
    pub finished: bool,
}

impl ObserveRunGuard {
    #[cfg(any(test, feature = "test-support"))]
    pub fn start(
        store: Arc<AlfonsoCoreStore>,
        kind: &'static str,
        run_key: String,
        session_id: &str,
        project_root: &Path,
        model: &str,
        started_at_ms: i64,
    ) -> Self {
        if let Err(error) = store.start_observe_run(
            kind,
            &run_key,
            session_id,
            &project_root.to_string_lossy(),
            model,
            started_at_ms,
        ) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN could not record {kind} run start: {error}");
        }
        Self::recorded(store, kind, run_key, session_id)
    }

    pub fn recorded(
        store: Arc<AlfonsoCoreStore>,
        kind: &'static str,
        run_key: String,
        session_id: &str,
    ) -> Self {
        Self {
            store,
            kind,
            run_key,
            session_id: session_id.to_string(),
            finished: false,
        }
    }

    pub fn finish(&mut self, state: &str, detail: Value) {
        if self.finished {
            return;
        }
        if let Err(error) = self.store.finish_observe_run(
            self.kind,
            &self.run_key,
            state,
            now_ms(),
            &detail.to_string(),
        ) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN could not record {} run finish: {error}",
                self.kind
            );
        }
        // A finished run never sends to its session again, so its Entorhinal
        // binding may end; the session sync sends the end.
        crate::entorhinal_session_sync::mark_run_finished(
            self.store.as_ref(),
            &self.session_id,
            now_ms(),
        );
        self.finished = true;
    }
}

impl Drop for ObserveRunGuard {
    fn drop(&mut self) {
        self.finish("failed", json!({ "errorCode": "cancelled" }));
    }
}

pub fn detail_with_usage(detail: Value, usage: Option<&BrocaUsage>) -> Value {
    let Some(usage) = usage else {
        return detail;
    };
    let mut detail = detail;
    if let Some(object) = detail.as_object_mut() {
        object.insert("usage".to_string(), usage.as_json_value());
        return detail;
    }
    json!({ "usage": usage.as_json_value() })
}

pub fn lineage_usage(snapshot: &LlmRunnerReadSnapshot) -> Option<BrocaUsage> {
    broca_usage_from_value(snapshot.lineage_state.usage.as_ref())
}

/// The session string Broca echoes back on tool-call routes for this session: the
/// gather registry must be keyed by THIS form so record_evidence lookups match.
pub fn gather_wire_session(session_id: &str) -> String {
    crate::llm_runner_consumer::wrap_broca_session(session_id)
}

pub fn consult_route_identity(attempt: &LlmAttemptRecord) -> Option<(String, String)> {
    let metadata = attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let route_key = metadata.as_ref().and_then(|value| {
        value
            .get("routeKey")
            .or_else(|| value.get("route_key"))
            .and_then(Value::as_str)
            .filter(|route| !route.trim().is_empty())
            .map(str::to_owned)
            .or_else(|| {
                value
                    .get("member")
                    .and_then(|member| member.get("routeKey").or_else(|| member.get("route_key")))
                    .and_then(Value::as_str)
                    .filter(|route| !route.trim().is_empty())
                    .map(str::to_owned)
            })
    });
    let capacity_key = metadata.as_ref().and_then(|value| {
        value
            .get("capacityKey")
            .or_else(|| value.get("capacity_key"))
            .and_then(Value::as_str)
            .filter(|capacity| !capacity.trim().is_empty())
            .map(str::to_owned)
            .or_else(|| {
                value
                    .get("member")
                    .and_then(|member| {
                        member
                            .get("capacityKey")
                            .or_else(|| member.get("capacity_key"))
                    })
                    .and_then(Value::as_str)
                    .filter(|capacity| !capacity.trim().is_empty())
                    .map(str::to_owned)
            })
    });
    if let Some(route_key) = route_key {
        let capacity_key = capacity_key.or_else(|| capacity_from_route_key(&route_key))?;
        return Some((route_key, capacity_key));
    }

    // This fallback keeps attempts written before route metadata was added readable.
    // Newly prepared attempts always take the metadata branch above.
    let payload = serde_json::from_str::<Value>(&attempt.send_payload_json).ok()?;
    let route_key = payload
        .get("routeKey")
        .or_else(|| payload.get("route_key"))
        .and_then(Value::as_str)
        .filter(|route| !route.trim().is_empty())
        .map(str::to_owned);
    let model = payload.get("model")?;
    let provider = model
        .get("provider")
        .or_else(|| model.get("providerID"))
        .or_else(|| model.get("providerId"))
        .and_then(Value::as_str)?;
    let model_id = model
        .get("model")
        .or_else(|| model.get("modelID"))
        .or_else(|| model.get("modelId"))
        .and_then(Value::as_str)?;
    let capacity = payload
        .get("capacityKey")
        .or_else(|| payload.get("capacity_key"))
        .and_then(Value::as_str)
        .filter(|capacity| !capacity.trim().is_empty())
        .map(str::to_owned)
        .or_else(|| Some(format!("{provider}/{model_id}")))?;
    let route = route_key.unwrap_or_else(|| {
        let variant = model.get("variant").and_then(Value::as_str);
        match variant.filter(|variant| !variant.is_empty()) {
            Some(variant) => format!("{provider}/{model_id}/{variant}"),
            None => capacity.clone(),
        }
    });
    Some((route, capacity))
}

/// The project root an attempt's Broca session is bound to. It is the consult's
/// caller directory, except for an attempt that reads the repository: an aggregator
/// merge with repository reads, and every consult gather (the initial gather, a
/// verdict merge's delta gather, a spec targeted gather). Those bind to the root
/// their registry context names, which is the detached checkout of the pinned
/// evidence commit whenever the consult has one, so their read tools resolve paths
/// inside that commit and never in the caller's live working tree. Send, status,
/// cancellation, harvest and transcript reads use the same recorded checkout.
/// Repository-reading sends carry it in their scope's workdir, not bind labels.
pub fn consult_attempt_session_bind(attempt: &LlmAttemptRecord, caller_directory: &str) -> PathBuf {
    spec_merge_checkout(attempt.registry_context_json.as_deref())
        .or_else(|| consult_gather_session_root(attempt.registry_context_json.as_deref()))
        .unwrap_or_else(|| PathBuf::from(caller_directory))
}

/// The read root a consult gather attempt recorded when it was prepared, if the
/// attempt is a gather. Its snippets are resolved against the same root, so the
/// session must bind there too.
pub fn consult_gather_session_root(registry_context_json: Option<&str>) -> Option<PathBuf> {
    let context: Value = serde_json::from_str(registry_context_json?).ok()?;
    context
        .get("gatherRoot")
        .and_then(Value::as_str)
        .filter(|root| !root.trim().is_empty())
        .map(PathBuf::from)
}

/// The key under which a round sent into the seat's existing session stores its
/// fresh-session form beside the send. Broca never sees it (the send strips it); a
/// successor in the same round, or the next round's fallback, reads it back.
pub const SEAT_FRESH_SESSION_KEY: &str = "seat_fresh_session";

/// Registry-context key holding the detached checkout the merge session is bound to.
pub const SPEC_MERGE_CHECKOUT_CONTEXT_KEY: &str = "repositoryReadCheckout";

/// The detached checkout a merge attempt's session is bound to, if its registry
/// context names one.
pub fn spec_merge_checkout(registry_context_json: Option<&str>) -> Option<PathBuf> {
    let context: Value = serde_json::from_str(registry_context_json?).ok()?;
    context
        .get(SPEC_MERGE_CHECKOUT_CONTEXT_KEY)
        .and_then(Value::as_str)
        .filter(|checkout| !checkout.trim().is_empty())
        .map(PathBuf::from)
}

#[cfg(test)]
mod oneshot_error_tests {
    use super::*;
    use crate::llm_runner_consumer::{mapped_module_error, OP_SESSION_SEND};

    #[test]
    fn oneshot_admission_error_keeps_the_refusal_code_when_wording_changes() {
        let mut refusal: subc_protocol::ErrorBody = serde_json::from_str(include_str!(
            "../../../../test-vectors/broca-refusal-class-v1/core-plan-send/credentials_unavailable.after.json"
        ))
        .unwrap();
        let read = |body| {
            llm_oneshot_error_from_consumer("anthropic", mapped_module_error(OP_SESSION_SEND, body))
        };
        assert_eq!(read(refusal.clone()).code, "transient");
        refusal.message = "There is no credential listing yet.".into();
        assert_eq!(read(refusal).code, "transient");
        let permanent = read(subc_protocol::ErrorBody {
            code: "open_failed".into(),
            message: "No credential matches this provider.".into(),
            detail: Some(json!({"class":"permanent"})),
        });
        assert_eq!(permanent.code, "open_failed");
        assert_eq!(
            permanent.message,
            "provider anthropic: No credential matches this provider."
        );
    }

    #[test]
    fn oneshot_run_error_uses_only_the_provider_code() {
        let sample: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/thalamus-output-limit-v1/run-result-output-limit.json"
        ))
        .unwrap();
        let mut error = sample["result"]["error"].clone();
        let read = |error: &Value| llm_oneshot_error_from_value("opencode", error).code;
        assert_eq!(read(&error), "output_limit");
        error["message"] = json!("No credential matches this provider.");
        assert_eq!(read(&error), "output_limit");
        error["provider_code"] = json!("open_failed");
        assert_eq!(read(&error), "open_failed");
        error.as_object_mut().unwrap().remove("provider_code");
        assert_eq!(read(&error), "llm_runner_error");
    }
}
