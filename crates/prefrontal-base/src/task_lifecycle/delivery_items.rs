use crate::ask_reminder::{answer_id, work_prompt_target};
use crate::clock::now_ms;
use crate::core_context::ManagerObservable;
#[cfg(any(test, feature = "test-support"))]
use crate::delivery::failure_notice_worktree_line;
use crate::llm_runner_consumer::service_items::route_identity_for_task;
use crate::llm_runner_consumer::SESSION_SEND_FRAME_KEY;
use crate::op_error::ManagerOpError;
use crate::parked_ask_prompt::first_sentence;
use crate::system_reminder::system_reminder;
use crate::task_lifecycle::failure_reason::{notice_reason, NoticeReason};
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::resolve_model_key;
use crate::task_lifecycle::work_recovery_items::route_switch_lines;
use crate::task_lifecycle::work_recovery_items::session_error_auto_resume_state;
use crate::task_lifecycle::work_session_items::sanitize_broca_text;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::worker_substrate;
use crate::work_run_state::BROCA_CONTEXT_REVIVAL_KEY;
#[cfg(any(test, feature = "test-support"))]
use crate::worker_run_limits::INITIAL_PROMPT_UNDELIVERED;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core::ask::types::AskRecipientKind;
use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::ask::types::SilencePolicyMode;
use prefrontal_core::ask::AskStore;
use prefrontal_core::campaign::CampaignStore;
use prefrontal_core::consult::types::ConsultKind;
use prefrontal_core::consult::ConsultStore;
use prefrontal_core::consult::LifecyclePhase;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::canonical::TranscriptOrder;
use prefrontal_core::manager::completion_gate::CompletionDecision;
use prefrontal_core::manager::is_substrate_owner;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::work_graph::types::WorkItemStatus;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

pub fn reply_deadline(budget_ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(budget_ms)
}

pub fn remaining_reply_budget(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

// A route-selection block can expire for many queued launches at once. Bound admissions to
// avoid a burst of first sends that immediately trips the provider's turn limit.
pub const FIRST_SENDS_PER_WINDOW: usize = 4;
pub const FIRST_SEND_WINDOW_MS: i64 = 15_000;
pub const INITIAL_LAUNCH_WINDOW_KEY: &str = "initial-launch-window";

/// When each starting task was last held back by the limit above, by task id. A launch that
/// waits for its place is healthy, however long the line is.
#[derive(Clone, Default)]
pub struct LaunchesHeldBack(std::sync::Arc<Mutex<HashMap<String, i64>>>);

impl LaunchesHeldBack {
    /// Drops the entries of tasks that ended while they waited.
    const KEEP_MS: i64 = 60 * 60_000;

    pub fn note(&self, task_id: &str, now: i64) {
        let mut held = self.0.lock().expect("held launches poisoned");
        held.retain(|_, at| now.saturating_sub(*at) < Self::KEEP_MS);
        held.insert(task_id.to_owned(), now);
    }

    pub fn last(&self, task_id: &str) -> Option<i64> {
        self.0
            .lock()
            .expect("held launches poisoned")
            .get(task_id)
            .copied()
    }

    pub fn forget(&self, task_id: &str) {
        self.0
            .lock()
            .expect("held launches poisoned")
            .remove(task_id);
    }
}

pub fn load_launch_window(store: &AlfonsoCoreStore, key: &str) -> HashMap<String, Vec<i64>> {
    store
        .load_module_config(key)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuedTask {
    pub model_key: String,
    pub queued_at: i64,
    pub resume: bool,
    pub auth_resend: bool,
    pub project: Option<String>,
    pub project_root: Option<String>,
    pub prompt: bool,
    pub account_retry_at: Option<i64>,
    pub routing_outage_deadline: Option<i64>,
    /// The entry keeps a message that the runner refused. It is sent again without taking a
    /// place: the worker still holds its own, or is paused.
    pub refused_send: bool,
    /// How often this resume was tried without getting through, and when last.
    pub resume_tries: Option<(u32, i64)>,
}
prefrontal_core::held_bytes!(QueuedTask {
    model_key,
    project,
    project_root
});

pub use crate::llm_runner_consumer::refused_send::SlotPrompt;

pub fn slot_prompt_eligible(task: &ManagerTaskRecord) -> bool {
    task.finalized_at.is_none()
        && (task.can_follow_up()
            || (matches!(
                task.task_state.as_deref(),
                Some("detached_running" | "detached_pending")
            ) && task
                .session_id
                .as_deref()
                .is_some_and(|session| !session.is_empty())))
}

pub fn slot_prompt(task: &ManagerTaskRecord) -> Option<SlotPrompt> {
    let prompt = crate::llm_runner_consumer::refused_send::read_slot_prompt(task)?;
    if !prompt.refused_sends.is_empty() {
        return (crate::llm_runner_consumer::refused_send::refused_send_is_live(task)
            && prompt
                .refused_sends
                .iter()
                .all(|send| task.session_id.as_deref() == Some(send.session_id.as_str())))
        .then_some(prompt);
    }
    if !slot_prompt_eligible(task) {
        return None;
    }
    (prompt.run_started_at == task.started_at).then_some(prompt)
}

impl QueuedTask {
    pub fn new(model_key: String, queued_at: i64) -> Self {
        Self {
            model_key,
            queued_at,
            resume: false,
            auth_resend: false,
            project: None,
            project_root: None,
            prompt: false,
            account_retry_at: None,
            routing_outage_deadline: None,
            refused_send: false,
            resume_tries: None,
        }
    }

    pub fn from_record(task: &ManagerTaskRecord, fallback_queued_at: i64) -> Self {
        let mut queued = Self::new(
            resolve_model_key(task),
            task.queued_at.unwrap_or(fallback_queued_at),
        );
        if let Some(progress) = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        {
            let wait = &progress["masonAccountLaunchWait"]["wait"];
            queued.account_retry_at = wait["retry_at"].as_i64();
            if wait["reason"] == crate::routing_wait::ROUTING_OUTAGE {
                queued.routing_outage_deadline = wait["deadline"].as_i64();
            }
        }
        if let Some(prompt) = slot_prompt(task) {
            queued.queued_at = prompt.queued_at;
            queued.prompt = true;
            queued.refused_send = !prompt.refused_sends.is_empty();
        }
        if task
            .agent
            .as_deref()
            .is_some_and(crate::worktree::is_mason_worktree_eligible)
        {
            let worktree = parse_worktree(task);
            queued.project_root = worktree
                .as_ref()
                .map(|wt| wt.repo_root.clone())
                .or_else(|| task.parent_directory.clone());
            queued.project = task
                .concurrency_group
                .clone()
                .or_else(|| worktree.and_then(|wt| wt.project_id_hint))
                .or_else(|| queued.project_root.clone());
        }
        queued
    }

    pub(super) fn for_auth_resend(task: &ManagerTaskRecord, at: i64) -> Self {
        let mut queued = Self::from_record(task, at);
        queued.queued_at = at;
        queued.auth_resend = true;
        queued.prompt = false;
        queued.refused_send = false;
        queued.account_retry_at = None;
        queued.routing_outage_deadline = None;
        queued
    }
}

/// The newest non-compaction message timestamp (0 if empty), used to bind completion
/// claims to the transcript read independently of per-message ordering.
pub fn newest_message_ms(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
) -> i64 {
    messages
        .iter()
        .filter(|m| !m.is_compaction)
        .map(|m| m.created_at)
        .max()
        .unwrap_or(0)
}

/// Harvest the worker's complete Mason declaration while retaining any newer human-readable
/// summary. The tagged JSON is the durable delivery contract consumed by `work.show`; parsing it
/// only for finalization checks and then persisting an unrelated summary loses that contract.
pub fn annotate_commitless_report_delivery(text: String) -> String {
    let value = crate::delivery::work_surface_delivery_value(Some(&text));
    if !value.is_object() {
        return text;
    }
    let sha_empty = value
        .get("commit_sha")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|sha| !sha.is_empty())
        .is_none();
    if !sha_empty {
        return text;
    }
    crate::finalization_contract::inject_delivery_arm(
        &text,
        crate::finalization_contract::COMMITLESS_REPORT,
        crate::finalization_contract::COMMITLESS_REPORT,
    )
}

const HARVEST_STATUS_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) async fn annotate_completed_delivery_stray_dirty(
    task: &ManagerTaskRecord,
    text: String,
) -> String {
    if !crate::finalization_contract::can_inject_stray_dirty_paths(&text) {
        return text;
    }
    let Some(worktree) = parse_worktree(task) else {
        return text;
    };
    let deadline = Instant::now() + HARVEST_STATUS_TIMEOUT;
    let mut status = tokio::task::spawn_blocking(move || {
        if Instant::now() >= deadline || !Path::new(&worktree.path).is_dir() {
            return None;
        }
        worktree.recorded_dirty_status_until(&worktree.branch, deadline)
    });
    let Ok(Ok(Some(dirty))) = tokio::time::timeout_at(deadline.into(), &mut status).await else {
        status.abort();
        return text;
    };
    let declared = crate::delivery::work_surface_delivery_value(Some(&text))
        .get("changed_files")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let (_declared_dirty, stray) =
        crate::finalization_contract::classify_declared_set_dirtiness(&dirty, &declared);
    crate::finalization_contract::inject_stray_dirty_paths(&text, &stray)
}

pub fn build_completion_result_text(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    started_at: i64,
) -> Option<String> {
    let summary = build_result_text(messages, started_at);
    // The declaration block is fenced on the same run anchor as the summary. The host returns
    // the session's whole transcript, so an unfenced scan returned the previous run's block on
    // its own when a follow-up run had produced nothing, and that old block was recorded as the
    // follow-up's delivery (same head, copied gates). The fence compares the declaring message's
    // host creation time, never when the module copied the text.
    let delivery =
        crate::finalization_contract::latest_mason_result_block_since(messages, started_at);
    match (summary, delivery) {
        (Some(summary), Some(delivery)) => Some(crate::finalization_contract::splice_result_block(
            &summary, &delivery,
        )),
        (None, Some(delivery)) => Some(delivery),
        (summary, None) => summary,
    }
}

/// Build the result-snapshot text from the canonical transcript. Scans NEWEST-first and mirrors the
/// gate's is_assistant_or_tool valid-output scope (preference order: newest assistant text →
/// newest assistant reasoning → tool-call summary → tool-role text → tool-result summary), so EVERY
/// transcript the gate calls Complete yields Some (the gate↔snapshot parity invariant). Empty → None
/// (the snapshot row stores NULL rather than an empty string).
pub fn build_result_text(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    started_at: i64,
) -> Option<String> {
    use prefrontal_core::manager::canonical::CanonicalPart;
    // POST-START SCOPE (mirror the gate's compute_signals): only messages with
    // created_at >= started_at count. If the host ever returns PRE-start carryover despite the
    // `since` hint, the gate completes on post-start signals but this would otherwise persist the
    // STALE pre-start output. Filtering here keeps the snapshot text in lockstep with what the gate
    // validated. (Callers that already pre-scoped pass i64::MIN to opt out.)
    // TEXT: return the Text parts of the MOST RECENT assistant message that HAS some: NOT
    // only the literal last assistant message. The gate's has_valid_output scans ALL post-start
    // messages, so a turn whose final assistant message is stop-only (text/tool-calls in an
    // EARLIER assistant message) passes the gate; scanning only the last here would then yield a
    // NULL write-once snapshot for a genuinely-completed task. Newest-first preserves "the final
    // answer" when the last message does carry text.
    // REASONING is not part of the answer. Joining it above the text put the model's thinking in
    // front of JSON-contract replies (a tagged declaration or a bare token no longer parsed as the
    // reply). It is kept only as the fallback for a transcript whose assistant messages carry no
    // text at all, the same order the one-shot assembler uses (`latest_assistant_text` in
    // llm_runner_consumer), so a reasoning-only transcript the gate calls Complete still yields
    // Some.
    let mut tool_names: Vec<&str> = Vec::new();
    // The result text MUST be non-None for EVERY transcript the gate calls Complete (else the live
    // path writes NULL+completes while recovery sees None→SnapshotFailed→error: the SAME transcript
    // yields `completed` vs `error` by which finalizer ran). So this mirrors the gate's
    // is_assistant_or_tool valid-output role gate EXACTLY. Preference order: (1) the most-recent
    // ASSISTANT message's text: "the final answer"; (1b) the most-recent assistant reasoning when no
    // assistant message has text; (2) any tool-call summary; (3) any TOOL-ROLE text (its reasoning
    // when it has none) the gate counted but no assistant message carried; (4) a tool-result
    // summary. assistant_reasoning and tool_role_text hold the newest non-empty candidates for
    // fallbacks (1b) and (3).
    let mut assistant_reasoning: Option<String> = None;
    let mut tool_role_text: Option<String> = None;
    let ordered = TranscriptOrder::oldest_first(messages);
    for m in ordered.iter().rev().filter(|m| {
        (m.role == "assistant" || m.role == "tool")
            && !m.is_compaction
            && m.created_at >= started_at
    }) {
        let is_assistant = m.role == "assistant";
        let mut text = String::new();
        let mut reasoning = String::new();
        for part in &m.parts {
            let (buffer, t) = match part {
                CanonicalPart::Text { text: t } => (&mut text, t),
                CanonicalPart::Reasoning { text: t } => (&mut reasoning, t),
                CanonicalPart::ToolCall { name, .. } => {
                    tool_names.push(name);
                    continue;
                }
                _ => continue,
            };
            if !t.trim().is_empty() {
                if !buffer.is_empty() {
                    buffer.push('\n');
                }
                buffer.push_str(t);
            }
        }
        let has_text = !text.trim().is_empty();
        if is_assistant && has_text {
            return Some(text); // (1) the final answer.
        }
        let own = if has_text { text } else { reasoning };
        if own.trim().is_empty() {
            continue;
        }
        let slot = if is_assistant {
            &mut assistant_reasoning
        } else {
            &mut tool_role_text
        };
        if slot.is_none() {
            *slot = Some(own);
        }
    }
    // (1b) REASONING fallback: no post-start assistant message carries text, so the newest
    // assistant reasoning is the only answer-like output (parity: the gate counts it as output).
    if let Some(reasoning) = assistant_reasoning {
        return Some(reasoning);
    }
    // (2) TOOL-CALL fallback: a turn whose only output across all messages is tool calls (no
    // text/reasoning) still legitimately completed (the gate counts a ToolCall as valid output).
    // Summarize them so `background_output` shows what the task did instead of nothing.
    if !tool_names.is_empty() {
        // tool_names were collected NEWEST-first (the scan iterates .rev()); reverse for a natural
        // chronological summary in `background_output`.
        tool_names.reverse();
        return Some(format!(
            "(completed with tool calls: {})",
            tool_names.join(", ")
        ));
    }
    // (3) TOOL-ROLE TEXT fallback: the gate counts a non-empty Text/Reasoning part on a TOOL-role
    // message as valid output too, but it is not "the final answer", so it ranks below an assistant
    // message + tool calls. Without this a completion whose only post-start output is tool-role text
    // would build None → live writes NULL+completes while recovery → SnapshotFailed (completed vs
    // error for the same transcript).
    if let Some(t) = tool_role_text {
        return Some(t);
    }
    // (4) TOOL-RESULT fallback (mirror the valid-output fold EXACTLY): the gate counts a non-empty
    // ToolResult (assistant- OR tool-role) as valid output REGARDLESS of is_error
    // (`result_has_content` ignores is_error), so this MUST too: else an error-tool-result-only
    // completion passes the gate but builds None → completed (live, NULL result) vs SnapshotFailed
    // (recovery): the same transcript → opposite terminal outcomes by crash timing. An error tool
    // result is still real work the worker did (not a zombie); surface it, prefixed so the parent
    // sees it was an error. Newest non-empty wins.
    for m in ordered.iter().rev() {
        if m.is_compaction
            || !(m.role == "assistant" || m.role == "tool")
            || m.created_at < started_at
        {
            continue;
        }
        for part in m.parts.iter().rev() {
            if let CanonicalPart::ToolResult {
                content, is_error, ..
            } = part
            {
                if prefrontal_core::manager::worker_output::result_has_content(content) {
                    let summary = content
                        .as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| content.to_string());
                    if !summary.trim().is_empty() {
                        let label = if *is_error {
                            "tool error"
                        } else {
                            "tool output"
                        };
                        return Some(format!("(completed with {label}: {summary})"));
                    }
                }
            }
        }
    }
    None
}

/// Build the durable initial-prompt effect payload from the OPAQUE stored prompt body (the plugin-
/// assembled agent/model/variant/system/tools/parts). Merges the effect-routing fields onto it:
/// `target_session_id`, `transport: in_process`, and `no_reply: false`. `no_reply: false` is
/// LOAD-BEARING: OpenCode's prompt handler runs the generation loop only when noReply is falsy
/// (prompt.ts: `if (input.noReply === true) return message`: it inserts the user message and returns
/// WITHOUT generating). The worker's first turn MUST generate, so a `true` here delivers the prompt
/// but never starts the worker → the session goes idle with a user message and zero assistant output
/// → the poller terminalizes it `zombie_start`. Returns None if the body is not a JSON object (corrupt → nothing safe
/// to send). The module NEVER interprets the body's content: the host that built it owns it.

pub fn initial_prompt_payload(body: &str, session_id: &str) -> Option<Value> {
    let Ok(Value::Object(mut payload)) = serde_json::from_str::<Value>(body) else {
        return None;
    };
    payload.remove("workAttachments");
    payload.remove("allowPaths");
    payload.remove("retryAddenda");
    // Only core's size preflight may supply replacement measurements.
    payload.remove(crate::llm_runner_consumer::send_size::REPLACED_PROMPT);
    payload.remove(crate::worktree::HYDRATION_NAMED_INPUTS);
    payload.remove(crate::worktree::HYDRATION_ATTACHED_INPUTS);
    payload.remove(crate::worktree::HYDRATION_ATTACHED_BYTES);
    payload.remove(crate::worktree::HYDRATION_CARRIED_INPUTS);
    payload.remove(crate::worktree::HYDRATION_FROZEN_INPUTS);
    payload.remove(crate::worktree_runtime::service_items::CONTINUED_DOC_SOURCE);
    payload.insert("target_session_id".to_string(), json!(session_id));
    payload.insert("transport".to_string(), json!("in_process"));
    payload.entry("no_reply").or_insert(json!(false));
    Some(Value::Object(payload))
}

/// Turn a launch-composed prompt (the stored initial prompt with a fresh fetch plan, as the
/// launch builds it) into the first send of a fresh Broca session the worker moved to: the
/// context-overflow and scope-epoch revivals. The old session's frame keeps the prompt
/// prefix fields its first send froze, the task's pin names the model and variant, and the
/// flags mark the send as the one that opens and scopes the new session, exactly as the
/// launch marks its own. A fresh session has no episode to inherit from, so this send must
/// name everything a first send needs; the executor never steers it or sends it as an
/// ordered delivery list, either of which would ask Broca to inherit.
pub fn finish_broca_fresh_session_first_send(
    payload: &mut Value,
    task: &ManagerTaskRecord,
    run_state: &crate::llm_runner_consumer::LlmRunnerRunState,
    new_session: &str,
) -> Result<(), crate::worker_prompt::WorkerPromptError> {
    let launch_model = payload
        .get("model")
        .filter(|model| !model.is_null())
        .cloned();
    if let Some(frame) = run_state.session_send_frame.as_ref() {
        frame.apply(payload);
    }
    crate::worker_prompt::apply_task(payload, task)?;
    // An old session whose first send named no model (its model came from the task row
    // at send time) must not strip the launch prompt's model from the fresh session.
    if payload.get("model").is_none_or(Value::is_null) {
        if let Some(model) = launch_model {
            crate::worker_prompt::apply_model(payload, model);
        }
    }
    payload["target_session_id"] = json!(new_session);
    payload["no_reply"] = json!(false);
    payload[SESSION_SEND_FRAME_KEY] = json!(true);
    payload[crate::llm_runner_consumer::SEND_SCOPED_KEY] = json!(true);
    // The fallback payload reuses the launch's stored send, which carries the brief's
    // input-kind marker. Remove it: this send continues the worker's conversation in a new
    // session and must not overwrite the record of the owner input the worker last received.
    if let Some(object) = payload.as_object_mut() {
        object.remove(crate::llm_runner_consumer::SEND_INPUT_REQUEST_KEY);
    }
    Ok(())
}

/// Build the `notify_parent` effect payload. Carries the parent's agent/model/
/// tools so the wake reconstructs the same prompt params, but DELIBERATELY omits
/// `query.directory`: the host uses the parent session's own directory, as an interactive
/// human turn does, so the wake cannot change the parent's prompt and lose its cache. `model`/
/// `tools` are pre-serialized JSON on the task row, spliced in as raw values when present.
#[cfg(any(test, feature = "test-support"))]
pub fn build_notify_payload(
    task: &ManagerTaskRecord,
    parent_session_id: &str,
    terminal_reason: &str,
    succeeded: bool,
    target_is_subagent: bool,
    work_item_id: Option<&str>,
) -> Value {
    let notice = (!succeeded
        && matches!(
            terminal_reason,
            "zombie_start" | INITIAL_PROMPT_UNDELIVERED | "session_error"
        ))
    .then(|| failure_notice_worktree_line(task))
    .flatten();
    build_notify_payload_with_notice(
        task,
        parent_session_id,
        terminal_reason,
        succeeded,
        target_is_subagent,
        work_item_id,
        None,
        notice.as_deref(),
        None,
    )
}

pub fn terminal_wake_recovery_advice(succeeded: bool, has_delivery: bool) -> String {
    if succeeded || has_delivery {
        "Inspect the delivery with work(show).".to_string()
    } else {
        "The output was not captured.".to_string()
    }
}

pub fn context_ceiling_notice(task_id: &str, detail: &Value, has_worktree: bool) -> String {
    let cause = detail["cause"].as_str().unwrap_or("cause not reported");
    if !has_worktree {
        return format!("The worker reached the context limit and could not continue ({cause}). Its saved work could not be verified, so a retry may start from the base: check work(action=\"show\", id=\"{task_id}\") before retrying.");
    }
    let retry = format!(
        "Retry with work(action=\"run\", id=\"{task_id}\") to continue from its saved work."
    );
    let counts = detail["size"].as_u64().zip(detail["window"].as_u64());
    if let Some((size, window)) = counts {
        let group = |count: u64| {
            let digits = count.to_string();
            let mut grouped = String::new();
            for (index, digit) in digits.chars().enumerate() {
                if index > 0 && (digits.len() - index) % 3 == 0 {
                    grouped.push(',');
                }
                grouped.push(digit);
            }
            grouped
        };
        let (size, window) = (group(size), group(window));
        match cause {
            "over_window" => return format!("The worker ran out of context: its history reached {size} of the model's {window} tokens and compaction could not bring it under. Retry with work(action=\"run\", id=\"{task_id}\") to continue from its saved work, with a narrower brief if you can."),
            "provider_unavailable" => return format!("The worker reached the context limit ({size} of {window} tokens) while the compaction provider was unavailable. {retry}"),
            "view_timeout" => return format!("The worker reached the context limit ({size} of {window} tokens) and compaction did not finish in time. {retry}"),
            _ => {}
        }
    }
    format!("The worker reached the context limit and could not continue ({cause}). {retry}")
}

pub fn build_notify_payload_with_notice(
    task: &ManagerTaskRecord,
    parent_session_id: &str,
    terminal_reason: &str,
    succeeded: bool,
    target_is_subagent: bool,
    work_item_id: Option<&str>,
    work_item_title: Option<&str>,
    notice: Option<&str>,
    recovery_advice: Option<&str>,
) -> Value {
    let run_state = parse_llm_runner_run_state(task);
    build_notify_payload_with_state(
        task,
        &run_state,
        parent_session_id,
        terminal_reason,
        succeeded,
        target_is_subagent,
        work_item_id,
        work_item_title,
        notice,
        recovery_advice,
        None,
    )
}

pub(super) fn build_notify_payload_with_state(
    task: &ManagerTaskRecord,
    run_state: &crate::llm_runner_consumer::LlmRunnerRunState,
    parent_session_id: &str,
    terminal_reason: &str,
    succeeded: bool,
    target_is_subagent: bool,
    work_item_id: Option<&str>,
    work_item_title: Option<&str>,
    notice: Option<&str>,
    recovery_advice: Option<&str>,
    declared: Option<&crate::delivery::DeclaredUnfinished>,
) -> Value {
    let unknown = &run_state.unknown_send_ids;
    let mut notices: Vec<String> = notice
        .filter(|text| !text.trim().is_empty())
        .map(str::to_owned)
        .into_iter()
        .collect();
    if !unknown.is_empty() {
        notices.push(format!("Delivery remains unknown for send/effect identifier(s): {}. These sends were not resent; delivery uncertainty did not hold completion.",
            unknown.iter().map(|id| sanitize_broca_text(id)).collect::<Vec<_>>().join(", ")));
    }
    // Owner steers Broca reported undelivered after their run ended; each is named so
    // the owner knows the worker finished without seeing it.
    for excerpt in &run_state.undelivered_owner_steers {
        notices.push(format!(
            "An earlier instruction never reached the worker: {}",
            sanitize_broca_text(excerpt)
        ));
    }
    // A failed task has no next turn to replay pending owner instructions into;
    // name each one so the owner knows the worker never saw it.
    if !succeeded {
        for excerpt in crate::llm_runner_consumer::pending_owner_steer_excerpts(run_state) {
            notices.push(format!(
                "The task failed before this instruction reached the worker: {}",
                sanitize_broca_text(&excerpt)
            ));
        }
    }
    let combined_notice = (!notices.is_empty()).then(|| notices.join("\n"));
    let notice = combined_notice.as_deref();
    // The wake message reflects success vs failure: a Failed terminal wakes the parent
    // with "failed (<reason>)" so a hung parent waiting on a child that errored/stalled/looped
    // learns its fate instead of blocking forever.
    let verb = if succeeded { "finished" } else { "failed" };
    // A failure wake carries the DETAIL, not just the class. `terminal_reason` is a
    // coarse token ("session_error"), while `last_error` holds the sentence that says
    // what actually happened; sending only the token forces the parent to guess whether
    // a retry is free or futile. A deterministic fault, such as a harness that cannot
    // start, looks the same as a provider hiccup without the sentence, and a parent
    // then relaunches into the same failure. The class stays first so parsers
    // keying on it still match; the detail is appended when it adds information.
    // A getModel failure's stored text is the host stack. The wake keeps the
    // error sentence plus the frame that names the failing lookup, and the
    // route, so a parent can see the model was unresolved without opening the
    // task. Other failures stay stack-stripped: a stall timestamp must not be
    // followed by a chunk path.
    let route_key = route_identity_for_task(task).map(|identity| identity.route_key);
    let NoticeReason {
        detail,
        routing_blockers,
    } = notice_reason(
        terminal_reason,
        task.last_error.as_deref(),
        route_key.as_deref(),
    );
    let reason = match detail {
        Some(detail) => format!("{terminal_reason}: {detail}"),
        None => terminal_reason.to_string(),
    };
    // A completed run whose worker declared itself blocked or failed is not a
    // finished delivery: the notice says what the worker declared, and why.
    let declared = declared.filter(|_| succeeded);
    let mut body = match declared {
        Some(declared) => {
            crate::delivery::declared_unfinished_header(&task.background_task_id, declared)
        }
        None => crate::delivery::worker_completion_header(&task.background_task_id, verb, &reason),
    };
    if terminal_reason == crate::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED {
        body.push('\n');
        body.push_str(&super::failure_reason::spending_placement_notice(
            &task.background_task_id,
        ));
    }
    if !routing_blockers.is_empty() {
        body.push('\n');
        body.push_str(&routing_blockers);
    }
    if terminal_reason == "context_ceiling" {
        let progress = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or_default();
        body.push('\n');
        body.push_str(&context_ceiling_notice(
            &task.background_task_id,
            &progress["brocaContextCeiling"],
            parse_worktree(task).is_some(),
        ));
    }
    if matches!(
        terminal_reason,
        "broca_interrupted" | "broca_provider_outage"
    ) {
        let identity = crate::delivery::work_execution_identity_line(
            &task.background_task_id,
            work_item_id,
            work_item_title,
        );
        body = format!("{identity}\n{body}");
    }
    if terminal_reason == "context_overflow_preservation_failed" {
        // The usual short failure detail can truncate a long worktree path. Manual
        // recovery needs the exact checkout and handoff, not just the failure class.
        if let Some(worktree) = parse_worktree(task) {
            body.push_str(&format!(
                "\nThe worker's checkout is kept at {} so its files can be recovered by hand. Once it is clean and at least seven days old, prefrontal removes the checkout but keeps the task branch.",
                worktree.path
            ));
        }
        if let Some(progress) = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        {
            if let Some(handoff) = progress[BROCA_CONTEXT_REVIVAL_KEY]["handoff"].as_str() {
                body.push_str("\n\n");
                body.push_str(handoff);
            }
        }
    }
    // A launch that moved to another route says so, whatever the outcome: the parent should
    // know which model did the work and why the first one did not.
    for line in route_switch_lines(task) {
        body.push('\n');
        body.push_str(&sanitize_broca_text(&line));
    }
    let resume_state = session_error_auto_resume_state(task.progress_json.as_deref());
    let resumes = if resume_state.stream_cut_run_anchor
        == Some(task.started_at.unwrap_or(task.time_created))
    {
        resume_state.stream_cut_auto_resumes
    } else {
        0
    };
    if resumes > 0 {
        let plural = if resumes == 1 { "" } else { "s" };
        body.push_str(&format!(
            "\nWorker resumed after {resumes} stream cut{plural}."
        ));
    }
    if let Some(notice) = notice.filter(|notice| !notice.trim().is_empty()) {
        body.push('\n');
        body.push_str(notice);
    }
    if let Some(advice) = recovery_advice.filter(|advice| !advice.trim().is_empty()) {
        body.push('\n');
        body.push_str(advice);
    }
    if terminal_reason == crate::routing_cooldown::ROUTING_LAUNCH_REFUSED
        && task.last_error.is_some()
        && work_item_id.is_some()
    {
        body.push('\n');
        body.push_str(crate::routing_cooldown::ROUTING_REFUSAL_STORAGE_NOTICE);
    }
    let text = system_reminder(&body);
    // no_reply controls whether the wake RUNS a parent turn (false) or silently injects (true). It is
    // false for BOTH outcomes: a parent that ended its turn awaiting completion (the normal
    // background-task flow) only RESUMES if the wake runs a turn: a silent inject would never wake a
    // BLOCKED parent (it would see the message only on some later, never-arriving turn → a hang).
    // Functionally, waking on each completion is the correct baseline (the parent resumes + checks
    // status); the SUCCESS-only sibling-completion BATCHING (TS shouldReply = allComplete) that would
    // silent-inject all-but-the-last is a NOISE optimization, not a correctness gate, so it is
    // left out: a real wake beats a missed one.
    let no_reply = false;
    let mut payload = json!({
        "target_session_id": parent_session_id,
        "no_reply": no_reply,
        "source_task_id": task.background_task_id,
        "outcome": declared.map_or(verb, |declared| declared.status),
        // The MODULE decides the transport from whether the PARENT is itself a managed subagent
        // (target_is_subagent): a subagent-parent wake stays in_process (its runner is in-process-
        // owned, and routing it through the live listener is the runner split that forks
        // duplicate runs); a HUMAN-primary wake goes live_server (on web/Desktop the primary's runner
        // lives behind the HTTP listener, so an in-process promptAsync forks a second run). The plugin
        // executor honors this transport (falling back to in_process on a single-process TUI host
        // where there is no separate listener). target_is_subagent travels with the payload so the
        // executor needs NO module round-trip to classify.
        "transport": if target_is_subagent { "in_process" } else { "live_server" },
        "target_is_subagent": target_is_subagent,
        // Resolve the parent's CURRENT agent/model at delivery (executor-side); the parent_*
        // context spliced below is only the FALLBACK. Launch-time context goes stale when the
        // user switches the session's model mid-task: replaying it switches the parent's model
        // back and busts its prompt cache.
        "resolve_prompt_context": true,
        "parts": [{ "type": "text", "text": text }],
    });
    if let Some(notice) = notice.filter(|notice| !notice.trim().is_empty()) {
        payload["completion_warning"] = json!(notice);
    }
    if !succeeded {
        // A delayed failure wake must re-read branch and retry facts at delivery,
        // not present the snapshot taken before reclaim or a newer launch as current.
        payload["terminal_failure"] = json!({
            "run_started_at": task.started_at.unwrap_or(task.time_created),
            "notice": notice,
            "recovery_advice": recovery_advice,
        });
    }
    if let Some(source_agent) = &task.agent {
        payload["source_agent"] = json!(source_agent);
    }
    // The linked work item, when the execution belongs to one. Pure data: the
    // plugin executor renders work-shaped ids from it in work mode (operators
    // there never see raw bg_ ids); classic delivery ignores it. Inserted only
    // when present so the payload parser never sees an explicit null.
    if let Some(work_item_id) = work_item_id {
        payload["source_work_item_id"] = json!(work_item_id);
        if let Some(title) = work_item_title.filter(|title| !title.trim().is_empty()) {
            payload["source_work_item_title"] = json!(title);
        }
    }
    if payload["source_work_item_title"].is_null() {
        if let Some(title) = task
            .description
            .as_deref()
            .filter(|title| !title.trim().is_empty())
        {
            payload["source_task_title"] = json!(title);
        }
    }
    if let Some(agent) = &task.parent_agent {
        payload["agent"] = json!(agent);
    }
    if let Some(model_json) = &task.parent_model_json {
        if let Ok(model) = serde_json::from_str::<Value>(model_json) {
            payload["model"] = model;
        }
    }
    if let Some(tools_json) = &task.parent_tools_json {
        if let Ok(tools) = serde_json::from_str::<Value>(tools_json) {
            payload["tools"] = tools;
        }
    }
    payload
}

/// The four host-status outcomes the resume/follow-up pre-checks branch on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostStatusProbe {
    /// The session owns a live turn: steer it rather than starting a revival.
    Active,
    /// The session exists and is resting: safe to re-prompt.
    Idle,
    /// The session no longer exists on the host: nothing to prompt.
    Gone,
    /// The session-status check failed, so its existence and activity are unknown.
    Unconfirmed,
}

pub struct PromptSessionStatus {
    pub probe: HostStatusProbe,
    pub run_id: Option<String>,
    pub activity: String,
    pub read_error: Option<crate::llm_runner_consumer::PromptStatusReadError>,
}

impl PromptSessionStatus {
    pub fn from_probe(probe: HostStatusProbe) -> Self {
        Self {
            probe,
            run_id: None,
            activity: "host reports activity; run and step not exposed".into(),
            read_error: None,
        }
    }

    pub fn annotate(&self, reply: &mut Value) {
        if self.probe == HostStatusProbe::Active {
            if reply.get("runId").is_none() {
                reply["runId"] = json!(self.run_id);
            }
            reply["activity"] = json!(self.activity);
        }
    }

    pub fn active_refusal(&self, task: &ManagerTaskRecord) -> Value {
        let mut reply = prompt_err("session_active", &format!(
            "The session became active during revival preflight: run {}: {}. No prompt was delivered. Steer it with work({{action: \"prompt\", id: {:?}, prompt: \"<continuation>\"}}).",
            self.run_id.as_deref().unwrap_or("not exposed by host"), self.activity, task.background_task_id,
        ));
        self.annotate(&mut reply);
        reply
    }
}

/// The refusal for a worker that ended before runners existed: its row is only read.
pub fn ended_before_runners() -> ManagerOpError {
    ManagerOpError {
        code: "substrate_unsupported",
        message: "This worker ended before the current runners existed, so it can't be prompted or resumed; nothing was sent. Read it with work(action=\"show\"), and start a new worker for what is left.".into(),
    }
}

pub fn prompt_status_unconfirmed(task: &ManagerTaskRecord) -> Value {
    let (substrate, remedy) = match worker_substrate(task) {
        None => {
            let error = ended_before_runners();
            return prompt_err(error.code, &error.message);
        }
        Some(WorkerSubstrate::ThalamusOpencode) => (
            "Thalamus OpenCode",
            "Check that thalamus-harness is available and can report this session",
        ),
        Some(WorkerSubstrate::Broca) => (
            "Broca",
            "Check that the Broca runner is available and can report this session",
        ),
        Some(WorkerSubstrate::Pi) => {
            return prompt_err(
                "substrate_unsupported",
                "Pi worker hosts are retired; routing picks each worker's runner.",
            )
        }
    };
    prompt_err(
        "status_unconfirmed",
        &format!(
            "Could not confirm the {substrate} worker session status. {remedy}, then retry work({{action: \"prompt\", id: {:?}, prompt: \"<continuation>\"}}); no prompt was delivered.", task.background_task_id
        ),
    )
}

/// RAII guard clearing a task's `prompts_in_flight` entry on every exit from `prompt_op`.
pub struct PromptGuard {
    pub set: Arc<Mutex<std::collections::HashSet<String>>>,
    pub task_id: String,
}

pub struct TerminalTail {
    pub session_id: Option<String>,
    pub abort_id: String,
    pub orphan_abort: Option<(String, String)>,
}

impl Drop for PromptGuard {
    fn drop(&mut self) {
        if let Ok(mut set) = self.set.lock() {
            set.remove(&self.task_id);
        }
    }
}

/// A compact `{ok:false, code, error}` prompt rejection.
pub fn prompt_err(code: &str, error: &str) -> Value {
    json!({ "ok": false, "code": code, "error": error })
}

/// Campaign text has a reader only at an owner ask. In-flight review attempts
/// already have frozen prompts, so accepting early rulings here would claim they
/// will be applied without any runtime path that can safely apply them.
pub fn campaign_prompt_refusal(
    store: &AlfonsoCoreStore,
    id: &str,
) -> Result<Value, ManagerOpError> {
    campaign_prompt_state(store, id, CampaignAsks::All)
}

/// Which of a campaign's open questions a prompt can answer.
#[derive(Clone, Copy)]
enum CampaignAsks<'a> {
    All,
    Slice(&'a str),
    Question(&'a str),
}

/// The campaign that asked its owner the question `id`, or `None` when `id` names
/// something else. Answers to a permission ask or a worker's question go elsewhere.
pub fn campaign_of_question(
    store: &AlfonsoCoreStore,
    id: &str,
) -> Result<Option<String>, ManagerOpError> {
    if ["bg_", "ct_", "acc_"]
        .iter()
        .any(|prefix| id.starts_with(prefix))
        || crate::work_run_state::is_work_item_id(id)
    {
        return Ok(None);
    }
    let ask = store.get(id).map_err(ManagerOpError::store)?;
    Ok(ask
        .filter(|ask| {
            ask.purpose == AskPurpose::General
                && ask.recipient_kind == AskRecipientKind::ParentSession
        })
        .map(|ask| ask.asker_session_id)
        .filter(|asker| asker.starts_with("ct_")))
}

/// Resolve a campaign or slice before the work tool falls back to worker steering.
/// A slice without an open campaign ask must retain its ordinary prompt behavior.
pub fn campaign_prompt_target(
    store: &AlfonsoCoreStore,
    target: &str,
) -> Result<Option<Value>, ManagerOpError> {
    if target.starts_with("ct_") {
        return campaign_prompt_refusal(store, target).map(Some);
    }
    if let Some(campaign) = campaign_of_question(store, target)? {
        return campaign_prompt_state(store, &campaign, CampaignAsks::Question(target)).map(Some);
    }
    if crate::work_run_state::is_work_item_id(target) {
        let asks = store
            .list_pending_parent_asks_for_task(target)
            .map_err(ManagerOpError::store)?;
        if let Some(ask) = asks
            .iter()
            .find(|ask| ask.asker_session_id.starts_with("ct_"))
        {
            return campaign_prompt_state(
                store,
                &ask.asker_session_id,
                CampaignAsks::Slice(target),
            )
            .map(Some);
        }
        // A campaign item with no live worker has nothing to steer, so the
        // caller's prompt is an owner addendum for the next dispatch. Only a
        // running execution, a delivered execution awaiting review, or a live
        // dispatch claim keeps ordinary worker steering; a resultless
        // terminal execution and a superseded or failed intent are history.
        if let Some((campaign, _, _)) = store
            .work_item_campaign(target)
            .map_err(ManagerOpError::store)?
        {
            if !store
                .slice_has_live_worker(target)
                .map_err(ManagerOpError::store)?
            {
                return unlaunched_campaign_item_refusal(store, target, &campaign).map(Some);
            }
        }
    }
    Ok(None)
}

/// Campaign asks keep priority; otherwise the owner can amend an unlaunched slice.
pub fn campaign_prompt_with_addendum(
    store: &AlfonsoCoreStore,
    target: &str,
    caller: &str,
    prompt: &str,
) -> Result<Option<Value>, ManagerOpError> {
    let state = campaign_prompt_target(store, target)?;
    if state
        .as_ref()
        .is_some_and(|state| state["code"] == "no_execution")
        && store
            .append_slice_owner_addendum(target, caller, prompt, now_ms())
            .map_err(ManagerOpError::store)?
    {
        return Ok(Some(json!({
            "ok": true,
            "action": "addendum_stored",
            "message": format!("Owner addendum stored for {target}; it will be included in the brief at dispatch, overriding earlier brief lines it contradicts.")
        })));
    }
    Ok(state)
}

/// Demand changes use the same owner authority and dispatch lock as brief amendments.
pub fn campaign_prompt_with_demand(
    store: &AlfonsoCoreStore,
    target: &str,
    caller: &str,
    prompt: &str,
    iq: Option<i64>,
    eq: Option<i64>,
    model: Option<&str>,
) -> Result<Value, ManagerOpError> {
    let Some((campaign, revision, role)) = store
        .work_item_campaign(target)
        .map_err(ManagerOpError::store)?
    else {
        return Ok(prompt_err(
            "slice_required",
            "Demand overrides require an unstarted campaign slice id.",
        ));
    };
    let consult = store
        .get_consult(&campaign)
        .map_err(ManagerOpError::store)?;
    if caller.is_empty()
        || !consult.is_some_and(|consult| consult.caller_session.as_deref() == Some(caller))
    {
        return Ok(prompt_err(
            "campaign_owner_required",
            &format!(
                "Only the owner of campaign {campaign} may override demand for slice {target}."
            ),
        ));
    }
    if !role
        .as_deref()
        .is_some_and(|role| role.starts_with('s') && !role.ends_with('v'))
    {
        return Ok(prompt_err(
            "slice_required",
            "Demand overrides require an unstarted campaign slice id.",
        ));
    }
    let frozen = || {
        prompt_err("slice_already_dispatched", &format!("Slice {target} is no longer amendable: its first dispatch has been claimed or it is not pending. Use the existing retry path work(action=\"run\", id=\"{target}\") when the slice is eligible for re-arm; a demand amendment cannot change a dispatched worker."))
    };
    if !prefrontal_core::work_graph::store::WorkGraphStore::executions(store, target)
        .map_err(ManagerOpError::store)?
        .is_empty()
        || !store
            .list_dispatch_attempts(target, revision)
            .map_err(ManagerOpError::store)?
            .is_empty()
    {
        return Ok(frozen());
    }
    let state = campaign_prompt_target(store, target)?;
    if state
        .as_ref()
        .is_some_and(|state| state["code"] == "no_execution")
        && store
            .amend_slice_owner(target, caller, prompt, iq, eq, model, now_ms())
            .map_err(ManagerOpError::store)?
    {
        let demand = [
            iq.map(|iq| format!("iq {iq}")),
            eq.map(|eq| format!("eq {eq}")),
            model.map(|model| format!("model {model}")),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(", ");
        let mut message = format!(
            "Owner demand override stored for {target} ({demand}); routing will apply it at dispatch."
        );
        if !prompt.trim().is_empty() {
            message.push_str(" The text is stored too, as an owner addendum: it will be included in the brief at dispatch, overriding earlier brief lines it contradicts.");
        }
        return Ok(json!({"ok": true, "action": "addendum_stored", "message": message}));
    }
    if let Some(state) = state.filter(|state| state["code"] == "awaiting_campaign_answer") {
        return Ok(prompt_err(
            "slice_ask_pending",
            &format!(
                "Slice {target} has an open campaign ask; answer it before amending demand. {}",
                state["error"].as_str().unwrap_or_default()
            ),
        ));
    }
    Ok(frozen())
}

/// Refuse a prompt to a campaign item that has neither an execution nor a
/// pending ask of its own, naming the campaign and the asks it is waiting on.
pub fn unlaunched_campaign_item_refusal(
    store: &AlfonsoCoreStore,
    item: &str,
    campaign: &str,
) -> Result<Value, ManagerOpError> {
    // An answered hold stays unconsumed until the campaign's next dispatch pass
    // reads it; a repeated answer in that window has nothing left to answer.
    let answered = store.get_current_for_task(item).map_err(|error| ManagerOpError::store(error.to_string()))?
        .filter(|ask| ask.answered_at.is_some() && ask.consumed_at.is_none())
        .map(|ask| format!(" Its ask {} was already answered ({}); the campaign acts on that answer on its next dispatch pass.", ask.request_id, json!(ask.answer.as_deref().unwrap_or(""))))
        .unwrap_or_default();
    let asks = store
        .list_pending_consult_owner_asks(campaign)
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
    let pending = if asks.is_empty() {
        format!("Campaign {campaign} has no pending asks.")
    } else {
        let lines = asks.iter().map(|ask| {
            let target = answer_id(&ask.request_id, work_prompt_target(ask).unwrap_or(campaign));
            format!("- {}: {}\n  Answer with work(action=\"prompt\", id=\"{target}\", prompt=\"<your answer>\")", ask.request_id, ask.question.lines().next().unwrap_or(""))
        }).collect::<Vec<_>>().join("\n");
        format!(
            "Campaign {campaign} has {} pending ask(s):\n{lines}",
            asks.len()
        )
    };
    Ok(prompt_err("no_execution", &format!(
        "no execution found for {item}: it is an item of campaign {campaign} that has not launched, and it has no pending ask of its own.{answered} {pending}"
    )))
}

fn campaign_prompt_state(
    store: &AlfonsoCoreStore,
    id: &str,
    target: CampaignAsks<'_>,
) -> Result<Value, ManagerOpError> {
    let Some(consult) = store.get_consult(id).map_err(ManagerOpError::store)? else {
        return Ok(prompt_err(
            "campaign_not_found",
            &format!("Campaign {id} was not found; use work(action=\"list\") to find a campaign."),
        ));
    };
    let phase = consult.phase.token();
    let stage = if consult.kind == ConsultKind::Spec
        && matches!(
            consult.phase,
            LifecyclePhase::Fanout | LifecyclePhase::Merge
        ) {
        format!("review round {} ({phase})", consult.round)
    } else {
        phase.to_string()
    };
    let terminal = consult.phase.is_terminal()
        || store
            .get_campaign(id)
            .map_err(ManagerOpError::store)?
            .is_some_and(|campaign| campaign.phase.is_terminal());
    let (code, error) = if terminal {
        ("campaign_terminal", format!("Campaign {id} is terminal ({stage}); prompts are not accepted. Inspect it with work(action=\"show\", id=\"{id}\"), or refire an eligible campaign with work(action=\"spec\", id=\"{id}\", prompt=\"<rulings>\")."))
    } else {
        let accepts_target = |ask: &AskRequest| match target {
            CampaignAsks::All => true,
            CampaignAsks::Slice(slice) => ask.task_id.as_deref() == Some(slice),
            CampaignAsks::Question(question) => ask.request_id == question,
        };
        let mut asks = store
            .list_pending_consult_owner_asks(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .into_iter()
            .filter(accepts_target)
            .collect::<Vec<_>>();
        if asks.is_empty() && !matches!(target, CampaignAsks::Slice(_)) {
            asks.extend(
                store
                    .defaulted_owner_asks_for_prompt(id)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?
                    .into_iter()
                    .filter(accepts_target),
            );
        }
        if asks.is_empty() && matches!(target, CampaignAsks::Question(_)) {
            return Ok(prompt_err(
                "campaign_ask_resolved",
                &format!("Campaign {id}'s pending ask was resolved before this prompt."),
            ));
        }
        // A slice's id singles out its question only while no other question shares it.
        let slices = asks
            .iter()
            .filter_map(|ask| ask.task_id.as_deref())
            .filter(|task| crate::work_run_state::is_work_item_id(task))
            .collect::<std::collections::BTreeSet<_>>();
        if asks.len() > slices.len().max(1) {
            let questions = asks
                .iter()
                .map(|ask| format!("\n{}: {}", ask.request_id, first_sentence(&ask.question)))
                .collect::<String>();
            return Ok(prompt_err(
                "campaign_answer_target_required",
                &format!(
                    "{id} has {} open questions. Answer one by its id:{questions}",
                    asks.len()
                ),
            ));
        }
        if asks.len() > 1 {
            let holds = asks
                .iter()
                .map(|ask| {
                    format!(
                        "- {}: {}",
                        ask.task_id.as_deref().unwrap_or(id),
                        ask.question.lines().next().unwrap_or("")
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            return Ok(prompt_err("campaign_answer_target_required", &format!("Campaign {id} has {} open holds, so this answer could belong to more than one. Answer each one on its slice: work(action=\"prompt\", id=\"<slice id>\", prompt=\"<answer>\"). Open holds:\n{holds}", asks.len())));
        }
        if let Some(ask) = asks.first() {
            let mut reply = prompt_err("awaiting_campaign_answer", &format!("Campaign {id} is in {stage}, awaiting an answer to ask {}. Answer the pending owner ask with work(action=\"prompt\", id=\"{id}\", prompt=\"<option or rulings>\"); campaign text cannot steer a worker.", ask.request_id));
            reply["phase"] = json!(phase);
            reply["round"] = json!(consult.round);
            reply["ask_id"] = json!(ask.request_id);
            return Ok(reply);
        }
        ("campaign_prompt_not_accepted", format!("Campaign {id} is in {stage}; there is no pending owner ask. Prompts are accepted only while a campaign owner ask is pending. Send rulings when the owner-loop ask arrives, or refire once parked or terminal with work(action=\"spec\", id=\"{id}\", prompt=\"<rulings>\")."))
    };
    let mut reply = prompt_err(code, &error);
    reply["phase"] = json!(phase);
    reply["round"] = json!(consult.round);
    Ok(reply)
}

pub fn split_ask_round_suffix(id: &str) -> (&str, Option<i64>) {
    match id.rsplit_once("-r") {
        Some((base, suffix)) if suffix.parse::<i64>().is_ok_and(|round| round > 1) => {
            (base, suffix.parse().ok())
        }
        _ => (id, None),
    }
}

pub fn ask_claim_release_after_dispatch(result: &Result<DispatchOutcome, ManagerOpError>) -> bool {
    matches!(result, Ok(DispatchOutcome::NotSent) | Err(_))
}

pub fn is_veto_window_elapsed(ask: &AskRequest, now: i64) -> bool {
    ask.silence_policy.as_ref().is_some_and(|p| {
        p.mode == SilencePolicyMode::VetoWindow && p.wait_until.is_some_and(|w| w <= now)
    })
}

// Ask-delivery framing is system-authored even when it quotes a user's or parent's answer.
// The envelope distinguishes the relayed notification from a message the user typed directly.

/// How long an answered consent ask may wait for its carrier to take the answer
/// before the head is told anyway. A live carrier polls every half second, so
/// this only elapses when no carrier is waiting (it died with the core).
pub const PROVIDER_CONSENT_NOTICE_ANSWER_GRACE_MS: i64 = 30_000;

/// Consent asks older than this are never announced: the head has long moved
/// on, and a head that stayed unreachable this long should not be woken later
/// with a stale browser decision.
pub const PROVIDER_CONSENT_NOTICE_MAX_AGE_MS: i64 = 24 * 60 * 60_000;

pub use crate::provider_consent_decision::Outcome as ProviderConsentOutcome;

/// Classify a settled consent ask using the relay's decision vocabulary.
/// Unoffered or unknown answers cannot establish consent or a user decline.
/// Returns `None` while the ask is still open.
pub fn provider_consent_outcome(ask: &AskRequest) -> Option<(ProviderConsentOutcome, i64)> {
    if let (Some(at), Some(answer)) = (ask.answered_at, ask.answer.as_deref()) {
        let offered = ask
            .options
            .as_ref()
            .filter(|options| !options.is_empty())
            .map_or(true, |options| {
                options.iter().any(|option| option.label == answer)
            });
        let classified = crate::provider_consent_decision::classify(answer);
        let outcome = match classified {
            ProviderConsentOutcome::Expired | ProviderConsentOutcome::NotPutToAnyone => classified,
            _ if offered => classified,
            _ => ProviderConsentOutcome::Unrecognised,
        };
        return Some((outcome, at));
    }
    ask.canceled_at
        .or(ask.auto_proceeded_at)
        .map(|at| (ProviderConsentOutcome::Expired, at))
}

pub fn format_notice_time(at_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at_ms)
        .map(|at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| at_ms.to_string())
}

/// The notice the asking head gets once its consent ask is settled: the question
/// as the person saw it, what came of it and when, and what to do next.
pub fn build_provider_consent_notice_text(ask: &AskRequest) -> Option<String> {
    let (outcome, at) = provider_consent_outcome(ask)?;
    let when = format_notice_time(at);
    let (result, next) = match outcome {
        ProviderConsentOutcome::Allowed => (
            format!(
                "Allowed by the user at {when} (answer: {}).",
                ask.answer.as_deref().unwrap_or_default()
            ),
            if ask.answer.as_deref().is_some_and(|answer| answer.starts_with("transfer:")) {
                "Next: check the tool's reply; the cookie transfer may already have completed.".to_string()
            } else {
                "Next: retry the action that returned consent_pending; it can go ahead now.".to_string()
            },
        ),
        ProviderConsentOutcome::Declined => (
            format!(
                "Declined by the user at {when} (answer: {}).",
                ask.answer.as_deref().unwrap_or_default()
            ),
            "Next: nothing to retry. The action was not allowed; do not repeat it unless the user asks for it."
                .to_string(),
        ),
        ProviderConsentOutcome::HandOff => (
            format!("Allowed by the user at {when}: chose to sign in yourself (answer: hand_off)."),
            "Next: check the tool's reply for the person's sign-in flow; do not initiate a cookie transfer.".to_string(),
        ),
        ProviderConsentOutcome::NotPutToAnyone => (
            format!("Not put to anyone at {when}: nobody was reachable, so nothing was allowed."),
            "Next: restore a reachable head before asking again.".to_string(),
        ),
        ProviderConsentOutcome::Unrecognised => (
            format!("answered ({}), outcome not recognised; check the tool's reply (at {when}).", ask.answer.as_deref().unwrap_or_default()),
            "Next: check the tool's reply before deciding whether to retry.".to_string(),
        ),
        ProviderConsentOutcome::Expired => (
            format!("Expired at {when}: nobody answered in time, so nothing was allowed."),
            "Next: nothing to retry now. If the action is still needed, running it again asks the user again."
                .to_string(),
        ),
    };
    Some(system_reminder(
        &[
            format!("Your consent request {} has been settled.", ask.request_id),
            format!("Question: {}", ask.question),
            format!("Outcome: {result}"),
            next,
        ]
        .join("\n"),
    ))
}

pub fn work_show_pending_ask(ask: &AskRequest) -> Value {
    let mut value = json!({"id":ask.request_id,"question":ask.question,"askedAt":ask.asked_at});
    if let Some(options) = &ask.options {
        value["options"] = json!(options);
    }
    for (field, text) in [
        ("context", &ask.context),
        ("defaultDecision", &ask.default_decision),
        ("whyItMatters", &ask.why_it_matters),
    ] {
        if let Some(text) = text {
            value[field] = json!(text);
        }
    }
    value
}

pub fn build_parent_answer_delivery_text(ask: &AskRequest) -> String {
    system_reminder(&format!(
        "Answer to your earlier question {} (\"{}\"):\n{}",
        ask.request_id,
        ask.question,
        ask.answer.as_deref().unwrap_or("(no text)")
    ))
}

pub fn build_proceed_text(ask: &AskRequest) -> String {
    let fallback = ask
        .default_decision
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    system_reminder(&[
        format!("Your parked question {} got no answer within the window, so proceed with your default now.", ask.request_id),
        format!("Question: {}", ask.question),
        fallback
            .map(|f| format!("Your stated default: {f}"))
            .unwrap_or_else(|| "(No explicit default was recorded: proceed with your best judgment.)".to_string()),
    ].join("\n"))
}

pub fn build_proceed_snapshot_text(
    ask: &AskRequest,
    snapshot: &prefrontal_core_store::AskProceedSnapshot,
) -> String {
    if snapshot.round.is_some() {
        system_reminder(&format!("Your parked form {} got no answer within the window, so proceed with these defaults now.\n{}",
            ask.request_id, snapshot.answer.as_deref().expect("resolved form has an answer block")))
    } else {
        build_proceed_text(ask)
    }
}

/// Names the environment fault in a worker's failure reason, or None when the
/// failure is worker-specific and the redispatch ladder should run normally.
///
/// An environment fault is one where the HARNESS ITSELF cannot start: the worker
/// dies before reading its prompt, so the outcome is identical for every slice
/// and every generation until a human fixes the host. Matching is on the
/// substrings the faults actually emit, kept narrow so a worker that merely
/// MENTIONS a schema in its output is never mistaken for a dead harness.
pub fn environment_fault_reason(failure_reason: Option<&str>) -> Option<&'static str> {
    let reason = failure_reason?;
    // Magic Context fails closed when the shared cache DB is newer than the
    // loaded build supports, rather than corrupting it or silently degrading.
    if reason.contains("Magic Context cannot operate") {
        return Some("magic-context schema fence");
    }
    if reason.contains("is newer than this build supports") {
        return Some("shared-database schema skew");
    }
    if reason == "create_failed"
        || reason.starts_with("create_failed:")
        || reason.contains("host unreachable")
        || reason.contains("session creation did not complete")
    {
        return Some("session-create environment fault");
    }
    None
}

/// The first blocker that is NOT yet satisfied, or None when every declared
/// blocker is done. `waiting_on_you` reports a `blocked_by` action only for
/// these: naming a settled blocker leaves a row the reader can never clear.
pub fn first_unsatisfied_blocker(blockers: &[(String, WorkItemStatus)]) -> Option<String> {
    blockers
        .iter()
        .find(|(_, status)| *status != WorkItemStatus::Done)
        .map(|(id, _)| id.clone())
}

pub fn parent_wake_provider_for_task(task: &ManagerTaskRecord) -> Option<String> {
    let owner = task.owner_provider_id.as_ref().filter(|p| !p.is_empty());
    if owner.and_then(|p| is_substrate_owner(p)).is_some() {
        task.parent_provider_id
            .clone()
            .filter(|p| !p.is_empty())
            .or_else(|| owner.cloned())
    } else {
        owner.cloned()
    }
}

/// The parent-context refresh from a prompt op's params (so a later wake targets this prompting turn).
pub fn parent_context_from_params(
    params: &Value,
) -> prefrontal_core::manager::store::ParentContextUpdate {
    prefrontal_core::manager::store::ParentContextUpdate {
        parent_session_id: opt_str(params, "parentSessionId"),
        parent_message_id: opt_str(params, "parentMessageId"),
        parent_tool_call_id: opt_str(params, "parentToolCallID"),
        parent_agent: opt_str(params, "parentAgent"),
        parent_model_json: params
            .get("parentModel")
            .filter(|v| !v.is_null())
            .map(|v| v.to_string()),
        parent_tools_json: params
            .get("parentTools")
            .filter(|v| !v.is_null())
            .map(|v| v.to_string()),
    }
}

/// Build a `prompt_session` payload that re-prompts a WORKER session with the user's text. The worker
/// session already holds its own agent/tools/system from the initial prompt, so we carry only the
/// task's agent + model (for routing/variant continuity) + the text, mirroring `send_stall_nudge`.
/// no_reply=false → the wake RUNS a worker turn. transport in_process (a worker session is always
/// in-process-owned on its own provider; only PARENT wakes need live_server routing).
pub fn build_worker_prompt_payload(
    task: &ManagerTaskRecord,
    session_id: &str,
    text: &str,
) -> Result<Value, crate::worker_prompt::WorkerPromptError> {
    let mut payload = json!({
        "target_session_id": session_id,
        "no_reply": false,
        "transport": "in_process",
        "parts": [{ "type": "text", "text": text }],
    });
    crate::worker_prompt::apply_task(&mut payload, task)?;
    crate::llm_runner_consumer::apply_mason_contract_for_task(task, &mut payload);
    Ok(payload)
}

/// A worker prompt meant for the model's CURRENT work (a head's `work prompt` to a running
/// worker, or a parent's answer to the worker's ask). On Broca it steers into the running
/// turn instead of waiting behind it, as medium and high urgency prompts do on OpenCode and
/// Pi; Broca starts a turn when the session is idle. Only Broca payloads carry the request;
/// other harnesses choose their own delivery. Messages that start new work (first prompts,
/// follow-ups after a terminal run, stall resumes and continuation nudges) use
/// [`build_worker_prompt_payload`] and queue.
pub fn build_worker_steer_payload(
    task: &ManagerTaskRecord,
    session_id: &str,
    text: &str,
) -> Result<Value, crate::worker_prompt::WorkerPromptError> {
    let mut payload = build_worker_prompt_payload(task, session_id, text)?;
    if runs_on_llm_runner(task) {
        crate::llm_runner_consumer::request_steer(&mut payload);
    }
    Ok(payload)
}

pub const STARTUP_STEERS_KEY: &str = "startupSteers";

pub fn startup_steer_records(task: &ManagerTaskRecord) -> Vec<Value> {
    startup_steer_records_from(task.progress_json.as_deref())
}

pub fn startup_steer_records_from(progress_json: Option<&str>) -> Vec<Value> {
    progress_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| {
            value
                .get(STARTUP_STEERS_KEY)
                .and_then(Value::as_array)
                .cloned()
        })
        .unwrap_or_default()
}

pub fn startup_steer_queue_reply(task: &ManagerTaskRecord, _record: &Value) -> Value {
    json!({
        "ok": true,
        "action": "queued",
        "state": "starting",
        "sessionId": task.session_id,
        "delivery": "queued_startup",
        "note": "queued; delivers after the worker's first turn starts"
    })
}

pub fn startup_steers_for_show(task: &ManagerTaskRecord) -> Option<Value> {
    let progress = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    startup_steers_for_show_from(task, progress.as_ref())
}

pub(crate) fn startup_steers_for_show_from(
    task: &ManagerTaskRecord,
    progress: Option<&Value>,
) -> Option<Value> {
    let terminal =
        is_terminal_state_token(task.task_state.as_deref().unwrap_or(&task.status_snapshot));
    let records = progress
        .and_then(|root| root.get(STARTUP_STEERS_KEY))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|record| {
            let effect_id = record.get("effectId")?.as_str()?;
            let mut projection = json!({
                "effectId": effect_id,
                "state": record.get("state").and_then(Value::as_str).unwrap_or("queued"),
            });
            if let Some(run_id) = record.get("runId") {
                projection["runId"] = run_id.clone();
            }
            if let Some(reason) = record.get("reason") {
                projection["reason"] = reason.clone();
            }
            if terminal && projection["state"] == "queued" {
                projection["state"] = json!("dropped");
                projection["reason"] = json!(startup_failure_reason(task));
            }
            Some(projection)
        })
        .collect::<Vec<_>>();
    (!records.is_empty()).then_some(Value::Array(records))
}

pub fn startup_failure_reason(task: &ManagerTaskRecord) -> String {
    match (task.terminal_reason.as_deref(), task.last_error.as_deref()) {
        (Some(reason), Some(detail)) if reason != detail => format!("{reason}: {detail}"),
        (Some(reason), _) => reason.to_string(),
        (_, Some(detail)) => detail.to_string(),
        _ => "worker startup failed before the queued steer could be sent".to_string(),
    }
}

/// The outcome of a gate eval: the decision + whether it completed the task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GateEvalResult {
    pub decision: CompletionDecision,
    pub completed: bool,
    pub silent_hang_duration_ms: Option<i64>,
    /// The task is BLOCKED on a parent answer (Awaiting) or the ask store could not be read
    /// (Unknown): a fail-closed "not decisive". The stall ladder must SKIP a blocked result
    /// (never nudge/terminalize a task that is legitimately waiting on its parent), distinct
    /// from a decisive not-complete (which the ladder may act on).
    pub blocked: bool,
}

/// RAII guard that clears a session's `gate_in_flight` once-guard on EVERY exit path from
/// a gate eval (Ok / error / early-return / panic), so a hung/failed read can NEVER
/// strand the session with the guard stuck set. The
/// per-tick semaphore permit is held by the spawned task's `OwnedSemaphorePermit` and
/// dropped alongside this guard when the eval future ends.
pub struct GateGuard {
    pub candidacy: Arc<Mutex<HashMap<String, SessionCandidacy>>>,
    pub session_id: String,
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        let mut map = crate::session_lock!(self.candidacy, Candidacy);
        if let Some(c) = map.get_mut(&self.session_id) {
            c.gate_in_flight = false;
        }
    }
}

/// One gate evaluation counted in the `gate_evals_in_flight` health counter. The count goes up
/// when the guard is made and down when it drops, so an evaluation that panics, or whose task is
/// cancelled mid-await, cannot leave the counter reporting an evaluation that no longer runs.
pub struct GateEvalInFlight {
    pub observable: Arc<Mutex<ManagerObservable>>,
}

impl GateEvalInFlight {
    pub fn enter(observable: Arc<Mutex<ManagerObservable>>) -> Self {
        Self::adjust(&observable, 1);
        Self { observable }
    }

    // Tolerates a poisoned lock: this also runs while a panicking evaluation unwinds, where a
    // second panic would abort the process.
    pub fn adjust(observable: &Mutex<ManagerObservable>, delta: i32) {
        let mut obs = observable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        obs.gate_evals_in_flight = (obs.gate_evals_in_flight as i32 + delta).max(0) as u32;
    }
}

impl Drop for GateEvalInFlight {
    fn drop(&mut self) {
        Self::adjust(&self.observable, -1);
    }
}

/// The precise outcome of `bind_created_session_or_abort_orphan`: replaces the overloaded `bool`
/// so a caller reports the TRUE task state (running vs still-starting) and never lies "running"
/// for a deferred/contended bind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindOutcome {
    /// THIS call bound the session; the caller proceeds to drive Starting→Running.
    BoundHere,
    /// A concurrent path bound/aborted/terminalized the task (same-session bind, orphan aborted,
    /// or the row is gone): it owns the task + its session now.
    OwnedByConcurrentPath,
    /// The bind could not be confirmed this pass (retry exhaustion under contention, or an
    /// ambiguous store error); the task is STILL `starting`, left for settled-create recovery.
    DeferredStillStarting,
}

/// RAII membership in `starts_in_flight`: inserted before spawning a start future and removed on
/// EVERY exit (Ok/Err/panic), so recovery never requeues a pending row whose start is committed but
/// whose spawned future has not reached its first poll yet.
pub struct StartGuard {
    pub set: Arc<Mutex<std::collections::HashSet<String>>>,
    pub task_id: String,
    pub queued: Option<QueuedTask>,
    pub(crate) worktree_include_reply: Option<super::worktree_include_notice::ReplySender>,
}

impl Drop for StartGuard {
    fn drop(&mut self) {
        if let Ok(mut set) = self.set.lock() {
            set.remove(&self.task_id);
        }
    }
}

/// A short diagnostic tag for the health report's `last_event_type`.
pub fn event_type_tag(event: &CanonicalEvent) -> &'static str {
    match event {
        CanonicalEvent::SessionActivity { .. } => "session_activity",
        CanonicalEvent::SessionStatus { .. } => "session_status",
        CanonicalEvent::TurnEnded { .. } => "turn_ended",
        CanonicalEvent::SessionCompacted { .. } => "session_compacted",
        CanonicalEvent::SessionError { .. } => "session_error",
        CanonicalEvent::TodoUpdated { .. } => "todo_updated",
        CanonicalEvent::ToolCall { .. } => "tool_call",
        CanonicalEvent::SessionDeleted { .. } => "session_deleted",
    }
}

/// Resolve the single holistic work_quality score from a finalize/settle op's
/// params, tolerating the pre-cutover two-score shape during the fleet reload
/// window. A new plugin sends `work_quality`; an unreloaded plugin sends
/// `code_quality`/`correctness` (code_quality was the craft axis, so it wins;
/// correctness is the fallback). Returns None when no score field is present
/// (the caller decides whether that outcome requires one). Rejects a present
/// score outside 0..=100.
pub fn parse_work_quality_param(params: &Value) -> Result<Option<i64>, ManagerOpError> {
    let raw = params
        .get("work_quality")
        .or_else(|| params.get("workQuality"))
        .or_else(|| params.get("code_quality"))
        .or_else(|| params.get("codeQuality"))
        .or_else(|| params.get("correctness"));
    let Some(raw) = raw else { return Ok(None) };
    if raw.is_null() {
        return Ok(None);
    }
    let value = raw
        .as_i64()
        .ok_or_else(|| ManagerOpError::invalid("score must be an integer"))?;
    if !(0..=100).contains(&value) {
        return Err(ManagerOpError::invalid("score must be in 0..=100"));
    }
    Ok(Some(value))
}

/// RAII removal of a task id from an in-flight set: the id is removed on drop (normal return,
/// panic, OR mid-await cancellation), so a recovery pass can never permanently strand a row in
/// the in-flight set.
pub struct InFlightGuard {
    pub set: Arc<Mutex<std::collections::HashSet<String>>>,
    pub id: String,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Ok(mut s) = self.set.lock() {
            s.remove(&self.id);
        }
    }
}

/// How long a substrate run may sit with its request transform unavailable before the task is
/// failed as `transform_unavailable`. Nobody can act on this wait: the transform returns or it
/// does not. Fifteen minutes is the same patience the lifecycle already gives a provider whose
/// status reads keep failing (`PROVIDER_UNREADABLE_DEADLINE_MS`): long enough to ride out a
/// restart or a short outage, short enough that the parent learns the worker is gone while the
/// work is still worth relaunching.
pub const SUBSTRATE_TRANSFORM_UNAVAILABLE_BOUND_MS: i64 = 15 * 60_000;
