//! Owner-requested stops retain the task, session and checkout. The pause ledger
//! is committed before asking the runner to stop, so a late cancel echo cannot
//! be mistaken for worker failure and a lost reply cannot silently revive it.

use crate::op_error::ManagerOpError;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::json;
use serde_json::Value;
/// The resume turn's opening line. A resume whose stored text is only this line carries no
/// owner text: the worker is just told to continue.
pub const OWNER_RESUME_TEXT: &str = "The owning head resumed this task. Continue in this same session and worktree; do not restart the task.";

#[cfg(any(test, feature = "test-support"))]
pub struct SafeStopProbe {
    /// Whether the last stop said that the person asked for it.
    pub person_stopped: std::sync::atomic::AtomicBool,
    pub entered: tokio::sync::Notify,
    pub release: tokio::sync::Notify,
    pub block: bool,
    pub unknown: bool,
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub struct PauseIngressProbe {
    pub status_reads: std::sync::atomic::AtomicUsize,
    pub terminal_callbacks: std::sync::atomic::AtomicUsize,
    pub transcript_reads: std::sync::atomic::AtomicUsize,
}

/// Adds to a resume reply the id of the open question the resume prompt answered, and
/// says so in its rendered text.
pub fn retired_pause_message(send_id: Option<&str>, text: &str, unknown: bool) -> Value {
    let kind = match send_id {
        Some(id) if id.starts_with("sidekick-answer-") => "sidekick_answer",
        Some(id) if id.starts_with("ask-answer-") || id.starts_with("parent-answer-") => {
            "parent_answer"
        }
        Some(id) if id.starts_with("owner-resume-") => "resume",
        _ if text.trim_start().starts_with("<system-reminder>") => "core_notice",
        _ => "owner_steer",
    };
    json!({"sendId":send_id,"kind":kind,
        "label":text.split_whitespace().collect::<Vec<_>>().join(" ").chars().take(120).collect::<String>(),
        "delivery":if unknown { "unknown" } else { "not_delivered" }})
}

/// The owner-facing list of messages a released outcome dropped, so the owner can
/// send again any that still matter. Empty when nothing was dropped.
pub fn retired_messages_text(retired: &[Value]) -> String {
    if retired.is_empty() {
        return String::new();
    }
    let lines = retired
        .iter()
        .map(|message| {
            let kind = message["kind"]
                .as_str()
                .unwrap_or("message")
                .replace('_', " ");
            let reached = if message["delivery"] == "unknown" {
                "may have reached it"
            } else {
                "never reached it"
            };
            format!(
                "\n- {kind} ({reached}): {}",
                message["label"].as_str().unwrap_or_default()
            )
        })
        .collect::<String>();
    format!("\nThese messages were dropped with it. Send again any that still matter:{lines}")
}

pub fn with_answered_ask(mut reply: Value, ask: Option<&str>) -> Value {
    if let Some(ask) = ask {
        reply["answeredAsk"] = json!(ask);
        let rendered = reply["rendered_text"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        reply["rendered_text"] = json!(format!(
            "{rendered} The resume prompt answered its open ask {ask}."
        ));
    }
    reply
}

/// The reply when the runner refused the resume prompt outright. A refusal proves
/// nothing reached the worker, so the next resume is sent again as a new attempt;
/// the owner's job is only to clear what the runner objected to.
pub fn resume_refused_message(intent: &prefrontal_core::effects::types::EffectIntent) -> String {
    let code = intent.error_code.as_deref().unwrap_or("unknown");
    let reason = intent
        .error_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<Value>(json).ok())
        .and_then(|error| error["message"].as_str().map(str::to_owned))
        .map(|message| message.chars().take(300).collect::<String>())
        .map(|message| format!(" ({message})"))
        .unwrap_or_default();
    format!(
        "The runner refused this resume with {code}{reason}, so the prompt reached nothing and the worker stays paused. Resume again once the cause is fixed; core sends it as a new attempt with the same prompt."
    )
}

/// The refusal for a pause that cannot apply to `task` in its current state. The
/// message names that state and, where one exists, a next step for the owner.
pub fn pause_refusal(task: &ManagerTaskRecord, code: &'static str) -> ManagerOpError {
    let id = &task.background_task_id;
    let state = task.task_state.as_deref().unwrap_or(&task.status_snapshot);
    let message = if task.finalized_at.is_some() {
        format!("Worker {id} is already settled (state {state}); there is nothing left to hold. Launch new work if more is needed.")
    } else {
        match state {
            "completed" | "completing" => format!("Worker {id} has finished and delivered its result (state {state}); there is no run left to hold. Review the delivery with work(action=\"show\")."),
            "cancelled" => format!("Worker {id} was cancelled (state cancelled); there is nothing left to hold."),
            "error" | "interrupt" => format!("Worker {id} has ended (state {state}); there is nothing left to hold. Review the failure with work(action=\"show\") or relaunch the work."),
            "pending" | "starting" => format!("Worker {id} has not started yet (state {state}); retry pause once it is running, or cancel it."),
            other => format!("Worker {id} is in state {other}; pause applies only to a running worker."),
        }
    };
    ManagerOpError { code, message }
}

#[path = "worker_pause/service.rs"]
pub mod worker_pause_service;
