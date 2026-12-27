//! Text rendering for detached sidekick task progress.

use serde_json::Value;

// Broca (the model runner) maintainers report continuous events from healthy ChatGPT
// streams, but xAI can reason silently for about ten minutes. A shorter display-only
// warning would flag healthy runs.
pub const POSSIBLY_STALLED_AFTER_MS: i64 = 10 * 60 * 1000;
pub const PROVIDER_RETRY_REROUTE_TEXT: &str =
    "moved to another model because its provider asked for a retry wait over a minute";

/// One line per task, for the agent waiting on the sidekick. A fact core doesn't
/// know (for example a step count from a partial transcript) is left out, never
/// guessed. A running task with nothing to report yet gets no line, so a reply
/// sent right after launch stays one sentence.
pub fn render(tasks: &Value) -> String {
    tasks
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(task_line)
        .collect::<Vec<_>>()
        .join("\n")
}

fn task_line(facts: &Value) -> Option<String> {
    let running = facts["state"].as_str().unwrap_or("running") == "running";
    let steps = facts["steps_finished"].as_u64().filter(|steps| *steps > 0);
    let sessions =
        prefrontal_core_store::sidekick_progress::describe_sidekick_sessions(&facts["sessions"]);
    let reroutes = facts["provider_retry_reroutes"].as_array();
    let runner_send_wait = facts["runner_send_wait"].as_str();
    let spend_check_wait = facts["spend_check_wait"].as_str();
    let model_slot_wait = model_slot_wait(&facts["model_slot_wait"]);
    if running
        && steps.is_none()
        && facts["last_tool"].is_null()
        && facts["silent_for_ms"].is_null()
        && sessions.is_empty()
        && reroutes.is_none_or(Vec::is_empty)
        && runner_send_wait.is_none()
        && spend_check_wait.is_none()
        && model_slot_wait.is_none()
    {
        return None;
    }
    let mut parts = vec![format!(
        "Task {}: {}",
        facts["task"].as_u64().unwrap_or(0),
        facts["state"].as_str().unwrap_or("running")
    )];
    if let Some(steps) = steps {
        parts.push(format!(
            "{steps} {} done",
            if steps == 1 { "step" } else { "steps" }
        ));
    }
    if let Some(tool) = facts["last_tool"].as_str() {
        parts.push(format!("last tool {tool}"));
    }
    if let Some(silent) = facts["silent_for_ms"].as_i64() {
        parts.push(format!("no output for {}", duration(silent)));
    }
    if let Some(wait) = runner_send_wait {
        parts.push(wait.to_owned());
    }
    if let Some(wait) = spend_check_wait {
        parts.push(wait.to_owned());
    }
    if let Some(wait) = model_slot_wait {
        parts.push(wait);
    }
    for reroute in reroutes.into_iter().flatten() {
        if let (Some(from), Some(to)) = (reroute["from"].as_str(), reroute["to"].as_str()) {
            parts.push(format!("{PROVIDER_RETRY_REROUTE_TEXT}: {from} → {to}"));
        }
    }
    let mut line = parts.join(", ");
    if facts["possibly_stalled"] == true {
        line.push_str(&format!(
            ". It may have stalled: a healthy model rarely goes {} without output. It keeps running until its deadline; cancel the sidekick to stop it",
            duration(POSSIBLY_STALLED_AFTER_MS)
        ));
    }
    line.push('.');
    if !sessions.is_empty() {
        line.push(' ');
        line.push_str(&sessions);
    }
    Some(line)
}

/// The clause for a task whose send the runner refused before starting a run,
/// while it waits to send again: routing's reason and when the next send goes.
fn model_slot_wait(wait: &Value) -> Option<String> {
    let next = chrono::DateTime::from_timestamp_millis(wait["next_ms"].as_i64()?)?;
    let reason = wait["reason"].as_str().unwrap_or("unknown");
    Some(format!(
        "waiting for a free model slot ({reason}), next try at {}",
        next.format("%H:%M:%S UTC")
    ))
}

fn duration(ms: i64) -> String {
    let seconds = ms.max(0) / 1000;
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3599 => format!("{}m", seconds / 60),
        _ => format!("{}h {}m", seconds / 3600, seconds % 3600 / 60),
    }
}

pub fn suffix(tasks: &Value) -> String {
    let text = render(tasks);
    if text.is_empty() {
        text
    } else {
        format!("\n{text}")
    }
}
