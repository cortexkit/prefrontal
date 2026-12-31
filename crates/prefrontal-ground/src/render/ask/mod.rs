use serde_json::{json, Map, Value};

pub const OP_RENDER: &str = "ask.render";

mod thread;

#[cfg(test)]
mod read_tests;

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

pub fn normalize_options_in_params(params: &mut Value) -> Vec<String> {
    let normalized = params
        .get("options")
        .and_then(Value::as_array)
        .map(|options| options.iter().filter_map(option_label).collect::<Vec<_>>())
        .unwrap_or_default();
    let Some(object) = params.as_object_mut() else {
        return normalized;
    };
    if normalized.is_empty() {
        object.remove("options");
    } else {
        object.insert(
            "options".to_string(),
            Value::Array(
                normalized
                    .iter()
                    .map(|label| json!({ "label": label }))
                    .collect(),
            ),
        );
    }
    normalized
}

fn option_label(value: &Value) -> Option<String> {
    let candidate = match value {
        Value::String(value) => Some(value.as_str()),
        Value::Object(object) => ["label", "value", "name", "title", "text"]
            .iter()
            .find_map(|key| object.get(*key).filter(|candidate| !candidate.is_null()))
            .and_then(Value::as_str),
        _ => None,
    }?;
    let trimmed = candidate.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

pub fn render(input: &Value) -> Result<Value, RenderError> {
    let operation = string_field(input, "operation")?;
    let now_ms = input
        .get("now_ms")
        .and_then(Value::as_i64)
        .ok_or_else(|| RenderError::invalid("ask.render requires integer now_ms"))?;
    let text = match operation {
        "create" => {
            let mut text = render_create(object_field(input, "request")?, now_ms)?;
            for kept in input
                .get("kept_questions")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .take(3)
            {
                let kept = kept.as_object().ok_or_else(|| {
                    RenderError::invalid("ask.render kept_questions entries must be objects")
                })?;
                text.push_str(&format!(
                    "\nThe user already keeps this question of yours for later: {} \"{}\". If the new one asks the same, dismiss it.",
                    map_string(kept, "requestID")?,
                    map_string(kept, "question")?
                ));
            }
            Ok(text)
        }
        "list" => {
            let asks = array_field(input, "asks")?;
            let mut text = render_list(
                asks,
                now_ms,
                input.get("state").and_then(Value::as_str).unwrap_or("open"),
            )?;
            if let Some(total) = input
                .get("total")
                .and_then(Value::as_u64)
                .filter(|total| *total > asks.len() as u64)
            {
                text.push_str(&format!(
                    "\nShowing the newest {} of {total} asks. Use ask(action=\"read\", id=…) to read an ask.",
                    asks.len()
                ));
            }
            Ok(text)
        }
        "read" => return render_read(object_field(input, "request")?, input, now_ms),
        "append" => render_append(object_field(input, "result")?),
        "dismiss" => render_dismiss(input),
        "update" => render_update(input, now_ms),
        other => Err(RenderError::invalid(format!(
            "ask.render operation '{other}' is unknown"
        ))),
    }?;
    Ok(json!({ "rendered_text": text }))
}

fn render_create(request: &Map<String, Value>, now_ms: i64) -> Result<String, RenderError> {
    let request_id = map_string(request, "requestID")?;
    if request.get("recipientKind").and_then(Value::as_str) == Some("supervisor") {
        return Ok(format!(
            "{request_id} · sent to {}, the Fonso you report to, not to the user. It answers or passes the ask on to the user; either way the answer reaches you like any ask answer.",
            map_string(request, "recipientAgentID")?
        ));
    }
    let mut rendered = format!(
        "{request_id} · {} · The user sees this ask in the chat and on the phone, so don't repeat it in your reply. If they answer in chat, close it with ask(action:\"dismiss\", id:\"{request_id}\").",
        describe_silence_policy(request, now_ms)
    );
    if request.get("answerKind").and_then(Value::as_str) == Some("form") {
        if let Some(answer) = request
            .get("answer")
            .and_then(Value::as_str)
            .filter(|answer| !answer.is_empty())
        {
            // Stored form answers already contain the sanitized block from render_answer_block.
            // Append that block unchanged instead of rebuilding rows from the form rounds.
            rendered.push('\n');
            rendered.push_str(answer);
        }
    }
    Ok(rendered)
}

fn describe_silence_policy(request: &Map<String, Value>, now_ms: i64) -> String {
    if request.get("recipientKind").and_then(Value::as_str) == Some("supervisor") {
        return "it waits for the Fonso you report to; its default applies only once the ask reaches the user".into();
    }
    let warning = request
        .get("recordWarning")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(|value| format!("{value}; "))
        .unwrap_or_default();
    let fallback = request
        .get("defaultDecision")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let policy = request.get("silencePolicy").and_then(Value::as_object);
    let mode = policy
        .and_then(|policy| policy.get("mode"))
        .and_then(Value::as_str)
        .unwrap_or("block");
    match mode {
        "fyi" => format!(
            "{warning}parked as an FYI: proceed now with{}; the user is only being notified.",
            fallback
                .map(|value| format!(" your default ({value})"))
                .unwrap_or_else(|| " your best judgment".to_string())
        ),
        "veto_window" => {
            let window = policy
                .and_then(|policy| policy.get("waitUntil"))
                .and_then(Value::as_i64)
                .filter(|wait_until| *wait_until != 0)
                .map(|wait_until| {
                    let minutes = (((wait_until - now_ms) as f64 / 60_000.0).round() as i64).max(1);
                    format!(" in ~{minutes} min (later while they're at the computer)")
                })
                .unwrap_or_default();
            format!(
                "{warning}parked for the user; if they don't respond{window} you'll be told to proceed with{}. Keep working other threads meanwhile.",
                fallback
                    .map(|value| format!(" your default ({value})"))
                    .unwrap_or_else(|| " your best judgment".to_string())
            )
        }
        _ => format!(
            "{warning}this one blocks; do NOT act on this thread until they answer. Keep working other threads."
        ),
    }
}

fn render_list(asks: &[Value], now_ms: i64, state: &str) -> Result<String, RenderError> {
    if asks.is_empty() {
        return Ok(if state == "open" {
            "No open questions."
        } else {
            "No questions match the state filter."
        }
        .to_string());
    }
    let mut lines = Vec::with_capacity(asks.len() + 1);
    lines.push(if state == "open" {
        format!("{} open question(s):", asks.len())
    } else {
        format!("{} question(s):", asks.len())
    });
    for ask in asks {
        let ask = ask
            .as_object()
            .ok_or_else(|| RenderError::invalid("ask.render list entries must be objects"))?;
        let request_id = map_string(ask, "requestID")?;
        let question = map_string(ask, "question")?;
        let options = ask
            .get("options")
            .and_then(Value::as_array)
            .map(|options| {
                options
                    .iter()
                    .filter_map(|option| {
                        let label = option.get("label").and_then(Value::as_str)?;
                        let recommended = option
                            .get("recommended")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        Some(if recommended {
                            format!("{label} (recommended)")
                        } else {
                            label.to_string()
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let options = if options.is_empty() {
            String::new()
        } else {
            format!(" · options: {}", options.join(", "))
        };
        let asked_at = ask.get("askedAt").and_then(Value::as_i64).ok_or_else(|| {
            RenderError::invalid("ask.render list entry requires integer askedAt")
        })?;
        let mode = ask
            .get("silencePolicy")
            .and_then(Value::as_object)
            .and_then(|policy| policy.get("mode"))
            .and_then(Value::as_str)
            .unwrap_or("block");
        let asked_age = format_age(asked_at, now_ms);
        let mut kept = String::new();
        if let Some(mark) = ask
            .get("kept_for_later")
            .filter(|mark| !mark.is_null())
            .and_then(Value::as_object)
        {
            if let Some(kept_at) = mark.get("at_ms").and_then(Value::as_i64) {
                let age = format_age(kept_at, now_ms);
                if mark.get("by").and_then(Value::as_str) == Some("asker") {
                    kept.push_str(&format!(" · you parked it {age}"));
                } else {
                    kept.push_str(&format!(" · the user kept it for later {age}"));
                }
                if let Some(note) = mark.get("note").and_then(Value::as_str) {
                    kept.push_str(&format!(" (\"{note}\")"));
                }
            }
        }
        let line = if state == "open" {
            let answer = match ask.get("waitsOnYou") {
                Some(waits) => format!(
                    " · {} asked you: answer it with ask(action=\"answer\")",
                    waits["from"]
                        .as_str()
                        .unwrap_or("a Fonso that reports to you")
                ),
                None => String::new(),
            };
            format!(
                "  {request_id} · {question}{options} · asked {asked_age}{kept}{answer} · on silence: {mode}"
            )
        } else {
            match ask_state(ask) {
                word @ "open" => format!(
                    "  {request_id} · {question}{options} · {word} {asked_age}{kept} · on silence: {mode}"
                ),
                // What was decided matters now, not what could have been chosen.
                word => {
                    let closed_age = ["answeredAt", "answeredAtMs", "autoProceededAt", "canceledAt"]
                        .into_iter()
                        .find_map(|key| ask.get(key).and_then(Value::as_i64))
                        .map_or(asked_age, |at| format_age(at, now_ms));
                    let answer = ask
                        .get("answer")
                        .and_then(Value::as_str)
                        .map(|answer| format!(": {}", one_line(answer, LISTED_ANSWER_CHARS)))
                        .unwrap_or_default();
                    format!("  {request_id} · {question}{kept} · {word} {closed_age}{answer}")
                }
            }
        };
        lines.push(line);
    }
    Ok(lines.join("\n"))
}

/// The list names an answer; `ask(action="read")` has it whole.
const LISTED_ANSWER_CHARS: usize = 160;

fn one_line(text: &str, limit: usize) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().count() <= limit {
        return line;
    }
    let mut cut: String = line.chars().take(limit - 1).collect();
    cut.push('…');
    cut
}

fn ask_state(ask: &Map<String, Value>) -> &'static str {
    if ask
        .get("answeredAt")
        .or_else(|| ask.get("answeredAtMs"))
        .is_some_and(|v| !v.is_null())
    {
        "answered"
    } else if ask.get("autoProceededAt").is_some_and(|v| !v.is_null()) {
        "default on silence"
    } else if ask.get("canceledAt").is_some_and(|v| !v.is_null()) {
        if ask.get("resolution").and_then(Value::as_str) == Some("dismissed") {
            "dismissed"
        } else {
            "cancelled"
        }
    } else {
        "open"
    }
}

fn read_time(at: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(|| format!("{at} ms since epoch"))
}

fn render_read(ask: &Map<String, Value>, input: &Value, now_ms: i64) -> Result<Value, RenderError> {
    let id = map_string(ask, "requestID")?;
    let kept = ask
        .get("kept_for_later")
        .filter(|mark| !mark.is_null())
        .and_then(Value::as_object)
        .and_then(|mark| {
            mark.get("at_ms")
                .and_then(Value::as_i64)
                .map(|at_ms| (mark, at_ms))
        });
    let state_line = match kept {
        Some((mark, at_ms)) if mark.get("by").and_then(Value::as_str) == Some("asker") => {
            format!("{id} · open, parked by you {}", format_age(at_ms, now_ms))
        }
        Some((_, at_ms)) => format!(
            "{id} · open, kept for later by the user {}",
            format_age(at_ms, now_ms)
        ),
        None => format!("{id} · {}", ask_state(ask)),
    };
    let mut lines = vec![state_line];
    if let Some((mark, _)) = kept {
        if let Some(note) = mark.get("note").and_then(Value::as_str) {
            if mark.get("by").and_then(Value::as_str) == Some("asker") {
                lines.push(format!("Your note: {note}"));
            } else {
                lines.push(format!("Their note: {note}"));
            }
        }
    }
    lines.push(format!("Question: {}", map_string(ask, "question")?));
    for (key, label) in [
        ("context", "Context"),
        ("whyItMatters", "Why it matters"),
        ("defaultDecision", "Default on silence"),
    ] {
        if let Some(text) = ask.get(key).and_then(Value::as_str) {
            lines.push(format!("{label}: {text}"));
        }
    }
    if let Some(options) = ask.get("options").and_then(Value::as_array) {
        for label in options.iter().filter_map(option_label) {
            lines.push(format!("Option: {label}"));
        }
    }
    if let Some(rounds) = ask.get("rounds").and_then(Value::as_array) {
        for round in rounds {
            if let Some(questions) = round.get("questions").and_then(Value::as_array) {
                for question in questions {
                    if let Some(title) = question.get("title").and_then(Value::as_str) {
                        lines.push(format!("Question: {title}"));
                    }
                    if let Some(subtitle) = question.get("subtitle").and_then(Value::as_str) {
                        lines.push(subtitle.to_string());
                    }
                    if let Some(options) = question.get("options").and_then(Value::as_array) {
                        for label in options.iter().filter_map(option_label) {
                            lines.push(format!("Option: {label}"));
                        }
                    }
                }
            }
        }
    }
    if let Some(attachments) = ask.get("attachments").and_then(Value::as_array) {
        for attachment in attachments {
            let reference = attachment
                .get("artifactId")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| {
                    attachment
                        .get("index")
                        .and_then(Value::as_u64)
                        .map(|index| format!("index {index}"))
                })
                .unwrap_or_default();
            // A link carries its URL where a file carries its size.
            let size = attachment
                .get("byteCount")
                .and_then(Value::as_i64)
                .map(|bytes| format!("{bytes} bytes"))
                .or_else(|| {
                    attachment
                        .get("url")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_default();
            lines.push(format!(
                "Attachment: {} ({}, {}), {}",
                attachment
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
                attachment
                    .get("mime")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
                size,
                reference,
            ));
        }
    }
    let state = ask_state(ask);
    if matches!(state, "answered" | "default on silence") {
        let answer = ask
            .get("answer")
            .or_else(|| ask.get("defaultDecision"))
            .and_then(Value::as_str);
        if let Some(answer) = answer {
            lines.push(format!("Answer: {answer}"));
        }
        // Phone answers have no session stamp, even when the ask names a parent.
        // Only a matching saved answerer identifies a parent answer.
        let by = if state == "default on silence" {
            "default on silence"
        } else if ask
            .get("answeredBy")
            .and_then(Value::as_str)
            .is_some_and(|by| Some(by) == ask.get("parentSessionID").and_then(Value::as_str))
        {
            "parent"
        } else {
            "user"
        };
        lines.push(format!("Answered by: {by}"));
        if let Some(at) = ask
            .get("answeredAtMs")
            .or_else(|| ask.get("answeredAt"))
            .or_else(|| ask.get("autoProceededAt"))
            .and_then(Value::as_i64)
        {
            lines.push(format!("Answered at: {}", read_time(at)));
        }
    }
    if ask.get("canceledAt").is_some_and(|value| !value.is_null()) {
        let reason = if ask.get("resolution").and_then(Value::as_str) == Some("dismissed") {
            ask.get("answer")
                .and_then(Value::as_str)
                .unwrap_or("dismissed")
        } else {
            ask.get("resolution")
                .and_then(Value::as_str)
                .unwrap_or("cancelled")
        };
        lines.push(format!("Resolution: {reason}"));
        if let Some(at) = ask
            .get("resolutionAtMs")
            .or_else(|| ask.get("canceledAt"))
            .and_then(Value::as_i64)
        {
            lines.push(format!("Resolved at: {}", read_time(at)));
        }
    }
    let thread = thread::ThreadView::select(ask.get("thread"), input)?;
    thread.render(&mut lines);
    let mut result = json!({ "rendered_text": lines.join("\n") });
    if input["include_structured"] == true {
        let mut request: Map<_, _> = ask
            .iter()
            .filter(|(key, _)| key.as_str() != "thread")
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        if let Some(entries) = thread.entries {
            request.insert("thread".into(), Value::Array(entries));
        }
        result["structured_content"] = json!({ "request": request });
    }
    Ok(result)
}

fn format_age(asked_at: i64, now_ms: i64) -> String {
    let minutes = (((now_ms - asked_at) as f64 / 60_000.0).round() as i64).max(0);
    if minutes < 60 {
        return format!("{minutes}m ago");
    }
    let hours = (minutes as f64 / 60.0).round() as i64;
    if hours < 24 {
        format!("{hours}h ago")
    } else {
        format!("{}d ago", (hours as f64 / 24.0).round() as i64)
    }
}

fn render_append(result: &Map<String, Value>) -> Result<String, RenderError> {
    let request_id = map_string(result, "requestID")?;
    // A repeat of an append that already landed wrote nothing; say so, so the
    // caller doesn't send the same text a third time.
    if result.get("duplicate_of_recent").and_then(Value::as_bool) == Some(true) {
        return Ok(format!(
            "{request_id} · this clarification is already in the ask's thread from minutes ago, so nothing new was added; don't send it again."
        ));
    }
    Ok(format!(
        "{} · clarification appended ({} thread entries). The user reads it in the ask's thread, in the chat and on the phone, so don't repeat it in your reply.",
        request_id,
        result
            .get("threadLength")
            .and_then(Value::as_u64)
            .ok_or_else(|| RenderError::invalid("ask.render append requires threadLength"))?
    ))
}

fn render_dismiss(input: &Value) -> Result<String, RenderError> {
    let request_id = string_field(input, "request_id")?;
    let status = string_field(input, "status")?;
    Ok(match status {
        "resolved" if input["routed"] == true => format!("{request_id} · dismissed · no longer waiting on the Fonso you report to."),
        "resolved" => format!("{request_id} · dismissed · no longer waiting on the user."),
        "already_answered" => format!(
            "Error: {request_id} was already answered; the recorded answer wins and cannot be dismissed."
        ),
        "already_resolved" => format!(
            "{request_id} · already resolved (it proceeded, was delivered, or was already closed): nothing to do."
        ),
        "not_found" => format!("Error: no parked question with id {request_id}."),
        other => format!("Error: could not dismiss {request_id} ({other})."),
    })
}

fn render_update(input: &Value, now_ms: i64) -> Result<String, RenderError> {
    let request_id = string_field(input, "request_id")?;
    let status = string_field(input, "status")?;
    let request = input.get("request").and_then(Value::as_object);
    let revision = request
        .and_then(|request| request.get("revision"))
        .and_then(Value::as_i64)
        .unwrap_or(1);
    let policy = || {
        request
            .map(|request| describe_silence_policy(request, now_ms))
            .unwrap_or_default()
    };
    let attachments = attachment_change_note(input).map(|note| format!(" {note}"));
    let attachments = attachments.as_deref().unwrap_or("");
    Ok(match status {
        "updated" if request.and_then(|r| r.get("recipientKind")).and_then(Value::as_str) == Some("supervisor") =>
            format!("{request_id} · updated in place (revision {revision}); the Fonso you report to sees the new version.{attachments}{}", kept_files(input)),
        "updated" => format!(
            "{request_id} · updated in place (revision {revision}); same id, so anything referencing it stays valid. The user sees the updated ask in the chat and on the phone, so don't restate it in your reply · {}{attachments}{}",
            policy(),
            kept_files(input)
        ),
        "unchanged" => format!(
            "{request_id} · unchanged (revision {revision}): the update matched what is already recorded · {}{attachments}{}",
            policy(),
            kept_files(input)
        ),
        "already_answered" => format!(
            "Error: {request_id} was already answered; the recorded answer wins and the ask cannot be updated. Ask a new question if the decision is still open."
        ),
        "already_resolved" => format!(
            "Error: {request_id} is no longer open (dismissed, canceled, or it proceeded on its default), so it cannot be updated. Ask a new question if the decision is still open."
        ),
        "not_found" => format!("Error: no parked question with id {request_id}."),
        other => format!("Error: could not update {request_id} ({other})."),
    })
}

/// Name the files whose stored copy an update kept, with their sizes. An agent that
/// edits a file and updates the ask in one batch of calls can have the old bytes
/// read. The size lets it notice, because nothing else in the reply differs.
fn kept_files(input: &Value) -> String {
    let copies: Vec<_> = input["keptFiles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|file| {
            let title = file.get("title")?.as_str()?;
            let bytes = file.get("byteCount")?.as_i64()?;
            Some(format!("{title} ({bytes} bytes)"))
        })
        .collect();
    if copies.is_empty() {
        return String::new();
    }
    format!(
        " · same content as before: {}. If you changed one in this step, update again in a step after the edit.",
        copies.join(", ")
    )
}

/// Name what an attachment replacement removed: sending `attachments` on an
/// update replaces the whole list, so an agent that meant to refresh one file
/// needs to learn it dropped the rest. The sentence carries the counts before
/// and after plus the removed titles, and stays out of the reply entirely when
/// the list did not change.
fn attachment_change_note(input: &Value) -> Option<String> {
    let change = input.get("attachmentChange")?;
    let before = change.get("before").and_then(Value::as_u64)?;
    let after = change.get("after").and_then(Value::as_u64)?;
    let removed = change
        .get("removed")
        .and_then(Value::as_array)
        .map(|titles| {
            titles
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default();
    if removed.is_empty() {
        Some(format!(
            "This update changed the ask's attachments from {before} to {after}, because attachments replaces the whole list."
        ))
    } else {
        Some(format!(
            "This update changed the ask's attachments from {before} to {after}, because attachments replaces the whole list. It removed {removed}. To keep a file, send it again as {{artifact_id: \"art_…\"}} from ask(action=\"read\")."
        ))
    }
}

fn object_field<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, RenderError> {
    value
        .get(field)
        .and_then(Value::as_object)
        .ok_or_else(|| RenderError::invalid(format!("ask.render requires object {field}")))
}

fn array_field<'a>(value: &'a Value, field: &str) -> Result<&'a [Value], RenderError> {
    value
        .get(field)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| RenderError::invalid(format!("ask.render requires array {field}")))
}

fn string_field<'a>(value: &'a Value, field: &str) -> Result<&'a str, RenderError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| RenderError::invalid(format!("ask.render requires string {field}")))
}

fn map_string<'a>(value: &'a Map<String, Value>, field: &str) -> Result<&'a str, RenderError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| RenderError::invalid(format!("ask.render requires string {field}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_can_render_a_separate_total_without_changing_legacy_output() {
        let mut input = serde_json::json!({
            "operation": "list", "now_ms": 1000,
            "asks": [{"requestID": "ask-newest", "question": "Approve?", "askedAt": 1}]
        });
        let legacy = render(&input).unwrap()["rendered_text"].clone();
        let legacy = legacy.as_str().unwrap();
        assert!(!legacy.contains("Showing the newest"));
        input["total"] = serde_json::json!(1);
        assert_eq!(render(&input).unwrap()["rendered_text"], legacy);
        input["total"] = serde_json::json!(60);
        assert_eq!(
            render(&input).unwrap()["rendered_text"],
            format!("{legacy}\nShowing the newest 1 of 60 asks. Use ask(action=\"read\", id=…) to read an ask.")
        );
    }

    #[test]
    fn list_marks_the_recommended_option_after_its_label() {
        let reply = render(&json!({
            "operation": "list",
            "now_ms": 1000,
            "asks": [{
                "requestID": "ask_a",
                "question": "Deploy?",
                "askedAt": 1000,
                "options": [
                    {"label": "Deploy", "recommended": true},
                    {"label": "Hold"}
                ]
            }]
        }))
        .unwrap();
        assert!(reply["rendered_text"]
            .as_str()
            .unwrap()
            .contains("options: Deploy (recommended), Hold"));
    }

    #[test]
    fn update_names_removed_attachments_only_when_the_list_changed() {
        let input = || {
            json!({
                "operation": "update",
                "request_id": "ask-demo",
                "status": "updated",
                "now_ms": 1000,
                "request": {
                    "requestID": "ask-demo",
                    "revision": 2,
                    "silencePolicy": {"mode": "block"},
                },
            })
        };
        let plain = render(&input()).unwrap()["rendered_text"].clone();
        let plain = plain.as_str().unwrap();
        assert!(plain.contains("updated in place (revision 2)"));
        assert!(!plain.contains("attachments from"), "{plain}");
        let mut changed = input();
        changed["attachmentChange"] =
            json!({"before": 3, "after": 1, "removed": ["Beta", "Gamma"]});
        let reply = render(&changed).unwrap()["rendered_text"].clone();
        let reply = reply.as_str().unwrap();
        assert!(reply.contains("attachments from 3 to 1"), "{reply}");
        assert!(reply.contains("Beta") && reply.contains("Gamma"), "{reply}");
    }

    #[test]
    fn create_dismiss_hint_names_id() {
        let request = serde_json::json!({"requestID": "ask-example"});
        let rendered = render_create(request.as_object().unwrap(), 0).unwrap();
        assert!(rendered.contains("ask(action:\"dismiss\", id:\"ask-example\")"));
        assert!(!rendered.contains("request_id"));
    }

    #[test]
    fn list_and_read_show_kept_for_later_and_open_words() {
        let now = 1_800_000_000_000i64;
        let empty =
            render(&json!({"operation": "list", "state": "open", "now_ms": now, "asks": []}))
                .unwrap();
        assert_eq!(empty["rendered_text"], "No open questions.");

        let list = render(&json!({
            "operation": "list", "state": "open", "now_ms": now,
            "asks": [
                {"requestID": "ask_noted", "question": "Ship?", "askedAt": now - 60 * 60_000,
                 "silencePolicy": {"mode": "block"},
                 "kept_for_later": {"at_ms": now - 5 * 60_000, "note": "After release"}},
                {"requestID": "ask_bare", "question": "Ship?", "askedAt": now - 10 * 60_000,
                 "silencePolicy": {"mode": "veto_window"},
                 "kept_for_later": {"at_ms": now - 15 * 60_000}},
                {"requestID": "ask_plain", "question": "Deploy?", "askedAt": now - 120 * 60_000,
                 "silencePolicy": {"mode": "block"}},
            ]
        }))
        .unwrap();
        assert_eq!(
            list["rendered_text"].as_str().unwrap(),
            concat!(
                "3 open question(s):\n",
                "  ask_noted · Ship? · asked 1h ago · the user kept it for later 5m ago (\"After release\") · on silence: block\n",
                "  ask_bare · Ship? · asked 10m ago · the user kept it for later 15m ago · on silence: veto_window\n",
                "  ask_plain · Deploy? · asked 2h ago · on silence: block"
            )
        );

        // Non-open lists keep their filter header and per-row state words.
        let all = render(&json!({
            "operation": "list", "state": "all", "now_ms": now,
            "asks": [{"requestID": "ask_done", "question": "Done?", "askedAt": now - 60_000,
                      "options": [{"label": "Ship"}, {"label": "Wait"}],
                      "answer": "Ship,\nbut only the first part.",
                      "answeredAt": now, "silencePolicy": {"mode": "block"}}]
        }))
        .unwrap();
        assert_eq!(
            all["rendered_text"],
            "1 question(s):\n  ask_done · Done? · answered 0m ago: Ship, but only the first part."
        );
        // A list of all questions tells a parked one from an open one, too.
        let parked = render(&json!({
            "operation": "list", "now_ms": now, "state": "all",
            "asks": [{"requestID": "ask_parked", "question": "Later?", "askedAt": now - 60_000,
                "kept_for_later": {"at_ms": now, "note": "After release", "by": "asker"}}]
        }))
        .unwrap();
        assert_eq!(
            parked["rendered_text"],
            "1 question(s):\n  ask_parked · Later? · open 1m ago · you parked it 0m ago (\"After release\") · on silence: block"
        );

        let read_noted = render(&json!({
            "operation": "read", "now_ms": now,
            "request": {"requestID": "ask_noted", "question": "Ship?",
                        "kept_for_later": {"at_ms": now - 5 * 60_000, "note": "After release"}}
        }))
        .unwrap();
        assert_eq!(
            read_noted["rendered_text"].as_str().unwrap(),
            "ask_noted · open, kept for later by the user 5m ago\nTheir note: After release\nQuestion: Ship?"
        );

        let read_bare = render(&json!({
            "operation": "read", "now_ms": now,
            "request": {"requestID": "ask_bare", "question": "Ship?",
                        "kept_for_later": {"at_ms": now - 15 * 60_000}}
        }))
        .unwrap();
        assert_eq!(
            read_bare["rendered_text"].as_str().unwrap(),
            "ask_bare · open, kept for later by the user 15m ago\nQuestion: Ship?"
        );

        let read_plain = render(&json!({
            "operation": "read", "now_ms": now,
            "request": {"requestID": "ask_plain", "question": "Ship?"}
        }))
        .unwrap();
        assert_eq!(
            read_plain["rendered_text"],
            "ask_plain · open\nQuestion: Ship?"
        );
    }

    #[test]
    fn create_names_at_most_three_already_kept_questions() {
        let base = || {
            json!({
                "operation": "create", "now_ms": 0,
                "request": {"requestID": "ask_new", "question": "Ship?",
                            "silencePolicy": {"mode": "veto_window", "waitUntil": 1_800_000}, "defaultDecision": "ship"}
            })
        };
        let without = render(&base()).unwrap();
        let without = without["rendered_text"].as_str().unwrap();
        assert!(without.contains("parked for the user"), "{without}");
        assert!(!without.contains("already keeps"), "{without}");

        let mut input = base();
        input["kept_questions"] = json!([
            {"requestID": "ask_1", "question": "First kept?"},
            {"requestID": "ask_2", "question": "Second kept?"},
            {"requestID": "ask_3", "question": "Third kept?"},
            {"requestID": "ask_4", "question": "Fourth kept?"},
        ]);
        let with = render(&input).unwrap();
        let text = with["rendered_text"].as_str().unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert!(lines[0].contains("parked for the user"), "{text}");
        assert_eq!(lines.len(), 4, "{text}");
        assert_eq!(
            lines[1],
            "The user already keeps this question of yours for later: ask_1 \"First kept?\". If the new one asks the same, dismiss it."
        );
        assert_eq!(
            lines[3],
            "The user already keeps this question of yours for later: ask_3 \"Third kept?\". If the new one asks the same, dismiss it."
        );
        assert!(!text.contains("ask_4"), "{text}");
    }

    #[test]
    fn append_repeat_says_nothing_new_was_added() {
        let input =
            |result: Value| json!({"operation": "append", "now_ms": 1000, "result": result});
        let repeat = render(&input(json!({
            "requestID": "ask-demo", "threadLength": 1, "duplicate_of_recent": true,
        })))
        .unwrap();
        assert_eq!(
            repeat["rendered_text"],
            "ask-demo · this clarification is already in the ask's thread from minutes ago, so nothing new was added; don't send it again."
        );
        let fresh = render(&input(json!({"requestID": "ask-demo", "threadLength": 1}))).unwrap();
        assert!(fresh["rendered_text"]
            .as_str()
            .unwrap()
            .starts_with("ask-demo · clarification appended (1 thread entries)."));
    }
}
