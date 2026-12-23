//! The head's side of a worker sandbox-escape request: the question it reads
//! and the answer it gives with `work(action="prompt", id="esc_…", prompt=…)`.
//!
//! The answer is a prefixed prompt rather than a structured form, because the
//! escape request is not an ask row: `work(prompt)` already carries free text
//! to a target id, and the `esc_` id routes it here the way an `acc_` id routes
//! a permission answer. Three prefixes are accepted: `run:` followed by the
//! output, `decline:` with an optional note, and `forward`. Anything else is
//! refused and records nothing.

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core_store::worker_escape::{EscapeState, NewEscape};
use prefrontal_core_store::AlfonsoCoreStore;

use super::OUTPUT_MAX_BYTES;

/// The title and id of the work a worker execution runs, for the head's text.
pub fn work_label(store: &AlfonsoCoreStore, task: &str) -> Result<(String, String), String> {
    let item = store
        .work_item_for_execution(task)
        .map_err(|error| error.to_string())?
        .map(|id| store.get_item(&id))
        .transpose()
        .map_err(|error| error.to_string())?
        .flatten();
    Ok(match item {
        Some(item) => (item.title, item.id),
        None => {
            let row = store.get_task(task).map_err(|error| error.to_string())?;
            (
                row.and_then(|row| row.description).unwrap_or_default(),
                task.to_owned(),
            )
        }
    })
}

/// A fence longer than any run of backticks in `text`, so the text shows
/// verbatim and cannot close the fence early.
fn fenced(text: &str) -> String {
    let mut longest = 0;
    let mut run = 0;
    for ch in text.chars() {
        if ch == '`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    let fence = "`".repeat((longest + 1).max(3));
    format!("{fence}\n{text}\n{fence}")
}

/// The question filed in the head's inbox. The command, folder and reason are
/// shown verbatim inside fences; the work title is flattened to one line, as
/// worker notices do.
pub fn question(title: &str, item: &str, request_id: &str, new: &NewEscape<'_>) -> String {
    use prefrontal_core::wakes::render::sanitize_wake_value as sanitize;
    format!(
        "Your worker on \"{title}\" ({item}) wants to run a command outside its sandbox and is waiting for your answer.\n\
         Shell: {shell}\n\
         Folder:\n{folder}\n\
         Reason (the worker's words):\n{reason}\n\
         Command:\n{command}\n\
         Answer with work(action=\"prompt\", id=\"{request_id}\", prompt=…) in one of three forms:\n\
         - prompt=\"run: <output>\": you ran the command yourself. The text after \"run:\" goes to the worker as the command's output.\n\
         - prompt=\"decline: <note>\": the worker must not run it. The note is optional and goes to the worker.\n\
         - prompt=\"forward\": the person decides on an approval card, and the worker waits for that.\n\
         Run it only if you would run it in your own work. You can't let the worker run it itself.",
        title = sanitize(title),
        item = sanitize(item),
        shell = new.shell,
        folder = fenced(new.folder),
        reason = fenced(new.reason),
        command = fenced(new.command),
    )
}

#[derive(Debug, PartialEq, Eq)]
pub enum Answer<'a> {
    Ran(&'a str),
    Declined(Option<&'a str>),
    Forward,
}

/// Read the head's prompt: `run: <output>`, `decline` or `decline: <note>`,
/// or `forward`. The keyword is case-insensitive; text after `forward` is
/// ignored because forwarding takes no reason.
pub fn parse_answer(prompt: &str) -> Option<Answer<'_>> {
    let trimmed = prompt.trim();
    let (keyword, rest) = match trimmed.split_once(':') {
        Some((keyword, rest)) => (keyword.trim(), Some(rest.trim())),
        None => (trimmed, None),
    };
    match keyword.to_ascii_lowercase().as_str() {
        "run" => rest.map(Answer::Ran),
        "decline" => Some(Answer::Declined(rest.filter(|note| !note.is_empty()))),
        "forward" => Some(Answer::Forward),
        _ => None,
    }
}

/// Cut `text` to at most `max` bytes, marker included, on a character boundary.
pub fn bound(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let marker = format!(
        "\n[The rest was cut: the Fonso's full reply was {} bytes.]",
        text.len()
    );
    let mut keep = max.saturating_sub(marker.len());
    while !text.is_char_boundary(keep) {
        keep -= 1;
    }
    format!("{}{marker}", &text[..keep])
}

/// Answer an escape request from the head's `work(action="prompt")` call.
/// `head` is the agent of the caller's live head scope. Returns the text the
/// head reads; a refusal starts with `Error:` and records nothing.
pub fn answer(
    store: &AlfonsoCoreStore,
    head: Option<&str>,
    request_id: &str,
    prompt: &str,
    now: i64,
) -> Result<String, String> {
    let unknown = || format!("Error: None of your workers has an escape request {request_id}.");
    let Some(row) = store
        .worker_escape(request_id)
        .map_err(|error| error.to_string())?
        .filter(|row| head.is_some() && row.head_agent_id.as_deref() == head)
    else {
        return Ok(unknown());
    };
    let row = super::settle(store, row, now).map_err(|refusal| refusal.message)?;
    let closed = |state: EscapeState| {
        format!(
            "Error: Escape request {request_id} is already closed ({}). Nothing was recorded.",
            state.as_str()
        )
    };
    if row.state != EscapeState::Pending {
        return Ok(closed(row.state));
    }
    let Some(parsed) = parse_answer(prompt) else {
        return Ok(format!(
            "Error: Answer escape request {request_id} with prompt=\"run: <output>\", prompt=\"decline: <note>\" or prompt=\"forward\". Nothing was recorded."
        ));
    };
    let (state, text) = match parsed {
        Answer::Ran(output) => (EscapeState::Ran, Some(bound(output, OUTPUT_MAX_BYTES))),
        Answer::Declined(note) => (
            EscapeState::Declined,
            note.map(|note| bound(note, OUTPUT_MAX_BYTES)),
        ),
        Answer::Forward => (EscapeState::Forward, None),
    };
    let (closed_now, after) = store
        .worker_escape_resolve(request_id, state, text.as_deref(), "answered", now)
        .map_err(|error| error.to_string())?
        .ok_or_else(unknown)?;
    if !closed_now {
        return Ok(closed(after.state));
    }
    Ok(match state {
        EscapeState::Ran => {
            format!("Sent your output to the worker ({request_id}).")
        }
        EscapeState::Declined => {
            format!("Told the worker you declined ({request_id}).")
        }
        _ => format!("Forwarded ({request_id}): the person decides on an approval card, and the worker waits for that."),
    })
}
