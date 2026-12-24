//! Warn a Fonso after a send succeeded when the text names work, worker or ask
//! ids this computer's store doesn't know. The send itself is never held back:
//! the id may belong to another computer, and a failed check leaves the reply
//! untouched.

use std::collections::HashSet;

use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

use crate::codemode_head_runtime::ProgramReply;
use crate::{json_response, now_ms, CoreState, HandlerOutcome, RouteContext};

const MAX_NAMED: usize = 5;
const ID_HEX_LEN: usize = 16;

fn is_id_hex(byte: u8) -> bool {
    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
}

/// Characters that join a longer identifier or word around a candidate token.
/// Punctuation, quotes, backticks, brackets and URL separators all end a token.
fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn scan_into(text: &str, out: &mut Vec<String>, seen: &mut HashSet<String>) {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let prefix_len = if bytes[i..].starts_with(b"ask_") {
            4
        } else if bytes[i..].starts_with(b"wi_") || bytes[i..].starts_with(b"bg_") {
            3
        } else {
            i += 1;
            continue;
        };
        // ASCII letters only start on UTF-8 character boundaries, and hex is
        // ASCII too, so both slice ends below are character boundaries.
        let hex_start = i + prefix_len;
        let end = hex_start + ID_HEX_LEN;
        let before_ok = i == 0 || !is_token_byte(bytes[i - 1]);
        if before_ok
            && end <= bytes.len()
            && bytes[hex_start..end].iter().all(|byte| is_id_hex(*byte))
            && (end == bytes.len() || !is_token_byte(bytes[end]))
        {
            let id = &text[i..end];
            if seen.insert(id.to_owned()) {
                out.push(id.to_owned());
            }
            i = end;
        } else {
            i += 1;
        }
    }
}

/// Distinct candidate ids in first-appearance order across the given texts.
fn candidate_ids(texts: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for &text in texts {
        scan_into(text, &mut out, &mut seen);
    }
    out
}

fn missing_line(store: &AlfonsoCoreStore, ids: &[String]) -> Option<String> {
    if ids.is_empty() {
        return None;
    }
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    // A failed store read says nothing about the ids, so the reply stays as is.
    let found = store.existing_work_ids(&refs).ok()?;
    let missing: Vec<&str> = ids
        .iter()
        .map(String::as_str)
        .filter(|id| !found.contains(*id))
        .take(MAX_NAMED)
        .collect();
    match missing.as_slice() {
        [] => None,
        [one] => Some(format!(
            "This computer has no {one}. If you wrote it from memory, look it up and correct it."
        )),
        several => Some(format!(
            "This computer has no {}. If you wrote them from memory, look them up and correct them.",
            several.join(", ")
        )),
    }
}

fn push_line(text: &mut String, line: &str) {
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    text.push_str(line);
}

fn append_notice_for_texts(store: &AlfonsoCoreStore, texts: &[&str], target: &mut String) {
    let candidates = candidate_ids(texts);
    if let Some(line) = missing_line(store, &candidates) {
        push_line(target, &line);
    }
}

pub(crate) fn append_peer_send_notice(store: &AlfonsoCoreStore, args: &Value, text: &mut String) {
    if text.starts_with("Error:") {
        return;
    }
    if let Some(message) = args.get("message").and_then(Value::as_str) {
        append_notice_for_texts(store, &[message], text);
    }
}

pub(crate) fn append_room_post_notice(
    store: &AlfonsoCoreStore,
    tool: &str,
    args: &Value,
    is_external: bool,
    reply: &mut ProgramReply,
) {
    if tool != "room"
        || args.get("action").and_then(Value::as_str) != Some("post")
        || reply.error_code().is_some()
        || (!is_external && reply.text.starts_with("Not applied:"))
    {
        return;
    }
    if let Some(body) = args.get("text").and_then(Value::as_str) {
        append_notice_for_texts(store, &[body], &mut reply.text);
    }
}

fn push_field<'a>(value: &'a Value, key: &str, out: &mut Vec<&'a str>) {
    if let Some(text) = value.get(key).and_then(Value::as_str) {
        out.push(text);
    }
}

fn ask_texts<'a>(args: &'a Value) -> Vec<&'a str> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("create");
    if action == "append" {
        return args
            .get("text")
            .and_then(Value::as_str)
            .into_iter()
            .collect();
    }
    let mut out = Vec::new();
    for key in [
        "question",
        "context",
        "why_it_matters",
        "scope",
        "default_decision",
        "recommended",
        "title",
    ] {
        push_field(args, key, &mut out);
    }
    if let Some(options) = args.get("options").and_then(Value::as_array) {
        for option in options {
            if let Some(text) = option.as_str() {
                out.push(text);
            }
        }
    }
    if let Some(questions) = args.get("questions").and_then(Value::as_array) {
        for question in questions {
            for key in ["title", "subtitle", "unit"] {
                push_field(question, key, &mut out);
            }
            if let Some(options) = question.get("options").and_then(Value::as_array) {
                for option in options {
                    if let Some(text) = option.as_str() {
                        out.push(text);
                    } else {
                        push_field(option, "label", &mut out);
                        push_field(option, "detail", &mut out);
                    }
                }
            }
        }
    }
    out
}

pub(crate) fn append_ask_notice(store: &AlfonsoCoreStore, args: &Value, text: &mut String) {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("create");
    if !matches!(action, "create" | "update" | "append") || text.starts_with("Error:") {
        return;
    }
    let texts = ask_texts(args);
    append_notice_for_texts(store, &texts, text);
}

pub(crate) async fn say_tool_call(
    state: &CoreState,
    route: &RouteContext,
    arguments: Value,
    call_key: &str,
    runner: Option<&str>,
    display: Option<cortexkit_role_tool_display::DisplayWrite>,
) -> HandlerOutcome {
    let project = route.caller_project_from_stamp_or_unstamped_route();
    let caller = prefrontal_core_module::say::Caller {
        scope: route.scope.as_ref(),
        call_key,
        session: &route.session,
        harness: &route.harness,
        runner,
        project_id: project.project_id,
        folder: project.folder,
        display,
    };
    let reply = state
        .manager
        .say_call(
            caller,
            arguments.clone(),
            now_ms() as i64,
            &state.manager.core_display_port(),
        )
        .await;
    json_response(say_reply(state.store.as_ref(), &arguments, reply))
}

pub(crate) fn say_reply(store: &AlfonsoCoreStore, args: &Value, mut reply: Value) -> Value {
    if reply.get("isError").and_then(Value::as_bool) != Some(false) {
        return reply;
    }
    let Some(body) = args.get("text").and_then(Value::as_str) else {
        return reply;
    };
    let line = missing_line(store, &candidate_ids(&[body]));
    if let Some(line) = line {
        if let Some(content) = reply.get_mut("content").and_then(Value::as_array_mut) {
            let slot = content.iter_mut().rev().find_map(|part| match part {
                Value::Object(map) if map.get("type").and_then(Value::as_str) == Some("text") => {
                    map.get_mut("text")
                }
                _ => None,
            });
            if let Some(text_slot) = slot {
                if let Some(existing) = text_slot.as_str().map(str::to_owned) {
                    let mut next = existing;
                    push_line(&mut next, &line);
                    *text_slot = Value::String(next);
                }
            }
        }
    }
    reply
}

#[cfg(test)]
#[path = "work_id_notice_tests.rs"]
mod tests;
