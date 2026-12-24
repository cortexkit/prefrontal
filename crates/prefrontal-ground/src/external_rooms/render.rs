//! Rendering of Chat Bots' `chat.*` replies for the room and peer tools.
//! Every quoted platform value goes through [`super::sanitize_line`] or
//! [`super::sanitize_text`], and every rendered block through
//! [`super::neutralize`], because it comes from outside the fleet.

use super::{neutralize, sanitize_line, sanitize_text, text, CallFailure};
use serde_json::{json, Value};

pub use crate::clock::iso;

fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

fn clean(value: &Value, key: &str) -> String {
    sanitize_line(string(value, key).unwrap_or_default())
}

/// Text for a refused or failed call.
pub fn failure(failure: &CallFailure) -> String {
    neutralize(&match failure {
        CallFailure::Refused { code, message } => {
            text::refused(&sanitize_line(code), &sanitize_line(message))
        }
        CallFailure::Unreachable(cause) => text::unreachable(&sanitize_line(cause)),
    })
}

/// The external rooms section `room list` adds after the fleet rooms: one
/// line per room and per bot whose rooms couldn't be listed, or why none
/// could be. An agent with no external rooms gets no section.
pub fn rooms_section(reply: &Result<Value, CallFailure>) -> Option<String> {
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => {
            let cause = match error {
                CallFailure::Refused { code, .. } => sanitize_line(code),
                CallFailure::Unreachable(cause) => sanitize_line(cause),
            };
            return Some(neutralize(&text::list_unavailable(&cause)));
        }
    };
    if let Some(when) = reply.get("retry_at_ms").and_then(Value::as_i64) {
        return Some(neutralize(&text::list_retry_at(&iso(when))));
    }
    let rooms = reply.get("rooms").and_then(Value::as_array);
    let incomplete = reply.get("incomplete").and_then(Value::as_array);
    if rooms.is_none() && incomplete.is_none() {
        return Some(neutralize(&text::list_unavailable("unreadable reply")));
    }
    let mut lines = Vec::new();
    for room in rooms.into_iter().flatten() {
        let can_read = room
            .get("can_read")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let missing = string(room, "missing_permission").map(sanitize_line);
        lines.push(text::list_row(
            &clean(room, "platform"),
            &clean(room, "title"),
            &clean(room, "room"),
            can_read,
            missing.as_deref(),
        ));
    }
    for entry in incomplete.into_iter().flatten() {
        lines.push(text::list_incomplete(
            &clean(entry, "platform"),
            &clean(entry, "reason"),
        ));
    }
    if lines.is_empty() {
        return None;
    }
    lines.insert(0, text::list_heading());
    Some(neutralize(&lines.join("\n")))
}

/// What one `chat.room.read` reply says.
pub enum Read<'a> {
    /// Messages, newest first, and the cursor for the next older page.
    Page {
        messages: &'a [Value],
        next_before: Option<&'a str>,
    },
    RetryAt(i64),
    /// The platform has no history API.
    HistoryUnavailable,
    Unavailable {
        reason: &'a str,
        missing_permission: Option<&'a str>,
    },
}

pub fn read(reply: &Value) -> Option<Read<'_>> {
    if let Some(when) = reply.get("retry_at_ms").and_then(Value::as_i64) {
        return Some(Read::RetryAt(when));
    }
    if let Some(unavailable) = reply.get("unavailable") {
        let reason = string(unavailable, "reason").unwrap_or("unavailable");
        return Some(if reason == "history_unavailable" {
            Read::HistoryUnavailable
        } else {
            Read::Unavailable {
                reason,
                missing_permission: string(unavailable, "missing_permission"),
            }
        });
    }
    Some(Read::Page {
        messages: reply.get("messages")?.as_array()?,
        next_before: string(reply, "next_before"),
    })
}

fn author(message: &Value) -> String {
    let Some(author) = message.get("author") else {
        return text::author_unknown();
    };
    if let Some(account) = string(author, "account") {
        return text::author_linked(&sanitize_line(account));
    }
    let name = clean(author, "name");
    if author.get("self").and_then(Value::as_bool) == Some(true) {
        text::author_self(&name)
    } else {
        text::author_external(&name)
    }
}

fn message_created_at(message: &Value) -> i64 {
    message
        .get("sent_at_ms")
        .and_then(Value::as_i64)
        .unwrap_or(0)
}

fn message_body(message: &Value) -> String {
    sanitize_text(string(message, "text").unwrap_or_default())
}

fn message_line(message: &Value) -> String {
    let mut flags = Vec::new();
    let deleted = message.get("deleted").and_then(Value::as_bool) == Some(true);
    if deleted {
        flags.push(text::flag_deleted());
    }
    if message.get("edited").and_then(Value::as_bool) == Some(true) {
        flags.push(text::flag_edited());
    }
    if let Some(replies) = message
        .pointer("/thread/replies")
        .and_then(Value::as_u64)
        .filter(|replies| *replies > 0)
    {
        flags.push(text::flag_thread(replies));
    }
    text::read_message(
        &clean(message, "message"),
        &iso(message_created_at(message)),
        &author(message),
        &flags,
        &message_body(message),
    )
}

/// An external room read for `room_wait`: oldest first within the page,
/// with the call for the next older page.
pub fn room_read(room: &str, reply: &Result<Value, CallFailure>) -> String {
    let room_label = sanitize_line(room);
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => return failure(error),
    };
    let body = match read(reply) {
        None => text::unreachable("unreadable reply"),
        Some(Read::RetryAt(when)) => text::read_retry_at(&room_label, &iso(when)),
        Some(Read::HistoryUnavailable) => text::read_history_unavailable(&room_label),
        Some(Read::Unavailable {
            reason,
            missing_permission,
        }) => text::read_unavailable(
            &room_label,
            &sanitize_line(reason),
            missing_permission.map(sanitize_line).as_deref(),
        ),
        Some(Read::Page {
            messages,
            next_before,
        }) => {
            let mut lines = vec![text::read_heading(&room_label)];
            if messages.is_empty() {
                lines.push(text::read_empty());
            }
            lines.extend(messages.iter().rev().map(message_line));
            lines.push(match next_before {
                Some(cursor) => text::read_next(&format!(
                    "room_wait(room_id=\"{room_label}\", before=\"{}\")",
                    sanitize_line(cursor)
                )),
                None => text::read_end(),
            });
            lines.join("\n")
        }
    };
    neutralize(&body)
}

/// A `chat.room.post` outcome.
pub fn post(room: &str, reply: &Result<Value, CallFailure>) -> String {
    match reply {
        Ok(reply) => neutralize(&text::posted(
            &sanitize_line(room),
            &clean(reply, "message"),
        )),
        Err(error) => failure(error),
    }
}

/// A live conversation read of an external direct-message room, oldest
/// first. `next` renders the call for the next older page from its cursor.
pub fn conversation_live(
    room: &str,
    messages: &[Value],
    next_before: Option<&str>,
    next: impl Fn(&str) -> String,
) -> String {
    let mut lines = vec![text::conversation_heading_external(&sanitize_line(room))];
    if messages.is_empty() {
        lines.push(text::conversation_empty());
    }
    lines.extend(messages.iter().rev().map(message_line));
    lines.push(match next_before {
        Some(cursor) => text::read_next(&next(&sanitize_line(cursor))),
        None => text::read_end(),
    });
    neutralize(&lines.join("\n"))
}

fn conversation_row(id: String, created_at: i64, from_name: String, body: String) -> Value {
    json!({
        "id": neutralize(&id),
        "createdAt": created_at,
        "fromName": neutralize(&from_name),
        "body": neutralize(&body),
    })
}

/// Project the visible fields of a live page in the same oldest-first order
/// as the rendered conversation, without carrying provider objects through.
pub fn conversation_live_rows(messages: &[Value]) -> Vec<Value> {
    messages
        .iter()
        .rev()
        .map(|message| {
            conversation_row(
                clean(message, "message"),
                message_created_at(message),
                author(message),
                message_body(message),
            )
        })
        .collect()
}

/// One message of a conversation read from stored rows.
pub struct HeldLine<'a> {
    pub id: &'a str,
    pub sent_at_ms: i64,
    /// `None` for this agent's own message.
    pub from: Option<&'a str>,
    pub text: &'a str,
}

impl HeldLine<'_> {
    fn display_name(&self) -> String {
        self.from.map_or_else(text::conversation_you, sanitize_line)
    }
}

/// Project the visible fields of a stored page in its rendered order.
pub fn conversation_held_rows(lines: &[HeldLine<'_>]) -> Vec<Value> {
    lines
        .iter()
        .map(|line| {
            conversation_row(
                sanitize_line(line.id),
                line.sent_at_ms,
                line.display_name(),
                sanitize_text(line.text),
            )
        })
        .collect()
}

/// A conversation read from stored rows (between two agents, or the
/// held wakes and replies of an external DM): oldest first, with the
/// call for the next older page when there is one.
pub fn conversation_held(
    heading: String,
    lines: &[HeldLine<'_>],
    offset: i64,
    total: i64,
    next: Option<String>,
) -> String {
    let mut out = vec![heading];
    if lines.is_empty() {
        out.push(text::conversation_empty());
    } else {
        out.extend(lines.iter().map(|line| {
            text::conversation_line(
                &sanitize_line(line.id),
                &iso(line.sent_at_ms),
                &line.display_name(),
                &sanitize_text(line.text),
            )
        }));
        // Offsets count back from the newest message.
        let newest = total - offset;
        let oldest = newest - lines.len() as i64 + 1;
        out.push(text::conversation_page(
            oldest,
            newest,
            total,
            next.as_deref(),
        ));
    }
    neutralize(&out.join("\n"))
}
