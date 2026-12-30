//! The compact worker transcript: one line per assistant, injected, or tool-call part.

use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::Deserializer;
use serde_json::{json, Value};

pub struct Transcript {
    pub running_tool: Option<Value>,
    entries: Vec<Entry>,
    notice: Option<String>,
    matches_omitted: Option<usize>,
}

struct Entry {
    index: i64,
    label: char,
    role: &'static str,
    summary: String,
}

impl Entry {
    fn new(index: i64, label: char, summary: String) -> Self {
        let role = match label {
            'A' => "assistant",
            'N' => "notice",
            'T' => "tool",
            'U' => "user",
            _ => unreachable!(),
        };
        Self {
            index,
            label,
            role,
            summary,
        }
    }
}

impl Transcript {
    /// Keep the same complete message groups in the text and JSON, accounting
    /// for separators and for JSON escaping independently.
    pub(super) fn listing(
        &self,
        text_budget: usize,
        mut json_budget: usize,
    ) -> (String, Vec<Value>, usize) {
        let mut text = String::new();
        let mut rows = Vec::new();
        let mut groups = self
            .entries
            .chunk_by(|left, right| left.index == right.index);
        let mut omitted = self.matches_omitted.unwrap_or(0);
        for group in groups.by_ref() {
            let mut lines = String::new();
            let mut entries = Vec::new();
            let mut json_bytes = 0usize;
            for entry in group {
                use std::fmt::Write as _;
                let _ = writeln!(
                    lines,
                    "[{}] {}: {}",
                    entry.index, entry.label, entry.summary
                );
                let value = json!({"index":entry.index,"role":entry.role,"summary":entry.summary});
                json_bytes += value.to_string().len() + 1;
                entries.push(value);
            }
            if text.len() + lines.len() > text_budget || json_bytes > json_budget {
                omitted += 1 + groups.count();
                break;
            }
            text.push_str(&lines);
            rows.extend(entries);
            json_budget -= json_bytes;
        }
        if let Some(notice) = &self.notice {
            text.push_str(notice);
        } else if omitted > 0 && self.matches_omitted.is_some() {
            text.push_str(&format!(
                "{omitted} more matching messages are not shown. Narrow transcript_filter to see them."
            ));
        } else if omitted > 0 {
            text.push_str(&format!(
                "{omitted} more messages are not shown: the reply is full. Lower transcript, or read one with transcript_message."
            ));
        } else if self.matches_omitted.is_some() && self.entries.is_empty() {
            text.push_str("No message in the transcript contains that text.");
        }
        if text.ends_with('\n') {
            text.pop();
        }
        (text, rows, omitted)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn text(&self) -> String {
        self.listing(usize::MAX, usize::MAX).0
    }
}

pub(super) fn unavailable(reason: &str) -> Transcript {
    Transcript {
        running_tool: None,
        entries: Vec::new(),
        notice: Some(format!("transcript unavailable: {reason}")),
        matches_omitted: None,
    }
}

// Unlike work-header ages, transcript durations retain seconds below an hour.
pub fn compact_duration(ms: i64) -> String {
    let seconds = ms.max(0) / 1_000;
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3_600 {
        let remainder = seconds % 60;
        format!(
            "{}m{}",
            seconds / 60,
            if remainder > 0 {
                format!(" {remainder}s")
            } else {
                String::new()
            }
        )
    } else {
        let remainder = seconds % 3_600 / 60;
        format!(
            "{}h{}",
            seconds / 3_600,
            if remainder > 0 {
                format!(" {remainder}m")
            } else {
                String::new()
            }
        )
    }
}

pub(super) fn cut(text: &str, limit: usize) -> String {
    super::utf16_prefix_at_scalar_boundary(text, limit).to_string()
}

/// Keep JSON property order for the fallback argument, as Object.values did in
/// the harness. A Value object sorts keys and would choose a different argument.
struct Arguments;
impl<'de> Visitor<'de> for Arguments {
    type Value = Vec<(String, Value)>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("a tool argument object or array")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut entries = Vec::new();
        while let Some(entry) = map.next_entry()? {
            entries.push(entry);
        }
        Ok(entries)
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut sequence: S) -> Result<Self::Value, S::Error> {
        let mut entries = Vec::new();
        while let Some(value) = sequence.next_element()? {
            entries.push((entries.len().to_string(), value));
        }
        Ok(entries)
    }
}

pub fn key_argument(part: &Value) -> Option<String> {
    argument(part, true)
}

fn ask_input(part: &Value) -> Option<Value> {
    if part.get("tool").and_then(Value::as_str) != Some("ask") {
        return None;
    }
    let input = part.get("arguments")?;
    let input = if let Some(raw) = input.as_str() {
        serde_json::from_str(raw).ok()?
    } else {
        input.clone()
    };
    input.get("question").and_then(Value::as_str)?;
    Some(input)
}

fn ask_argument(input: &Value, compact: bool) -> String {
    let question = input["question"].as_str().unwrap_or("");
    let question = if compact {
        question.split_whitespace().collect::<Vec<_>>().join(" ")
    } else {
        question.to_string()
    };
    let mut text = format!("question: {question}");
    if let Some(options) = input.get("options").and_then(Value::as_array) {
        text.push_str("; options: ");
        text.push_str(
            &options
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        );
    }
    text
}

fn argument(part: &Value, compact: bool) -> Option<String> {
    if let Some(input) = ask_input(part) {
        let text = ask_argument(&input, compact);
        return Some(if compact { cut(&text, 300) } else { text });
    }
    let raw = part.get("arguments")?.as_str()?;
    let mut deserializer = serde_json::Deserializer::from_str(raw);
    let args = deserializer.deserialize_any(Arguments).ok()?;
    deserializer.end().ok()?;
    for key in ["path", "filePath", "pattern", "command", "query"] {
        if let Some(text) = args
            .iter()
            .find(|(name, _)| name == key)
            .and_then(|(_, value)| value.as_str())
            .filter(|text| !text.trim().is_empty())
        {
            return Some(if key == "command" && compact {
                cut(text, 60)
            } else {
                text.to_string()
            });
        }
    }
    args.iter()
        .filter_map(|(_, value)| value.as_str())
        .find(|text| !text.trim().is_empty())
        .map(str::to_string)
}

pub(super) fn full_read_call(id: &str, index: i64) -> String {
    format!(
        "work(action=\"show\", id={}, transcript_message={index})",
        json!(id)
    )
}

fn truncated_marker(id: &str, index: i64) -> String {
    format!("… [truncated; full text: {}]", full_read_call(id, index))
}

struct Call<'a> {
    part: &'a Value,
    message: &'a Value,
    result: Option<&'a Value>,
    result_message: Option<&'a Value>,
}

impl Call<'_> {
    fn running(&self) -> bool {
        match self.part.get("status") {
            Some(status) => matches!(status.as_str(), Some("pending" | "running" | "held")),
            None => {
                self.part.get("outputBytes").is_none()
                    && self.part.get("isError").and_then(Value::as_bool) != Some(true)
                    && self.result.is_none()
            }
        }
    }
}

fn call_key(part: &Value) -> Option<&str> {
    part.get("call_key")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
}

fn parts(message: &Value) -> &[Value] {
    message
        .get("parts")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

pub fn ordinal(message: &Value) -> i64 {
    message.get("ordinal").and_then(Value::as_i64).unwrap_or(0)
}

fn body(part: &Value) -> String {
    super::js_string(Some(
        part.get("text")
            .or_else(|| part.get("content"))
            .filter(|value| !value.is_null())
            .unwrap_or(&Value::String(String::new())),
    ))
}

#[cfg(any(test, feature = "test-support"))]
pub fn render(page: &Value, now_ms: i64) -> Transcript {
    render_for_item(page, now_ms, "?")
}

pub fn render_for_item(page: &Value, now_ms: i64, id: &str) -> Transcript {
    if page
        .get("error")
        .is_some_and(|error| !error.is_null() && error != &json!(false))
        || page.get("ok").and_then(Value::as_bool) == Some(false)
    {
        let error = page.get("error").filter(|error| !error.is_null());
        let reason = if let Some(object) = error.filter(|error| error.is_object()) {
            super::js_string(object.get("message").or_else(|| object.get("code")))
        } else {
            super::js_string(
                error
                    .or_else(|| page.get("code"))
                    .or(Some(&json!("page error"))),
            )
        };
        return unavailable(&reason);
    }
    if let Some(reason) = page
        .get("emptyReason")
        .and_then(Value::as_str)
        .filter(|reason| !reason.is_empty())
    {
        return unavailable(reason);
    }
    let mut messages = page
        .get("messages")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    messages.sort_by_key(|message| ordinal(message));
    let matches_omitted = page["matchesOmitted"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok());
    let Some(newest) = messages.last().copied() else {
        if matches_omitted.is_some() {
            return Transcript {
                running_tool: None,
                entries: Vec::new(),
                notice: None,
                matches_omitted,
            };
        }
        return unavailable("no messages");
    };
    let mut calls: Vec<Call<'_>> = Vec::new();
    let mut unmatched: Vec<usize> = Vec::new();
    for message in &messages {
        for part in parts(message) {
            if part.get("type").and_then(Value::as_str) != Some("tool") {
                continue;
            }
            if part.get("tool").and_then(Value::as_str).is_some() {
                unmatched.push(calls.len());
                calls.push(Call {
                    part,
                    message,
                    result: None,
                    result_message: None,
                });
            } else {
                // A keyed result must never consume another keyed call. Legacy parts
                // without an identity still pair with the earliest unanswered call.
                let slot = match call_key(part) {
                    Some(key) => unmatched
                        .iter()
                        .position(|&index| call_key(calls[index].part) == Some(key))
                        .or_else(|| {
                            unmatched
                                .iter()
                                .position(|&index| call_key(calls[index].part).is_none())
                        }),
                    None => (!unmatched.is_empty()).then_some(0),
                };
                if let Some(slot) = slot {
                    let call = &mut calls[unmatched.remove(slot)];
                    call.result = Some(part);
                    call.result_message = Some(message);
                }
            }
        }
    }
    let running_tool = calls
        .iter()
        .rev()
        .find(|call| std::ptr::eq(call.message, newest))
        .filter(|call| {
            call.running()
                && (matches_omitted.is_none() || page["newestOrdinal"] == ordinal(newest))
        })
        .map(|call| {
            let mut tool = json!({"name": call.part["tool"]});
            if let Some(at) = newest.get("createdAtMs") {
                tool["startedAtMs"] = at.clone();
            }
            if let Some(argument) = key_argument(call.part) {
                tool["keyArgument"] = json!(argument);
            }
            tool
        });
    let mut entries = Vec::new();
    if matches_omitted.is_some() {
        messages.reverse();
    }
    for message in messages {
        // Stored ordinals keep copied read calls valid when the worker appends messages.
        let index = ordinal(message);
        if let Some(bytes) = message["matchingToolResultBytes"].as_u64() {
            entries.push(Entry::new(
                index,
                'T',
                format!("{bytes} bytes{}", truncated_marker(id, index)),
            ));
        }
        for part in parts(message) {
            if part["host"] == true || part["host_code"].is_string() {
                continue;
            }
            match part.get("type").and_then(Value::as_str) {
                Some("injected") => entries.push(Entry::new(index, 'N', body(part))),
                Some("text")
                    if message["role"] == "assistant"
                        || (matches_omitted.is_some() && message["role"] == "user") =>
                {
                    let text = body(part);
                    let text = if text.encode_utf16().count() > 300 {
                        cut(&text, 300) + &truncated_marker(id, index)
                    } else {
                        text
                    };
                    let label = if message["role"] == "assistant" {
                        'A'
                    } else {
                        'U'
                    };
                    entries.push(Entry::new(index, label, text));
                }
                Some("tool") => {
                    let Some(call) = calls.iter().find(|call| std::ptr::eq(call.part, part)) else {
                        continue;
                    };
                    let failed = part.get("isError").and_then(Value::as_bool) == Some(true)
                        || call
                            .result
                            .and_then(|result| result.get("isError"))
                            .and_then(Value::as_bool)
                            == Some(true);
                    let bytes = call
                        .result
                        .and_then(|result| result.get("byteCount"))
                        .filter(|value| !value.is_null())
                        .or_else(|| part.get("outputBytes"));
                    let omitted = argument(part, false) != key_argument(part)
                        || (matches_omitted.is_some() && part["argumentsTruncated"] == true);
                    let mut error_index = None;
                    let outcome = if failed {
                        let error = part
                            .get("error")
                            .filter(|value| !value.is_null())
                            .or_else(|| {
                                call.result
                                    .and_then(|result| result.get("content"))
                                    .filter(|value| !value.is_null())
                            })
                            .or_else(|| part.get("content").filter(|value| !value.is_null()));
                        let error = error.map_or_else(
                            || "unknown error".into(),
                            |value| super::js_string(Some(value)),
                        );
                        if error.contains('\n') {
                            error_index = Some(
                                if part.get("error").filter(|value| !value.is_null()).is_some() {
                                    index
                                } else {
                                    call.result_message.map(ordinal).unwrap_or(index)
                                },
                            );
                        }
                        format!(
                            "error: {}",
                            error
                                .split('\n')
                                .next()
                                .unwrap_or("")
                                .trim_end_matches('\r')
                        )
                    } else if call.running() {
                        let started = message
                            .get("createdAtMs")
                            .and_then(Value::as_i64)
                            .unwrap_or(now_ms);
                        format!(
                            "running {}",
                            compact_duration(now_ms.saturating_sub(started))
                        )
                    } else if let Some(bytes) = bytes.filter(|bytes| bytes.is_number()) {
                        format!("{} bytes", super::js_string(Some(bytes)))
                    } else {
                        "no output".into()
                    };
                    let argument = key_argument(part)
                        .map_or_else(String::new, |argument| format!(" {argument}"));
                    let mut marker = if omitted {
                        truncated_marker(id, index)
                    } else {
                        String::new()
                    };
                    if let Some(error_index) = error_index {
                        // Tool output may be stored separately from its call. Link to the
                        // output's index so a clipped error opens the error, not only the input.
                        if !omitted || error_index != index {
                            marker.push_str(&truncated_marker(id, error_index));
                        }
                    }
                    entries.push(Entry::new(
                        index,
                        'T',
                        format!(
                            "{}{argument} → {outcome}{marker}",
                            part["tool"].as_str().unwrap_or(""),
                        ),
                    ));
                }
                _ => {}
            }
        }
    }
    Transcript {
        running_tool,
        entries,
        notice: None,
        matches_omitted,
    }
}

pub const MESSAGE_PAGE_CHARS: usize = 48_000;

/// One page of a stored message. `above` is what the reply shows before it: both together
/// have to fit one tool reply, or the caller gets a refusal instead of the page.
pub fn render_message(
    page: &Value,
    id: &str,
    index: i64,
    offset: usize,
    above: &str,
) -> Result<String, super::RenderError> {
    let unavailable = page.get("fullContentUnavailable").and_then(Value::as_str);
    if unavailable.is_some()
        && !page["messages"]
            .as_array()
            .is_some_and(|messages| messages.iter().any(|message| ordinal(message) == index))
    {
        return Ok(format!(
            "full content unavailable: {}; no retained summary for message [{index}]",
            unavailable.unwrap()
        ));
    }
    if page
        .get("error")
        .is_some_and(|error| !error.is_null() && error != &json!(false))
        || page.get("ok").and_then(Value::as_bool) == Some(false)
        || page
            .get("emptyReason")
            .and_then(Value::as_str)
            .is_some_and(|reason| !reason.is_empty())
    {
        return Ok(render_for_item(page, 0, id)
            .listing(usize::MAX, usize::MAX)
            .0);
    }
    let message = page
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| messages.iter().find(|message| ordinal(message) == index))
        .ok_or_else(|| super::RenderError {
            code: "transcript_message_out_of_range",
            message: format!(
                "transcript_message_out_of_range: no transcript message [{index}] for {id}"
            ),
        })?;
    let content = parts(message)
        .iter()
        .filter_map(|part| {
            if part["host"] == true || part["host_code"].is_string() {
                return part["host_code"]
                    .as_str()
                    .is_some_and(|code| {
                        message["host_frame"]["code"] == code
                            || message["host_frames"].as_array().is_some_and(|frames| {
                                frames.iter().any(|frame| frame["code"] == code)
                            })
                    })
                    .then(|| format!("[added by the host, not the person]\n{}", body(part)));
            }
            match part.get("type").and_then(Value::as_str) {
                Some("text" | "injected")
                    if message["personPartsOnly"] == true && !part["messageId"].is_string() =>
                {
                    // In a message whose person parts were checked against the
                    // runner's host-frame facts, a text part with no message id
                    // failed that check. It may still hold the person's words, so it
                    // stays visible, under a label that keeps it apart from them.
                    Some(format!(
                        "[unverified: may include text the host added; not quoted as the person's words]\n{}",
                        body(part)
                    ))
                }
                Some("text" | "injected") => Some(body(part)),
                Some("tool") => {
                    let mut text = match part.get("tool").and_then(Value::as_str) {
                        Some(tool) => format!(
                            "T: {tool}\ninput: {}",
                            part.get("arguments").map_or_else(String::new, |input| {
                                input
                                    .as_str()
                                    .map(str::to_string)
                                    .unwrap_or_else(|| input.to_string())
                            })
                        ),
                        None => "T: result".to_string(),
                    };
                    if let Some(output) = part.get("content").or_else(|| part.get("error")) {
                        text.push_str("\noutput: ");
                        text.push_str(
                            &output
                                .as_str()
                                .map(str::to_string)
                                .unwrap_or_else(|| output.to_string()),
                        );
                    }
                    Some(text)
                }
                _ => None,
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    // Scalar-value offsets never split a Unicode character or replace part of a surrogate pair.
    let total = content.chars().count();
    if offset > total {
        return Err(super::RenderError::invalid(format!(
            "offset {offset} exceeds message length {total}"
        )));
    }
    let end = offset.saturating_add(MESSAGE_PAGE_CHARS).min(total);
    let mut losses = Vec::new();
    for part in parts(message) {
        if part["argumentsTruncated"].as_bool() == Some(true) {
            losses.push(format!(
                "input truncated at {} chars",
                part["arguments"]
                    .as_str()
                    .unwrap_or_default()
                    .chars()
                    .count()
            ));
        }
        if part.get("content").is_none() {
            if let Some(bytes) = part["outputBytes"].as_u64() {
                losses.push(format!("output {bytes} bytes not retained"));
            }
        }
        if part["truncated"].as_bool() == Some(true) {
            losses.push("output truncated".into());
        }
    }
    let prefix = if unavailable.is_some() || !losses.is_empty() {
        format!(
            "full content unavailable: {}; showing the summary{}\n",
            unavailable.unwrap_or("source returned compact tool data"),
            if losses.is_empty() {
                String::new()
            } else {
                format!(" ({})", losses.join(", "))
            }
        )
    } else {
        String::new()
    };
    use crate::tool_result_pages as pages;
    // The line break between the two counts as well.
    let budget = (
        pages::MAX_MODEL_VISIBLE_BYTES.saturating_sub(above.len() + 1),
        pages::MAX_MODEL_VISIBLE_LINES.saturating_sub(pages::text_lines(above)),
    );
    pages::fit_indexed_page(offset, end, budget, |end| {
        let chunk = content.chars().skip(offset).take(end - offset).collect::<String>();
        let mut text = format!(
            "{prefix}[{index}] {} · characters {offset}-{end} of {total}\n{chunk}",
            message["role"].as_str().unwrap_or("message")
        );
        if end < total {
            text.push_str(&format!("\ncontinue with transcript_message={index}, offset={end}: work(action=\"show\", id={}, transcript_message={index}, offset={end})", json!(id)));
        }
        text
    }).ok_or_else(|| super::RenderError::invalid("This message is too large to show in a work show page."))
}
