use prefrontal_core::manager::canonical::{CanonicalMessage, MessageOrder};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

use super::{
    host_frame::VerifiedHostFrames, runner_host_page_part, wire_content_to_page_part_at,
    CanonicalPart, LlmRunnerReadEnvelope, LlmRunnerReadPage, LlmRunnerReadPageMessage,
    ReadHostFrame, ToolCallState,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum LlmRunnerReadPagePart {
    Canonical(CanonicalPart),
    Host {
        kind: String,
        text: String,
        host_code: Option<String>,
    },
    Injected {
        text: String,
    },
    File {
        part_index: usize,
        raw: Value,
    },
    Unknown {
        raw_kind: String,
        raw: Value,
    },
    ToolNotExecuted {
        name: String,
        reason: Option<String>,
    },
}

impl LlmRunnerReadPagePart {
    /// The bytes of the texts and JSON strings in this part, apart from names and ids.
    pub(super) fn payload_bytes(&self) -> usize {
        match self {
            Self::Canonical(CanonicalPart::Text { text } | CanonicalPart::Reasoning { text })
            | Self::Host { text, .. }
            | Self::Injected { text } => text.len(),
            Self::Canonical(
                CanonicalPart::ToolCall { input: value, .. }
                | CanonicalPart::ToolResult { content: value, .. },
            )
            | Self::File { raw: value, .. }
            | Self::Unknown { raw: value, .. } => string_bytes(value),
            Self::Canonical(CanonicalPart::TurnEnd { .. }) | Self::ToolNotExecuted { .. } => 0,
        }
    }

    /// Empty what [`Self::payload_bytes`] counts. The kind of the part, its ids,
    /// states and times stay.
    pub(super) fn drop_payload(&mut self) {
        match self {
            Self::Canonical(CanonicalPart::Text { text } | CanonicalPart::Reasoning { text })
            | Self::Host { text, .. }
            | Self::Injected { text } => *text = String::new(),
            Self::Canonical(
                CanonicalPart::ToolCall { input: value, .. }
                | CanonicalPart::ToolResult { content: value, .. },
            )
            | Self::File { raw: value, .. }
            | Self::Unknown { raw: value, .. } => *value = Value::Null,
            Self::Canonical(CanonicalPart::TurnEnd { .. }) | Self::ToolNotExecuted { .. } => {}
        }
    }

    pub(super) fn into_canonical(self) -> Option<CanonicalPart> {
        match self {
            Self::Canonical(part) => Some(part),
            Self::Injected { text } => Some(CanonicalPart::Text { text }),
            Self::Host { .. }
            | Self::File { .. }
            | Self::Unknown { .. }
            | Self::ToolNotExecuted { .. } => None,
        }
    }
}

fn string_bytes(value: &Value) -> usize {
    match value {
        Value::String(text) => text.len(),
        Value::Array(values) => values.iter().map(string_bytes).sum(),
        Value::Object(fields) => fields.values().map(string_bytes).sum(),
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
    }
}

#[derive(Debug, Deserialize)]
pub struct LlmRunnerReadToolTime {
    tool_call_id: String,
    started_at: Option<i64>,
    unanswered: Option<String>,
    reason: Option<String>,
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct LlmRunnerReadToolCall {
    tool_call_id: String,
    indeterminate: Option<bool>,
}

pub(super) fn not_executed_tool_view(name: &str, reason: Option<&str>) -> Value {
    let mut view = json!({"type": "tool", "tool": name, "outcome": "not_executed"});
    if let Some(reason) = reason {
        view["reason"] = json!(reason);
    }
    view
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LlmRunnerWireMessage {
    pub role: String,
    #[serde(default, deserialize_with = "deserialize_content")]
    pub content: Vec<Value>,
    #[serde(default)]
    pub origin: Option<Value>,
    #[serde(
        default,
        alias = "createdAtMs",
        alias = "created_at",
        alias = "createdAt",
        alias = "timestampMs",
        alias = "timestamp_ms"
    )]
    pub created_at_ms: Option<i64>,
    #[serde(default, alias = "completedAtMs", alias = "completed_at")]
    pub completed_at_ms: Option<i64>,
}

fn deserialize_content<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Value>, D::Error> {
    match Value::deserialize(deserializer)? {
        // The runner assigns key "0" to string content, so a host_parts entry
        // with that key can identify the text as coming from the host.
        Value::String(text) => Ok(vec![json!({"type": "text", "part": "0", "text": text})]),
        Value::Array(parts) => Ok(parts),
        _ => Err(serde::de::Error::custom("expected a string or an array")),
    }
}

pub(super) fn contract_body(body: Value, role: Option<String>) -> LlmRunnerWireMessage {
    if let Some(message) = gemini_step_message(&body) {
        return message;
    }
    // Native rows don't deserialize as inline role/content messages. Project
    // explicit text and tools, leaving reasoning and unknown parts uninterpreted.
    let role = role.unwrap_or_default();
    let content = if body.get("role").is_none() {
        native_parts(&body, &role)
    } else {
        Vec::new()
    };
    serde_json::from_value(body).unwrap_or_else(|_| LlmRunnerWireMessage {
        role,
        content,
        origin: None,
        created_at_ms: None,
        completed_at_ms: None,
    })
}

/// Whether `body` is one Gemini agent step, as a runner with the `gemini-steps`
/// serializer profile (Antigravity) stores it: a step `kind` and its `parts`, in
/// place of contract `content`.
pub(super) fn gemini_step(body: &Value) -> bool {
    matches!(
        body["kind"].as_str(),
        Some("prompt" | "model" | "tool" | "checkpoint" | "other")
    ) && body["parts"].is_array()
        && body.get("content").is_none()
}

/// A Gemini agent step as contract content, through the shared runner kit's
/// `gemini-steps` display projection: the step's kind gives the role, text stays
/// text, a `functionCall` becomes a tool call and a `functionResponse` its result
/// (failed when the response holds only `error`), paired by the response's `id`.
/// Other parts keep their slot as media, which the page leaves out, as
/// [`native_parts`] does for unknown parts.
fn gemini_step_message(body: &Value) -> Option<LlmRunnerWireMessage> {
    use cortexkit_role_llm_runner::display::{gemini_steps, DisplayPart};
    if !gemini_step(body) {
        return None;
    }
    let row = gemini_steps(body, None).ok()?;
    let content = row
        .parts
        .into_iter()
        .map(|part| match part {
            DisplayPart::Text(part) => json!({"type": "text", "text": part.text}),
            DisplayPart::Reasoning(part) => json!({"type": "reasoning", "text": part.text}),
            DisplayPart::ToolCall(call) => json!({
                "type": "tool_call",
                "tool_call_id": call.tool_call_id,
                "name": call.name,
                // Without display limits the arguments are the call's whole JSON.
                "input": serde_json::from_str::<Value>(&call.arguments)
                    .unwrap_or(Value::String(call.arguments)),
            }),
            DisplayPart::ToolResult(result) => json!({
                "type": "tool_result",
                "tool_call_id": result.tool_call_id,
                "content": result.content,
                "is_error": result.is_error,
            }),
            _ => json!({"type": "media"}),
        })
        .collect();
    Some(LlmRunnerWireMessage {
        role: row.role,
        content,
        origin: None,
        created_at_ms: body["createdAt"].as_i64(),
        completed_at_ms: body["finishedAt"].as_i64(),
    })
}

fn native_parts(body: &Value, role: &str) -> Vec<Value> {
    let parts = |body: &Value, tool_kind: Option<&str>| -> Vec<Value> {
        // Keep original positions so runner metadata still points at the right part.
        body["content"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|part| {
                if (part["type"] == "text" && part["text"].is_string())
                    || tool_kind.is_some_and(|kind| part["type"] == kind)
                {
                    part.clone()
                } else {
                    json!({"type":"media"})
                }
            })
            .collect()
    };
    match (body["type"].as_str(), role) {
        (Some("assistant"), "assistant") => parts(body, Some("tool")),
        (Some("user"), "user") => match (body.get("content"), body["text"].as_str()) {
            // Some OpenCode user rows store the prompt directly, without a
            // content array. When the array exists, use its original slots.
            (None, Some(text)) => vec![json!({"type": "text", "text": text})],
            _ => parts(body, None),
        },
        (Some("message"), "assistant") if body["message"]["role"] == "assistant" => {
            let mut parts = parts(&body["message"], Some("toolCall"));
            for part in parts.iter_mut().filter(|part| part["type"] == "toolCall") {
                part["type"] = json!("tool_call");
                part["input"] = part["arguments"].take();
                part["tool_call_id"] = part["id"].take();
            }
            parts
        }
        (Some("message"), "user") if body["message"]["role"] == "user" => {
            parts(&body["message"], None)
        }
        (Some("message"), "toolResult") if body["message"]["role"] == "toolResult" => {
            let result = &body["message"];
            let Some(is_error) = result["isError"].as_bool() else {
                return Vec::new();
            };
            vec![json!({
                "type": "tool_result",
                "tool_call_id": result["toolCallId"],
                "content": result["content"],
                "is_error": is_error,
            })]
        }
        _ => Vec::new(),
    }
}

/// The id linking a tool result to its call. Empty ids cannot pair unrelated blocks.
fn wire_tool_call_id(value: &Value) -> Option<String> {
    value
        .get("tool_call_id")
        .or_else(|| value.get("toolCallId"))
        .or_else(|| match value["type"].as_str() {
            Some("tool" | "tool_use") => value.get("id"),
            Some("tool_result") => value.get("tool_use_id"),
            _ => None,
        })
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

/// Native OpenCode stores both ends of a tool exchange in one assistant part.
/// Unsent arguments are diagnostic data, not evidence of a tool invocation.
fn opencode_tool_parts(
    value: &mut Value,
    id: Option<&str>,
    time: Option<&LlmRunnerReadToolTime>,
    in_flight: Option<bool>,
) -> Option<(LlmRunnerReadPagePart, Option<LlmRunnerReadPagePart>)> {
    let name = time
        .and_then(|time| time.name.as_deref())
        .or_else(|| value["name"].as_str())?
        .to_owned();
    let state = value.get_mut("state")?;
    let incomplete = state["error"]["type"] == "tool.input-incomplete";
    if incomplete || time.is_some_and(|time| time.unanswered.as_deref() == Some("not_executed")) {
        let reason = time
            .and_then(|time| time.reason.clone())
            .or_else(|| incomplete.then(|| "arguments_incomplete".to_owned()));
        return Some((
            LlmRunnerReadPagePart::ToolNotExecuted { name, reason },
            None,
        ));
    }
    let (status, content, is_error) = match state["status"].as_str()? {
        "completed" => (ToolCallState::Completed, state["content"].take(), false),
        "error" => (ToolCallState::Error, state["error"].take(), true),
        _ => return None,
    };
    let call = CanonicalPart::ToolCall {
        name,
        input: state["input"].take(),
        state: Some(status),
        in_flight,
        call_id: id.map(str::to_owned),
        started_at: time.and_then(|time| time.started_at).filter(|at| *at > 0),
    };
    let result = CanonicalPart::ToolResult {
        call_id: id.map(str::to_owned),
        content,
        is_error,
    };
    Some((call.into(), Some(result.into())))
}

pub fn read_envelope_to_page(envelope: LlmRunnerReadEnvelope) -> LlmRunnerReadPage {
    read_envelope_to_page_with_frames(envelope, Vec::new())
}

pub(super) fn read_envelope_to_page_with_frames(
    envelope: LlmRunnerReadEnvelope,
    frames: Vec<VerifiedHostFrames>,
) -> LlmRunnerReadPage {
    let mut frames = frames.into_iter();
    let messages = envelope
        .messages
        .into_iter()
        .map(|entry| {
            let VerifiedHostFrames { list, frames } = frames.next().unwrap_or_default();
            let mut frames = frames.into_iter().peekable();
            let mut delivery_origin = entry.host_facts.delivery_origin;
            if let Some(at) = entry.created_at_ms {
                delivery_origin.accepted_at_ms = at.into();
            }
            let created_at_ms = entry
                .created_at_ms
                .or(entry.written_at)
                .or(entry.message.created_at_ms);
            let completed_at_ms = entry.completed_at_ms.or(entry.message.completed_at_ms);
            let mut parts = Vec::new();
            let mut tool_call_ids = BTreeMap::new();
            let mut words_parts = Vec::new();
            for (part_index, mut value) in entry.message.content.into_iter().enumerate() {
                if let Some(frame) = frames.next_if(|frame| frame.fact.part as usize == part_index)
                {
                    let index = parts.len();
                    parts.push(frame_words_part(&frame));
                    words_parts.push((index, frame));
                    continue;
                }
                let call_id = wire_tool_call_id(&value);
                // The runner assigns stored keys, which can differ from array indices.
                // A read's host_parts fact names the stored key of a host-written part.
                let key = value["part"].as_str().or_else(|| {
                    if entry.host_facts.part_digests.is_empty() {
                        entry
                            .host_facts
                            .part_keys
                            .get(part_index)
                            .map(String::as_str)
                    } else {
                        entry
                            .host_facts
                            .part_digests
                            .get(part_index)?
                            .get("part")?
                            .as_str()
                    }
                });
                let host = entry
                    .host_facts
                    .host_parts
                    .iter()
                    .find(|host| Some(host.part.as_str()) == key);
                // The native synthetic role identifies host text even when the
                // runner omits optional per-part facts; it is never model text.
                if entry.message.role == "synthetic" || host.is_some() {
                    parts.push(runner_host_page_part(
                        &value,
                        host.and_then(|host| host.host_code.clone()),
                    ));
                    continue;
                }
                let time = call_id
                    .as_deref()
                    .and_then(|id| entry.tool_times.iter().find(|time| time.tool_call_id == id));
                let in_flight = call_id.as_deref().and_then(|id| {
                    entry
                        .host_facts
                        .tool_calls
                        .iter()
                        .find(|call| call.tool_call_id == id)?
                        .indeterminate
                });
                if entry.message.role == "assistant" && value["type"] == "tool" {
                    if let Some((call, result)) =
                        opencode_tool_parts(&mut value, call_id.as_deref(), time, in_flight)
                    {
                        if let Some(id) = call_id.as_ref().filter(|_| result.is_some()) {
                            tool_call_ids.insert(parts.len(), id.clone());
                            tool_call_ids.insert(parts.len() + 1, id.clone());
                        }
                        parts.push(call);
                        parts.extend(result);
                        continue;
                    }
                }
                let Some(mut part) = wire_content_to_page_part_at(value, part_index) else {
                    continue;
                };
                if let LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
                    name,
                    call_id: canonical_id,
                    started_at,
                    in_flight: mark,
                    ..
                }) = &mut part
                {
                    // Some bodies use call ID aliases that the existing timing join
                    // does not recognize. Use the decoded ID for the name in that case.
                    let name_fact = time.or_else(|| {
                        let id = canonical_id.as_ref()?;
                        entry
                            .tool_times
                            .iter()
                            .find(|time| &time.tool_call_id == id)
                    });
                    if let Some(display_name) = name_fact.and_then(|time| time.name.as_ref()) {
                        name.clone_from(display_name);
                    }
                    *started_at =
                        started_at.or(time.and_then(|time| time.started_at).filter(|at| *at > 0));
                    *mark = in_flight;
                }
                if let (
                    Some(call_id),
                    LlmRunnerReadPagePart::Canonical(
                        CanonicalPart::ToolCall { .. } | CanonicalPart::ToolResult { .. },
                    ),
                ) = (call_id, &part)
                {
                    tool_call_ids.insert(parts.len(), call_id);
                }
                parts.push(part);
            }
            // The typed entry can identify frames even when the inline-message
            // decoder cannot understand the message body.
            for frame in frames {
                let index = parts.len();
                parts.push(frame_words_part(&frame));
                words_parts.push((index, frame));
            }
            LlmRunnerReadPageMessage {
                ordinal: entry.ordinal,
                mid: words_parts
                    .first()
                    .map(|(_, frame)| frame.mid.clone())
                    .or(entry.mid),
                role: if !words_parts.is_empty() {
                    "user".into()
                } else {
                    entry.message.role
                },
                notice: entry.notice,
                parts,
                host_frame: if list { None } else { words_parts.pop() },
                host_frames: list.then_some(words_parts),
                tool_call_ids,
                created_at_ms,
                completed_at_ms,
                delivery_origin,
            }
        })
        .collect();
    LlmRunnerReadPage {
        messages,
        next_from_ordinal: envelope.next_from_ordinal,
        head: envelope.head,
        incarnation: Some(envelope.incarnation),
        lineage_state: envelope.lineage_state,
        history_version: Some(envelope.history_version),
    }
}

fn frame_words_part(frame: &ReadHostFrame) -> LlmRunnerReadPagePart {
    CanonicalPart::Text {
        text: frame.words.clone(),
    }
    .into()
}

impl LlmRunnerReadPageMessage {
    pub fn person_message_count(&self) -> usize {
        if self.role != "user" || self.notice {
            0
        } else {
            self.host_frames.as_ref().map_or(1, Vec::len)
        }
    }

    pub(super) fn verified_frames(&self) -> &[(usize, ReadHostFrame)] {
        self.host_frames
            .as_deref()
            .unwrap_or(self.host_frame.as_slice())
    }

    pub(super) fn matches_steer(&self, expected: &str) -> bool {
        if self.host_frames.is_some() || self.host_frame.is_some() {
            return self
                .verified_frames()
                .iter()
                .any(|(_, frame)| frame.words == expected);
        }
        self.parts
            .iter()
            .filter_map(|part| match part {
                LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text })
                | LlmRunnerReadPagePart::Injected { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
            == expected
    }

    pub(super) fn append_canonical(
        self,
        lineage_state: &super::LlmRunnerLineageState,
        read_at: i64,
        messages: &mut Vec<CanonicalMessage>,
    ) {
        let step_at = self.completed_at_ms.or(self.created_at_ms);
        // A completed run proves its persisted assistant messages are closed,
        // even when timestamps are omitted. An unknown creation time is zero
        // here so repeated reads cannot manufacture worker activity.
        let completed_at = self.completed_at_ms.or_else(|| {
            (self.role == "assistant"
                && lineage_state.state == Some(super::LlmRunnerLineageRunState::Completed))
            .then(|| self.created_at_ms.unwrap_or(0))
        });
        let row = |message_id, role, parts| CanonicalMessage {
            notice: self.notice,
            message_id,
            role,
            parts,
            created_at: self.created_at_ms.unwrap_or(read_at),
            completed_at,
            seq: Some(MessageOrder::Ordinal(self.ordinal)),
            is_compaction: false,
            error: None,
        };
        if let Some(frames) = self.host_frames {
            // Keep the tool results available without attributing the message's
            // unverified text to the person. Frames share the stored ordinal.
            let results: Vec<_> = self
                .parts
                .into_iter()
                .filter_map(|part| match part {
                    LlmRunnerReadPagePart::Canonical(part @ CanonicalPart::ToolResult { .. }) => {
                        Some(part)
                    }
                    _ => None,
                })
                .collect();
            if !results.is_empty() {
                messages.push(row(self.mid, "tool".into(), results));
            }
            messages.extend(frames.into_iter().map(|(_, frame)| {
                row(
                    Some(frame.part_message_id(self.ordinal)),
                    "user".into(),
                    vec![CanonicalPart::Text { text: frame.words }],
                )
            }));
            return;
        }
        let parts = self
            .parts
            .into_iter()
            .enumerate()
            .filter(|(index, _)| {
                self.host_frame
                    .as_ref()
                    .is_none_or(|(words, _)| index == words)
            })
            .filter_map(|(_, part)| part.into_canonical())
            .map(|part| tool_call_with_step_start(part, step_at))
            .collect();
        messages.push(row(self.mid, self.role, parts));
    }
}

/// A Broca tool call runs once the step that issued it has ended, so that step's own
/// timestamp is the call's start. Only a real timestamp from the read is used: a
/// message without one gets a read-time `created_at` in the page, which says nothing about
/// when the call began, and the call is then left without a start.
fn tool_call_with_step_start(mut part: CanonicalPart, step_at: Option<i64>) -> CanonicalPart {
    if let CanonicalPart::ToolCall { started_at, .. } = &mut part {
        if started_at.is_none() {
            *started_at = step_at.filter(|at| *at > 0);
        }
    }
    part
}

#[cfg(test)]
#[path = "broca_tool_error_code_tests.rs"]
mod broca_tool_error_code_tests;
