use cortexkit_role_llm_runner::{
    attribution::{verify_host_frame, HostFrame},
    read::ReadMessage,
    serializer_profile::ANTHROPIC_MESSAGES,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadHostFrame {
    pub fact: HostFrame,
    pub mid: String,
    pub client_message_id: Option<String>,
    pub send_id: Option<String>,
    pub words: String,
    head: String,
    tail: String,
}

impl ReadHostFrame {
    pub(crate) fn part_message_id(&self, ordinal: u64) -> String {
        format!("{}#host_frame:{ordinal}:{}", self.mid, self.fact.part)
    }

    pub(super) fn display_edge(&self, head: bool) -> Value {
        let text = if head { &self.head } else { &self.tail };
        json!({"type": "text", "text": text, "host": true, "host_code": self.fact.code})
    }
}

fn invalid_host_frame(mid: Option<&str>) {
    tracing::warn!(
        mid,
        "the runner's host_frame on this read entry does not fit its text; the entry is read as if it had no host_frame"
    );
}

// The added fact must not make a previously readable entry disappear if a
// runner sends an offset outside the contract's u32 range (or a malformed code).
pub(crate) fn discard_undecodable_host_frame(entry: &mut Value) {
    let Some(row) = entry.as_object_mut() else {
        return;
    };
    if row.get("host_frames").is_none()
        && row.get("message").and_then(|body| body["role"].as_str()) != Some("user")
        && row
            .get("host_frame")
            .is_some_and(|fact| !fact.is_null() && HostFrame::deserialize(fact).is_err())
    {
        invalid_host_frame(row.get("mid").and_then(Value::as_str));
        row.remove("host_frame");
    }
}

/// The runner records a frame at intake. A matching string without that fact
/// is not evidence that any of the text was written by the host.
#[derive(Default)]
pub(super) struct VerifiedHostFrames {
    pub(super) list: bool,
    pub(super) frames: Vec<ReadHostFrame>,
}

pub(super) fn verified_host_frames(entry: &ReadMessage) -> VerifiedHostFrames {
    let frames = person_words_in_host_frames(entry);
    VerifiedHostFrames {
        // Preserve the restriction even when no list item verifies. A native user
        // carrier can also contain tool output and text that is not the person's.
        list: entry.host_frames.is_some()
            || (frames.is_empty() && entry.host_frame.is_some() && entry.message["role"] == "user"),
        frames,
    }
}

pub(crate) fn person_words_in_host_frames(entry: &ReadMessage) -> Vec<ReadHostFrame> {
    if let Some(fact) = &entry.host_frame {
        return read_host_frame(entry, fact, false).into_iter().collect();
    }
    let Some(facts) = &entry.host_frames else {
        return Vec::new();
    };
    // List frames are Claude Code facts. The profile also rules out text that
    // projects only as part of a tool result, rather than a standalone text part.
    entry
        .clone()
        .with_host_frames(ANTHROPIC_MESSAGES, facts)
        .into_iter()
        .flat_map(|verified| verified.host_frames.unwrap_or_default())
        .filter_map(|fact| read_host_frame(entry, &fact, true))
        .collect()
}

fn read_host_frame(entry: &ReadMessage, fact: &HostFrame, verified: bool) -> Option<ReadHostFrame> {
    let split = || {
        let part = usize::try_from(fact.part).ok()?;
        let text = stored_text_part(&entry.message, part)?;
        if !verified && !verify_host_frame(fact, text) {
            return None;
        }
        let head_len = usize::try_from(fact.head_bytes).ok()?;
        let tail_len = usize::try_from(fact.tail_bytes).ok()?;
        let end = text.len().checked_sub(tail_len)?;
        Some((
            text.get(..head_len)?,
            text.get(head_len..end)?,
            text.get(end..)?,
        ))
    };
    let Some((head, words, tail)) = split() else {
        invalid_host_frame(Some(&entry.mid));
        return None;
    };
    Some(ReadHostFrame {
        fact: fact.clone(),
        mid: entry.mid.clone(),
        client_message_id: entry.client_message_id.clone(),
        send_id: entry.send_id.clone(),
        words: words.to_owned(),
        head: head.to_owned(),
        tail: tail.to_owned(),
    })
}

fn stored_text_part(message: &Value, index: usize) -> Option<&str> {
    let content = message
        .get("content")
        .or_else(|| message.get("parts"))
        .or_else(|| message.get("message")?.get("content"));
    match content {
        Some(Value::String(text)) if index == 0 => Some(text),
        Some(Value::Array(parts)) => {
            let part = parts.get(index)?;
            (part["type"] == "text"
                && part["host"] != true
                && ["host_code", "notice", "speaks_for"]
                    .iter()
                    .all(|mark| part.get(mark).is_none()))
            .then(|| part["text"].as_str())
            .flatten()
        }
        // OpenCode v2 system messages use a single top-level text field.
        None if index == 0 && message["type"] == "system" => message["text"].as_str(),
        _ => None,
    }
}
