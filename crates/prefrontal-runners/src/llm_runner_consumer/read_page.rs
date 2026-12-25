//! One page of a runner transcript, and the reads of a whole one.
//!
//! A runner can close a long chat's older messages into sealed parts while the
//! chat simply runs, and serves them in Model Runner's schema from then on. A
//! page that reaches one is refused unless the read asks for them, so every read
//! here does. A page ends where the form changes, and paging goes on across it.

use std::path::Path;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

use cortexkit_role_llm_runner::{
    capabilities::{READ_DISPLAY_FACTS, SEALED_HISTORY},
    errors::{SEALED_HISTORY_NOT_REQUESTED, SEALED_PART_UNREADABLE},
    read::{fields::INCLUDE_SEALED, HostPart, ReadPage},
    sealed::row_shapes,
};
use prefrontal_core::manager::canonical::CanonicalMessage;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    before_lineage_start, capability_retry::mode3_capability_advertised,
    contract_read_page_with_host_facts, contract_read_reply, discard_undecodable_host_frame, msg,
    observation, read_complete_transcript, read_envelope_to_page_with_frames, read_message,
    read_params, runner_server_fallback_part, verified_host_frames, LlmRunnerConsumer,
    LlmRunnerConsumerError, LlmRunnerReadEnvelope, LlmRunnerReadPage, LlmRunnerReadPagePart,
    OP_SESSION_READ, READ_LIMIT,
};

/// Only a runner that declares the group knows the members and calls of sealed
/// history; another one refuses them.
pub fn declares_sealed_history(description: &Value) -> bool {
    mode3_capability_advertised(description, SEALED_HISTORY)
}

impl LlmRunnerConsumer {
    /// [`Self::read_page`] on the session's scoped route when it has a scope.
    pub async fn read_page_in(
        &self,
        project_root: &Path,
        session: &str,
        from_ordinal: Option<u64>,
        limit: u64,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
        let facts = self.mode3_feature_advertised(READ_DISPLAY_FACTS).await;
        self.read_page_with(
            project_root,
            session,
            read_params(from_ordinal, limit, facts),
            scope,
        )
        .await
    }

    /// One page for a caller that can't do without the facts beside a message,
    /// such as its send ID. A runner that doesn't know them refuses the read,
    /// which is safer there than rows that silently lack them.
    pub async fn read_page_with_facts(
        &self,
        project_root: &Path,
        session: &str,
        from_ordinal: u64,
        limit: u64,
    ) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
        self.read_page_with(
            project_root,
            session,
            read_params(Some(from_ordinal), limit, true),
            None,
        )
        .await
    }

    async fn read_page_with(
        &self,
        project_root: &Path,
        session: &str,
        mut params: Value,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
        let asked = self.mode3_feature_advertised(SEALED_HISTORY).await;
        if asked {
            params[INCLUDE_SEALED] = json!(true);
        }
        let call =
            |params| self.call_typed_in(project_root, session, scope, OP_SESSION_READ, params);
        let page: Value = match call(params.clone()).await {
            // The description we hold can be older than the running module. This
            // refusal comes only from one that knows the member.
            Err(LlmRunnerConsumerError::Module { code, .. })
                if !asked && code == SEALED_HISTORY_NOT_REQUESTED =>
            {
                params[INCLUDE_SEALED] = json!(true);
                call(params).await?
            }
            answer => answer?,
        };
        // The body decoder tells Model Runner's schema from the harness's own by
        // itself. Of a schema it doesn't know it could only drop the contents.
        if let Some(shape) = page["row_shape"]
            .as_str()
            .filter(|s| *s != row_shapes::BROCA)
        {
            return Err(msg(format!(
                "session.read answered rows in the unknown shape {shape:?}"
            )));
        }
        contract_read_reply(page)
    }
}

/// Whether `caller` can act on a transcript read with this gap. These callers
/// act on work that never happened, and a transcript without one of its sealed
/// parts can't show that. Everyone else looks at what is there.
pub fn gap_is_tolerable(gap: Option<&str>, caller: Option<&str>) -> bool {
    let proves_absence = matches!(
        caller,
        Some("quota_reroute" | "model_route_refusal" | "stream_cut_progress")
    );
    !(proves_absence && gap.is_some_and(|gap| gap.starts_with(SEALED_PART_UNREADABLE)))
}

fn unreadable_part_end(error: &LlmRunnerConsumerError) -> Option<u64> {
    let LlmRunnerConsumerError::Module { code, detail, .. } = error else {
        return None;
    };
    (code == SEALED_PART_UNREADABLE)
        .then(|| detail.as_ref()?["through"]["ordinal"].as_u64())
        .flatten()
}

/// Read the whole transcript, and say which part of it is missing.
///
/// A sealed part that can't be opened holds only messages from before the
/// session's current view, and the messages after it stay readable. Failing the
/// whole read over it would keep a finished task from ever being seen as
/// finished, so the read goes on behind the part.
pub async fn read_complete_transcript_observed<F, Fut>(
    read_page: F,
) -> Result<(Vec<CanonicalMessage>, Option<String>), LlmRunnerConsumerError>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<LlmRunnerReadPage, LlmRunnerConsumerError>>,
{
    let read_page = Mutex::new(read_page);
    let gap = Mutex::new(None);
    let messages = read_complete_transcript(|mut from| {
        let (read_page, gap) = (&read_page, &gap);
        let note = move |text: String| {
            *gap.lock().expect("transcript read diagnostic poisoned") = Some(text);
        };
        async move {
            loop {
                let page = (read_page.lock().expect("transcript reader poisoned"))(from);
                let error = match page.await {
                    Ok(page) => return Ok(page),
                    Err(error) => error,
                };
                match unreadable_part_end(&error).filter(|end| *end >= from) {
                    Some(end) => {
                        note(format!(
                            "{SEALED_PART_UNREADABLE}_from_{from}_through_{end}"
                        ));
                        from = end.saturating_add(1);
                    }
                    None => {
                        if before_lineage_start(&error) {
                            note(format!("before_lineage_start_at_{from}"));
                        }
                        return Err(error);
                    }
                }
            }
        }
    })
    .await?;
    Ok((
        messages,
        gap.into_inner()
            .expect("transcript read diagnostic poisoned"),
    ))
}

/// How much text of a transcript an outline still holds in full. A complete
/// transcript above it is too large to be shared between readers anyway.
const OUTLINE_AFTER_BYTES: usize = observation::MAX_OBSERVATION_BYTES / 2;

/// [`read_complete_transcript_observed`] for a reader that looks through all
/// messages, but at the contents of the newest step only: its calls and what came
/// after them. A long worker chat is mostly old tool results, over 100 MB of them.
/// So once the text passes [`OUTLINE_AFTER_BYTES`], the pages lose the contents of
/// every message before their last assistant message. The flag says whether the
/// transcript stayed below that and is complete.
pub async fn read_transcript_outline<F, Fut>(
    mut read_page: F,
) -> Result<(Vec<CanonicalMessage>, Option<String>, bool), LlmRunnerConsumerError>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<LlmRunnerReadPage, LlmRunnerConsumerError>>,
{
    let read = AtomicUsize::new(0);
    let (messages, gap) = read_complete_transcript_observed(|from| {
        let (page, read) = (read_page(from), &read);
        async move {
            let mut page = page.await?;
            let parts = page.messages.iter().flat_map(|message| &message.parts);
            let bytes: usize = parts.map(LlmRunnerReadPagePart::payload_bytes).sum();
            if read.fetch_add(bytes, Ordering::Relaxed) + bytes > OUTLINE_AFTER_BYTES {
                drop_older_payloads(&mut page);
            }
            Ok(page)
        }
    })
    .await?;
    Ok((messages, gap, read.into_inner() <= OUTLINE_AFTER_BYTES))
}

impl LlmRunnerConsumer {
    /// [`Self::observed_transcript`] for a reader that needs the contents of the newest
    /// step only. Of a long transcript it gets an outline, see
    /// [`read_transcript_outline`]. No other reader is ever given that one.
    pub async fn observed_outline(
        &self,
        root: &Path,
        session: &str,
    ) -> Result<(Arc<Vec<CanonicalMessage>>, Option<String>, bool), LlmRunnerConsumerError> {
        let read = || {
            self.note_view_read("transcript", false);
            read_transcript_outline(|from| self.read_page(root, session, Some(from), READ_LIMIT))
        };
        let Some(lease) = self.observation_lease(root, session, None) else {
            return read()
                .await
                .map(|(messages, gap, _)| (Arc::new(messages), gap, false));
        };
        let (transcript, reused) = lease.transcript_or_outline(read).await?;
        if reused {
            self.note_view_read("transcript", true);
        }
        Ok((transcript.0, transcript.1, reused))
    }
}

fn drop_older_payloads(page: &mut LlmRunnerReadPage) {
    let assistants = page.messages.iter().filter(|m| m.role == "assistant");
    let Some(newest) = assistants.map(|message| message.ordinal).max() else {
        return;
    };
    for message in &mut page.messages {
        if message.ordinal < newest {
            message
                .parts
                .iter_mut()
                .for_each(LlmRunnerReadPagePart::drop_payload);
        }
    }
}

#[cfg(test)]
mod sealed_tests;
#[cfg(test)]
mod tests;

pub fn decode_read_page(mut value: Value) -> Result<LlmRunnerReadPage, serde_json::Error> {
    if let Some(messages) = value.get_mut("messages").and_then(Value::as_array_mut) {
        messages.iter_mut().for_each(discard_undecodable_host_frame);
    }
    let mut typed = ReadPage::deserialize(&value)?;
    // Validate before choosing either body decoder, so an unfamiliar body cannot
    // bypass the runner contract's host-role guard. A bad row must not hide the
    // rest of a transcript page or change its paging cursor.
    let mut frames = Vec::new();
    let mut accepted = Vec::with_capacity(typed.messages.len());
    typed.messages.retain_mut(|entry| {
        let frame = verified_host_frames(entry);
        let role = (!frame.frames.is_empty())
            .then_some("user")
            .or(entry.message["role"]
                .as_str()
                .or_else(|| (entry.message["type"] == "synthetic").then_some("synthetic"))
                .or(entry.role.as_deref()))
            .unwrap_or_default();
        // Familiar bodies can carry inline host marks without host_parts.
        // Include them for validation only; projection uses the original facts.
        let original_len = entry.host_parts.len();
        if let Some(parts) = entry.message["content"]
            .as_array()
            .or_else(|| entry.message["parts"].as_array())
        {
            for (index, part) in parts.iter().enumerate() {
                if part["host"] == true
                    || part["host_code"].is_string()
                    || runner_server_fallback_part(part)
                {
                    let key = part["part"]
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| index.to_string());
                    if !entry.host_parts.iter().any(|fact| fact.part == key) {
                        let mut fact = HostPart::new(key);
                        fact.host_code = part["host_code"].as_str().map(str::to_owned);
                        entry.host_parts.push(fact);
                    }
                }
            }
        }
        // This check covers roles only. Core can't tell which stored key belongs
        // to which part of a body format it doesn't know, so it passes the facts'
        // own keys. The keyed projection below still never guesses a part's key.
        let keys = entry
            .host_parts
            .iter()
            .map(|fact| fact.part.as_str())
            .collect::<Vec<_>>();
        let facts = entry
            .check_host_parts(role, &keys)
            .and_then(|()| entry.check_changed_by(role));
        let ok = if let Err(reason) = facts {
            tracing::warn!(
                mid = entry.mid,
                role,
                reason,
                "skipping runner row with invalid display facts"
            );
            false
        } else {
            frames.push(frame);
            true
        };
        entry.host_parts.truncate(original_len);
        accepted.push(ok);
        ok
    });
    let mut accepted = accepted.into_iter();
    value["messages"]
        .as_array_mut()
        .expect("typed read page has messages")
        .retain(|_| accepted.next().unwrap_or(false));
    // The projection of opaque bodies needs these two. They are read here because
    // the inline decoder below takes the page apart: with the typed page beside it,
    // a third copy of all bodies would be the peak of a transcript read.
    let host_facts = Vec::deserialize(&value["messages"]);
    let state = value
        .get("lineage_state")
        .cloned()
        .unwrap_or_else(|| json!({}));
    // Preserve the runner's inline timestamp and terminal extensions when its
    // message schema is familiar; other hosts still use the contract projection.
    // A gemini-steps body has a `role` but keeps its parts under `parts`, so the
    // inline decoder would accept it with no content; send it to the contract
    // projection, which knows that profile.
    if !typed.messages.iter().any(|entry| {
        entry.message["type"] == "synthetic" || read_message::gemini_step(&entry.message)
    }) {
        if let Ok(envelope) = LlmRunnerReadEnvelope::deserialize(value) {
            drop(typed);
            return Ok(read_envelope_to_page_with_frames(envelope, frames));
        }
    }
    // Preserve wire host facts alongside the pinned contract's opaque-body
    // projection, including entries whose familiar body still decodes.
    let mut page = contract_read_page_with_host_facts(typed, host_facts?, frames);
    page.lineage_state = serde_json::from_value(state)?;
    Ok(page)
}
