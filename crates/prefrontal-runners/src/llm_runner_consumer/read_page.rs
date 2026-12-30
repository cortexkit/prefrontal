//! One page of a runner transcript, and the reads of a whole one.
//!
//! A runner can close a long chat's older messages into sealed parts while the
//! chat simply runs, and serves them in Model Runner's schema from then on. A
//! page that reaches one is refused unless the read asks for them, so every read
//! here does. A page ends where the form changes, and paging goes on across it.

use std::path::Path;
use std::sync::Mutex;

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
    read_complete_transcript, read_envelope_to_page_with_frames, read_message, read_params,
    read_snapshot_from_page, runner_server_fallback_part, verified_host_frames, LlmRunnerConsumer,
    LlmRunnerConsumerError, LlmRunnerReadEnvelope, LlmRunnerReadPage, OP_SESSION_READ,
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
/// parts can't show that. Everyone else looks at what is there, unless the read
/// found nothing it can vouch for.
pub fn gap_is_tolerable(gap: Option<&str>, caller: Option<&str>) -> bool {
    if gap == Some(LlmRunnerConsumer::NEWEST_STEP_NOT_REACHED) {
        return false;
    }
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
        .then(|| {
            let through = &detail.as_ref()?["through"];
            // Third-Party Harnesses before 0.1.5 sends the bare ordinal.
            through["ordinal"].as_u64().or_else(|| through.as_u64())
        })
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

/// How many messages the readers of a chat's end ask for. A step is one assistant
/// message and the results of its calls, so this holds the newest step unless it made
/// about twenty calls at once.
const NEWEST_MESSAGES: u64 = 20;

/// How much of them. These readers look at every running worker again and again, and a
/// step's tool results can hold megabytes of which they use only the ids and times. The
/// runner drops the oldest messages of a page that is too large, but never cuts one: a
/// single larger message still comes whole.
const NEWEST_MAX_BYTES: u64 = 256 * 1024;

fn has_assistant(page: &LlmRunnerReadPage) -> bool {
    page.messages
        .iter()
        .any(|message| message.role == "assistant")
}

impl LlmRunnerConsumer {
    /// The gap of a read that found no assistant message at the end of a chat. Which call
    /// runs now is then unknown, which is not the same as none.
    pub const NEWEST_STEP_NOT_REACHED: &'static str = "newest_step_not_reached";

    async fn newest_page(
        &self,
        root: &Path,
        session: &str,
    ) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError> {
        let facts = self.mode3_feature_advertised(READ_DISPLAY_FACTS).await;
        let mut params = read_params(None, NEWEST_MESSAGES, facts);
        params["max_bytes"] = json!(NEWEST_MAX_BYTES);
        self.read_page_with(root, session, params, None).await
    }

    /// The newest messages of a chat, at least one unless the chat is empty. That is
    /// enough to see whether anything happened since some moment: rows are in the order
    /// they were written, so if the newest is older than that, all are.
    pub async fn read_newest(
        &self,
        root: &Path,
        session: &str,
    ) -> Result<Vec<CanonicalMessage>, LlmRunnerConsumerError> {
        let page = self.newest_page(root, session).await?;
        Ok(read_snapshot_from_page(page).messages)
    }

    /// The end of a chat from its newest assistant message on, and the reason when that
    /// message wasn't reached. A page cut before it is followed by one page of the
    /// messages just before; if that isn't enough either, there are no messages, only the
    /// reason. Whether that is worth a read of the whole chat is the caller's decision.
    pub async fn read_newest_step(
        &self,
        root: &Path,
        session: &str,
    ) -> Result<(Vec<CanonicalMessage>, Option<String>), LlmRunnerConsumerError> {
        let mut page = self.newest_page(root, session).await?;
        // Ordinals start at 1. A page without messages is an empty chat.
        let oldest = page.messages.iter().map(|message| message.ordinal).min();
        let mut reached = has_assistant(&page) || oldest.is_none_or(|oldest| oldest <= 1);
        if let Some(oldest) = oldest.filter(|_| !reached) {
            let from = oldest.saturating_sub(NEWEST_MESSAGES).max(1);
            match self
                .read_page(root, session, Some(from), oldest - from)
                .await
            {
                Ok(mut older) => {
                    older.messages.retain(|message| message.ordinal < oldest);
                    // A range drops its newest messages when it is too large, and one of
                    // those could be a later step than the ones it kept.
                    let joins = older.history_version == page.history_version
                        && older.incarnation == page.incarnation
                        && older.next_from_ordinal.is_none_or(|next| next >= oldest);
                    reached = joins && (has_assistant(&older) || from == 1);
                    older.messages.append(&mut page.messages);
                    page.messages = older.messages;
                }
                // The older messages can't be read, so nothing says what they hold.
                Err(error)
                    if before_lineage_start(&error) || unreadable_part_end(&error).is_some() => {}
                Err(error) => return Err(error),
            }
        }
        if reached {
            return Ok((read_snapshot_from_page(page).messages, None));
        }
        Ok((Vec::new(), Some(Self::NEWEST_STEP_NOT_REACHED.into())))
    }
}

#[cfg(test)]
mod newest_tests;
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
