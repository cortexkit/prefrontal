//! Verify routed runner tag reads before freezing the user's words for delivery.

#[cfg(test)]
mod broca_tag_read_tests;
#[cfg(test)]
mod claude_code_tests;
#[cfg(test)]
mod closed_row_tests;
#[cfg(test)]
mod opencode_v2_tests;
#[cfg(test)]
mod pi_tests;

use async_trait::async_trait;
pub use cortexkit_role_llm_runner::read::{TagReadAnswer as TagReadReply, TagReadRequest};
use cortexkit_role_llm_runner::serializer_profile::{
    opencode_v2_projected_content, ANTHROPIC_MESSAGES, GEMINI_STEPS, OPENCODE_AISDK, OPENCODE_V2,
    OWNED_BROCA, PI,
};
use cortexkit_role_llm_runner::{
    capabilities::TAG_READ_HISTORY, errors::SEALED_PART_UNREADABLE, read::TagWindow,
    sealed::row_shapes,
};
use prefrontal_core::attestation::{AttestationRef, VerifiedWords};
use prefrontal_core_store::{agent_registry::ResidenceHarness, AlfonsoCoreStore};
use serde_json::Value;
use std::collections::BTreeSet;
use subc_protocol::ErrorBody;

use crate::llm_runner_consumer::host_frame::{
    discard_undecodable_host_frame, person_words_in_host_frames,
};

pub fn decode_tag_read(mut value: Value) -> Result<TagReadReply, serde_json::Error> {
    if let Some(entry) = value.get_mut("entry") {
        discard_undecodable_host_frame(entry);
    }
    serde_json::from_value(value)
}

#[async_trait]
pub trait TagReadPort: Send + Sync {
    fn description(&self) -> &Value;
    fn plan(&self) -> &Value;
    fn serializer_profile(&self) -> Option<&str> {
        None
    }
    async fn read_tag(&self, request: TagReadRequest) -> Result<TagReadReply, ErrorBody>;
}

pub fn serializer_profile_for_harness(harness: &str) -> Option<&'static str> {
    Some(match ResidenceHarness::parse(harness)? {
        ResidenceHarness::OpenCode => OPENCODE_AISDK,
        ResidenceHarness::OpenCode2 => OPENCODE_V2,
        ResidenceHarness::ClaudeCode => ANTHROPIC_MESSAGES,
        ResidenceHarness::Antigravity => GEMINI_STEPS,
        ResidenceHarness::Broca => OWNED_BROCA,
        ResidenceHarness::Pi => PI,
    })
}

pub fn refusal(code: &str) -> ErrorBody {
    ErrorBody::new(code, refusal_message(code))
}

fn refusal_message(code: &str) -> &'static str {
    match code {
        "attest_probe_refused" => "This agent is a scenario probe, so it can't cite a person's words: the user lines it receives are scripted, not written by the user. Send again without `attest`. Nothing was sent.",
        "attest_invalid_reference" => "Each `attest` entry must be {\"ask\": \"<ask id>\"}, optionally with \"entries\": [N, …], or {\"user_message\": {\"tag\": <tag number>}}, with nothing else in it. Fix the entry and send again. Nothing was sent.",
        "attest_plugin_no_runner" => "Citing a chat message by its tag works only for agents hosted on a runner. You can still cite an ask the user answered, as {\"ask\": \"<ask id>\"}. Nothing was sent.",
        "attest_tag_read_unsupported" => "Your runner can't look up a message by its tag yet, so core can't verify it. Cite an ask the user answered instead, or send without `attest`. Nothing was sent.",
        "attest_call_key_required" => "This call reached core without the call key it needs to read the tag as your step showed it. Send again with a direct tool call. Nothing was sent.",
        "attest_unknown_call" => "Your runner doesn't know the tool call that cited this tag, for example because an undo removed it. Nothing was sent.",
        "attest_unknown_tag" => "Your runner has no message with this tag number. Check the tag in your context and send again. Nothing was sent.",
        "attest_tag_outside_window" => "That message has left your chat's current window, so core can't verify it. Attest only messages still in your context, cite an ask the user answered instead, or quote the words without `attest`. Nothing was sent.",
        "attest_runner_unavailable" => "Core couldn't read the cited message from your runner just now. Nothing was sent; try again in a moment.",
        "attest_not_person_message" => "The message with this tag isn't one the user sent from the apps, so core can't present it as the user's words. Cite only the user's own chat messages. Nothing was sent.",
        "attest_host_written" => "The cited text was written by your runner, not the user (an interrupt marker, for example), so core can't present it as the user's words. Cite the user's own words instead. Nothing was sent.",
        "attest_marked_message" => "The message with this tag is a notice or was carried for another agent, so it isn't the user's own words. Nothing was sent.",
        "attest_client_message_id_missing" => "The message with this tag has no app message id, so core can't confirm the user sent it from the apps. Nothing was sent.",
        "attest_not_text" => "This tag marks a part of the message that isn't plain text, so there are no words to quote. Cite a text part. Nothing was sent.",
        "attest_store_unavailable" => "Core couldn't read its records of the user's words just now. Nothing was sent; try again in a moment.",
        "attest_ask_not_found" => "No ask has this id. Copy the id from the ask tool's reply. Nothing was sent.",
        "attest_ask_forbidden" => "Only the agent recorded as this ask's owner may cite its answer or clarifications. Nothing was sent.",
        "attest_ask_unanswered" => "The user hasn't answered this ask yet, and the reference carried no `entries`, so there's nothing to cite. To quote a clarification the user wrote on it, add \"entries\": [N] with its number from ask(action=\"read\"). If you did send `entries`, they didn't arrive: check that your tool's `attest` schema has that member. Nothing was sent.",
        "attest_ask_invalid_entry" => "A number in `entries` isn't a clarification the user wrote on this ask; entries written by agents can't be cited. Check the numbers with ask(action=\"read\"). Nothing was sent.",
        "attest_ask_not_user_answered" => "The user didn't answer this ask directly (another agent answered it, or it predates answer records), so core can't present the answer as the user's words. Nothing was sent.",
        "attest_idempotency_conflict" => "A message with this id was already accepted with different verified words. Send it under a new id. Nothing new was sent.",
        "attest_message_unreadable" => "That message is in an older part of this chat that can't be opened any more, so core can't verify the words. Trying again won't help. Cite an ask the user answered, or send it without `attest`. Nothing was sent.",
        _ => "Core couldn't verify the cited words. Nothing was sent.",
    }
}

pub fn references(value: Option<&Value>) -> Result<Vec<AttestationRef>, ErrorBody> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let refs: Vec<AttestationRef> =
        serde_json::from_value(value.clone()).map_err(|_| refusal("attest_invalid_reference"))?;
    if refs.iter().any(|reference| match reference {
        AttestationRef::Ask { ask, .. } => ask.trim().is_empty(),
        AttestationRef::UserMessage { user_message } => user_message.tag == 0,
    }) {
        return Err(refusal("attest_invalid_reference"));
    }
    Ok(refs)
}

pub fn declares_tag_read(description: &Value) -> bool {
    [
        "tag_read",
        "message_senders",
        "message_marks",
        "client_message_id",
        "read_display_facts",
    ]
    .iter()
    .all(|group| crate::runner_head::declares_group(description, group))
}

/// A native Gemini part has no `type`: its members say what it is. A thought is
/// text too, but not something the agent or a person said.
fn gemini_user_text(step: &Value, part_index: usize) -> Option<&str> {
    let part = step["parts"].get(part_index)?;
    if part["thought"] == true
        || ["notice", "speaks_for"]
            .iter()
            .any(|mark| part.get(mark).is_some())
    {
        return None;
    }
    part["text"].as_str()
}

fn text_part(part: &Value) -> Option<&str> {
    if part["type"] != "text"
        || ["notice", "speaks_for"]
            .iter()
            .any(|mark| part.get(mark).is_some())
    {
        return None;
    }
    part["text"].as_str()
}

fn opencode_v2_user_text(message: &Value, part_index: usize) -> Option<String> {
    if message.get("text")?.as_str()?.is_empty() {
        return None;
    }
    let projected = match message.get("type") {
        Some(kind) if kind == "user" => opencode_v2_projected_content(message),
        None => {
            // validate_row already required the read entry's role to be user.
            // Use it when the native body omits its type, but never replace a
            // native type: synthetic rows can also have the read role user.
            let mut row = message.as_object()?.clone();
            row.insert("type".into(), Value::String("user".into()));
            opencode_v2_projected_content(&Value::Object(row))
        }
        _ => return None,
    }
    .ok()?;
    // Only the row's own text is typed by the person. The contract projects
    // supplied skill text before it and one unit per file after it, even when
    // the runner serves a file as a text placeholder.
    let units = projected.as_array()?;
    let file_count = message["files"].as_array().map_or(0, Vec::len);
    if part_index != units.len().checked_sub(file_count + 1)? {
        return None;
    }
    text_part(units.get(part_index)?).map(str::to_owned)
}

fn pi_user_text(message: &Value, part_index: usize) -> Option<&str> {
    // Pi app sends have exactly one text block, even when empty, followed by
    // attachments that the default read can represent as text placeholders.
    if part_index != 0 {
        return None;
    }
    let text = text_part(message["message"]["content"].as_array()?.first()?)?;
    if text.is_empty()
        || text.starts_with("[media not shown: ")
        || text.starts_with("[Image: original ")
    {
        return None;
    }
    Some(text)
}

pub struct VerifiedUserMessage {
    pub mid: String,
    pub words: VerifiedWords,
}

#[cfg(test)]
fn validate_row(
    reply: TagReadReply,
    plan: &Value,
    profile: Option<&str>,
) -> Result<VerifiedWords, ErrorBody> {
    Ok(verify_user_message(&reply, plan, profile)?.words)
}

pub fn verify_user_message(
    reply: &TagReadReply,
    plan: &Value,
    profile: Option<&str>,
) -> Result<VerifiedUserMessage, ErrorBody> {
    if reply.host {
        return Err(refusal("attest_host_written"));
    }
    let entry = &reply.entry;
    // The row's sender must be one the plan marks as carrying a person's own
    // messages (the apps' module), whichever module that is.
    let person = entry.sender.as_deref().is_some_and(|sender| {
        plan["senders"].as_array().is_some_and(|senders| {
            senders.iter().any(|candidate| {
                candidate["person"] == true
                    && candidate["module"].as_str().is_some_and(|module| {
                        prefrontal_core::identity::same_module(module, sender)
                    })
            })
        })
    });
    let message = &entry.message;
    let profile = row_profile(reply, profile)?;
    if !person || entry.role.as_deref() != Some("user") {
        return Err(refusal("attest_not_person_message"));
    }
    if entry.notice
        || entry.speaks_for.is_some()
        || !entry.notices.is_empty()
        || ["notice", "speaks_for"]
            .iter()
            .any(|mark| message.get(mark).is_some())
    {
        return Err(refusal("attest_marked_message"));
    }
    let message_id = entry
        .client_message_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| refusal("attest_client_message_id_missing"));
    let part_index = usize::try_from(reply.part).map_err(|_| refusal("attest_not_text"))?;
    if !entry.host_frames().is_empty() {
        // A merged read row may not have one app message ID. Only a verified
        // part of a frame list can use its own transcript ID instead.
        let client_id = if entry.host_frames.is_some() && entry.client_message_id.is_none() {
            None
        } else {
            Some(message_id?)
        };
        let frame = person_words_in_host_frames(entry)
            .into_iter()
            .find(|frame| frame.fact.part == reply.part)
            .ok_or_else(|| refusal("attest_not_text"))?;
        let mid = if entry.host_frames.is_some() {
            frame.part_message_id(entry.ordinal)
        } else {
            frame.mid
        };
        return Ok(VerifiedUserMessage {
            words: VerifiedWords::UserMessage {
                message_id: client_id.unwrap_or(&mid).to_owned(),
                part_index,
                text: frame.words,
            },
            mid,
        });
    }
    let message_id = message_id?.to_owned();
    let text = tag_text(message, part_index, profile).ok_or_else(|| refusal("attest_not_text"))?;
    Ok(VerifiedUserMessage {
        mid: entry.mid.clone(),
        words: VerifiedWords::UserMessage {
            message_id,
            part_index,
            text,
        },
    })
}

/// The serializer profile of the answered row. A message that was closed holds
/// Model Runner's schema whichever harness runs the chat, and the answer then
/// says so. A schema this build doesn't know is unreadable: read with another
/// one, it could quote the wrong words.
fn row_profile<'a>(
    reply: &TagReadReply,
    profile: Option<&'a str>,
) -> Result<Option<&'a str>, ErrorBody> {
    match reply.row_shape.as_deref() {
        None => Ok(profile),
        Some(row_shapes::BROCA) => Ok(Some(OWNED_BROCA)),
        Some(_) => Err(refusal("attest_runner_reply_invalid")),
    }
}

/// The text of the part the tag names, or `None` when it has none to quote.
pub fn answered_text(reply: &TagReadReply, profile: Option<&str>) -> Option<String> {
    tag_text(
        &reply.entry.message,
        usize::try_from(reply.part).ok()?,
        row_profile(reply, profile).ok()?,
    )
}

fn tag_text(message: &Value, part_index: usize, profile: Option<&str>) -> Option<String> {
    match profile {
        Some(OPENCODE_V2) => opencode_v2_user_text(message, part_index),
        Some(PI) => pi_user_text(message, part_index).map(str::to_owned),
        Some(GEMINI_STEPS) => gemini_user_text(message, part_index).map(str::to_owned),
        _ => match (message.get("parts"), message.get("content")) {
            // A runner's string content is one text part, numbered zero.
            (None, Some(Value::String(text))) if part_index == 0 => Some(text.clone()),
            (parts, content) => parts
                .or(content)
                .and_then(Value::as_array)
                .and_then(|parts| parts.get(part_index))
                .and_then(text_part)
                .map(str::to_owned),
        },
    }
}

pub async fn resolve_tag(
    tag: u64,
    call_key: Option<&str>,
    port: Option<&dyn TagReadPort>,
) -> Result<VerifiedWords, ErrorBody> {
    Ok(resolve_user_message(tag, call_key, port).await?.words)
}

pub async fn resolve_user_message(
    tag: u64,
    call_key: Option<&str>,
    port: Option<&dyn TagReadPort>,
) -> Result<VerifiedUserMessage, ErrorBody> {
    let port = port.ok_or_else(|| refusal("attest_plugin_no_runner"))?;
    let reply = read_tag(tag, call_key, port).await?;
    verify_user_message(&reply, port.plan(), port.serializer_profile())
}

pub async fn read_tag(
    tag: u64,
    call_key: Option<&str>,
    port: &dyn TagReadPort,
) -> Result<TagReadReply, ErrorBody> {
    let request = tag_read_request(tag, call_key, port.description())?;
    let code = match port.read_tag(request.clone()).await {
        Ok(reply) => return Ok(reply),
        Err(error) => match error.code.as_str() {
            "unknown_call" => "attest_unknown_call",
            "unknown_tag" => {
                // Check whether the tag exists in history without using its contents.
                // Attestation can only cite messages shown to the citing call.
                if crate::runner_head::declares_group(port.description(), TAG_READ_HISTORY)
                    && port
                        .read_tag(request.with_window(TagWindow::History))
                        .await
                        .is_ok()
                {
                    "attest_tag_outside_window"
                } else {
                    "attest_unknown_tag"
                }
            }
            SEALED_PART_UNREADABLE if !part_may_open_later(&error) => "attest_message_unreadable",
            _ => "attest_runner_unavailable",
        },
    };
    Err(refusal(code))
}

/// A missing key or a failed disk read can pass; a lost or damaged part can't.
fn part_may_open_later(error: &ErrorBody) -> bool {
    error
        .detail
        .as_ref()
        .and_then(|detail| detail["reason"].as_str())
        .is_none_or(|reason| matches!(reason, "key_unavailable" | "io"))
}

pub fn tag_read_request(
    tag: u64,
    call_key: Option<&str>,
    description: &Value,
) -> Result<TagReadRequest, ErrorBody> {
    if !declares_tag_read(description) {
        return Err(refusal("attest_tag_read_unsupported"));
    }
    let call_key = call_key
        .filter(|key| !key.is_empty())
        .ok_or_else(|| refusal("attest_call_key_required"))?;
    Ok(TagReadRequest::new(tag, call_key))
}

pub async fn resolve(
    store: &AlfonsoCoreStore,
    sender_session: &str,
    sender_agent: Option<&str>,
    refs: &[AttestationRef],
    call_key: Option<&str>,
    port: Option<&dyn TagReadPort>,
) -> Result<Vec<VerifiedWords>, ErrorBody> {
    let mut words = Vec::with_capacity(refs.len());
    for reference in refs {
        match reference {
            AttestationRef::Ask { ask, entries } => words.extend(
                store
                    .resolve_ask_attestation(ask, entries, sender_session, sender_agent)
                    .map_err(|_| refusal("attest_store_unavailable"))?
                    .map_err(refusal)?,
            ),
            AttestationRef::UserMessage { user_message } => {
                words.push(resolve_tag(user_message.tag, call_key, port).await?);
            }
        }
    }
    Ok(words)
}

/// Check that every reference has a resolution in order, with no leftover entries.
pub fn matches_resolved_words(refs: &[AttestationRef], words: &[VerifiedWords]) -> bool {
    check_resolved_words(refs, words).is_ok()
}

#[derive(Debug, PartialEq, Eq)]
pub enum ResolvedWordsError {
    Missing { reference_index: usize },
    Mismatch { reference_index: usize },
    Extra { word_index: usize },
}

impl std::fmt::Display for ResolvedWordsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing { reference_index } => {
                write!(f, "attest[{reference_index}]: missing_verified_words")
            }
            Self::Mismatch { reference_index } => {
                write!(f, "attest[{reference_index}]: mismatched_verified_words")
            }
            Self::Extra { word_index } => {
                write!(f, "verified[{word_index}]: unexpected_verified_words")
            }
        }
    }
}

/// Report the first reference that cannot extend any matching prefix, or the first leftover word.
pub fn check_resolved_words(
    refs: &[AttestationRef],
    words: &[VerifiedWords],
) -> Result<(), ResolvedWordsError> {
    if refs.iter().any(
        |reference| matches!(reference, AttestationRef::Ask { entries, .. } if !entries.is_empty()),
    ) || words.iter().any(|word| {
        matches!(
            word,
            VerifiedWords::Ask {
                clarification_count: Some(_),
                ..
            } | VerifiedWords::AskClarification {
                entry_number: Some(_),
                ..
            }
        )
    }) {
        return check_selected_words(refs, words);
    }
    check_legacy_words(refs, words)
}

fn check_selected_words(
    refs: &[AttestationRef],
    words: &[VerifiedWords],
) -> Result<(), ResolvedWordsError> {
    let mut word_index = 0;
    for (reference_index, reference) in refs.iter().enumerate() {
        let mismatch = ResolvedWordsError::Mismatch { reference_index };
        let missing = || ResolvedWordsError::Missing { reference_index };
        let word = words.get(word_index).ok_or_else(missing)?;
        match reference {
            AttestationRef::Ask { ask, entries } => {
                if matches!(word, VerifiedWords::Ask { ask_id, clarification_count: Some(_), .. } if ask_id == ask)
                {
                    word_index += 1;
                } else if entries.is_empty() {
                    return Err(mismatch);
                }
                for number in entries.iter().collect::<BTreeSet<_>>() {
                    let word = words.get(word_index).ok_or_else(missing)?;
                    if !matches!(word, VerifiedWords::AskClarification { ask_id, entry_number: Some(entry), .. } if ask_id == ask && entry == number)
                    {
                        return Err(mismatch);
                    }
                    word_index += 1;
                }
            }
            AttestationRef::UserMessage { .. }
                if matches!(word, VerifiedWords::UserMessage { .. }) =>
            {
                word_index += 1;
            }
            AttestationRef::UserMessage { .. } => return Err(mismatch),
        }
    }
    if word_index == words.len() {
        Ok(())
    } else {
        Err(ResolvedWordsError::Extra { word_index })
    }
}

fn check_legacy_words(
    refs: &[AttestationRef],
    words: &[VerifiedWords],
) -> Result<(), ResolvedWordsError> {
    let mut reachable = vec![false; words.len() + 1];
    reachable[0] = true;
    for (reference_index, reference) in refs.iter().enumerate() {
        let mut next = vec![false; words.len() + 1];
        for (index, word) in words.iter().enumerate() {
            if matches!((reference, word), (AttestationRef::Ask { ask, .. }, VerifiedWords::AskClarification { ask_id, .. }) if ask == ask_id)
            {
                // A clarification can start this reference or extend its answer
                // or clarifications. Keep both choices for repeated ask IDs.
                next[index + 1] = reachable[index] || next[index];
            } else {
                next[index + 1] = reachable[index]
                    && match (reference, word) {
                        (AttestationRef::Ask { ask, .. }, VerifiedWords::Ask { ask_id, .. }) => {
                            ask == ask_id
                        }
                        (AttestationRef::UserMessage { .. }, VerifiedWords::UserMessage { .. }) => {
                            true
                        }
                        _ => false,
                    };
            }
        }
        if !next.iter().any(|offset| *offset) {
            return Err(if reachable[words.len()] {
                ResolvedWordsError::Missing { reference_index }
            } else {
                ResolvedWordsError::Mismatch { reference_index }
            });
        }
        reachable = next;
    }
    if reachable[words.len()] {
        Ok(())
    } else {
        Err(ResolvedWordsError::Extra {
            word_index: reachable.iter().rposition(|offset| *offset).unwrap(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Mutex;

    #[test]
    fn attestation_matching_checks_exact_selected_entry_numbers() {
        let ask = |entries| AttestationRef::Ask {
            ask: "selected".into(),
            entries,
        };
        let clarification = |number| VerifiedWords::AskClarification {
            ask_id: "selected".into(),
            entry_number: Some(number),
            question: "Proceed?".into(),
            text: "User clarification.".into(),
            clarified_at: 2000,
            channel: None,
        };
        let answer = VerifiedWords::Ask {
            ask_id: "selected".into(),
            question: "Proceed?".into(),
            options: vec![],
            form_answers: None,
            clarification_count: Some(3),
            answer: "Yes".into(),
            answered_at: 3000,
            channel: None,
        };
        assert!(matches_resolved_words(
            &[ask(vec![4, 2, 4])],
            &[answer.clone(), clarification(2), clarification(4)]
        ));
        assert!(matches_resolved_words(&[ask(vec![4])], &[clarification(4)]));
        assert!(!matches_resolved_words(
            &[ask(vec![4])],
            &[clarification(2)]
        ));
        assert!(!matches_resolved_words(&[ask(vec![4])], &[answer.clone()]));
        assert!(!matches_resolved_words(
            &[ask(vec![])],
            &[answer, clarification(4)]
        ));
    }

    #[test]
    fn attest_resolution_matches_expanded_and_repeated_ask_references() {
        let ask = |id: &str| AttestationRef::Ask {
            ask: id.into(),
            entries: vec![],
        };
        let clarification = |id: &str, at| VerifiedWords::AskClarification {
            ask_id: id.into(),
            entry_number: None,
            question: "Which scope?".into(),
            text: "More detail?".into(),
            clarified_at: at,
            channel: None,
        };
        let user_ref = AttestationRef::UserMessage {
            user_message: prefrontal_core::attestation::TaggedMessage { tag: 42 },
        };
        let user_words = VerifiedWords::UserMessage {
            message_id: "app-message".into(),
            part_index: 0,
            text: "Exact words".into(),
        };
        let answer = VerifiedWords::Ask {
            ask_id: "answered".into(),
            question: "Proceed?".into(),
            options: vec![],
            form_answers: None,
            clarification_count: None,
            answer: "Yes".into(),
            answered_at: 3000,
            channel: Some(prefrontal_core::attestation::AnswerChannel::Phone),
        };
        assert!(matches_resolved_words(
            &[ask("a"), user_ref.clone(), ask("answered")],
            &[
                clarification("a", 1000),
                clarification("a", 2000),
                user_words.clone(),
                answer.clone()
            ]
        ));
        assert!(matches_resolved_words(
            &[ask("a"), ask("a")],
            &[
                clarification("a", 1000),
                clarification("a", 2000),
                clarification("a", 1000),
                clarification("a", 2000)
            ]
        ));
        assert!(matches_resolved_words(
            &[ask("a"), ask("answered"), ask("a")],
            &[
                clarification("a", 1000),
                clarification("a", 2000),
                answer.clone(),
                clarification("a", 1000),
                clarification("a", 2000)
            ]
        ));
        assert!(matches_resolved_words(
            &[ask("answered"), ask("answered")],
            &[answer.clone(), answer.clone()]
        ));
        assert!(matches_resolved_words(
            &[ask("answered"), ask("answered"), user_ref.clone()],
            &[
                answer.clone(),
                clarification("answered", 1000),
                clarification("answered", 2000),
                user_words.clone(),
            ],
        ));
        assert!(matches_resolved_words(&[], &[]));

        for (refs, words) in [
            (
                vec![ask("a"), ask("missing")],
                vec![clarification("a", 1000), clarification("a", 2000)],
            ),
            (vec![ask("a"), ask("a")], vec![clarification("a", 1000)]),
            (
                vec![ask("a")],
                vec![clarification("a", 1000), clarification("extra", 2000)],
            ),
            (vec![ask("a")], vec![clarification("wrong", 1000)]),
            (
                vec![ask("answered")],
                vec![answer.clone(), clarification("wrong", 1000)],
            ),
            (
                vec![ask("answered")],
                vec![clarification("answered", 1000), answer.clone()],
            ),
            (vec![ask("answered")], vec![answer.clone(), answer.clone()]),
            (
                vec![ask("a"), user_ref.clone()],
                vec![user_words.clone(), clarification("a", 1000)],
            ),
            (
                vec![user_ref.clone(), user_ref.clone()],
                vec![user_words.clone()],
            ),
            (vec![user_ref], vec![user_words.clone(), user_words]),
            (vec![], vec![answer]),
            (vec![ask("a")], vec![]),
        ] {
            assert!(
                !matches_resolved_words(&refs, &words),
                "{refs:?}: {words:?}"
            );
        }
    }

    fn tag_sample() -> Value {
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("tag-read.json").unwrap())
            .unwrap()
    }

    #[test]
    fn template_datetime_notice_cannot_attest_person_words() {
        let sample: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
        ))
        .unwrap();
        let page: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(sample).unwrap();
        let entry = page.messages.into_iter().next().unwrap();
        assert!(entry.notice);
        assert_eq!(entry.message["text"], "Now: Wed 18 Nov 22:52Z");
        let error = validate_row(
            TagReadReply::new(entry, 0),
            &json!({"senders":[{"module":"prefrontal-core", "person":true}]}),
            Some(OPENCODE_V2),
        )
        .unwrap_err();
        assert_eq!(error.code, "attest_marked_message");
    }

    #[test]
    fn broca_read_role_tag_attestation_rows() {
        use crate::broca_read_role_samples as samples;
        for (name, answer) in samples::reads() {
            for value in [answer.clone(), samples::without_roles(answer)] {
                for row in value["messages"].as_array().unwrap() {
                    let entry = serde_json::from_value(row.clone()).unwrap();
                    let reply = TagReadReply::new(entry, 0);
                    assert_eq!(reply.entry.role.as_deref(), row["role"].as_str(), "{name}");
                    assert_eq!(
                        validate_row(reply, &json!({"senders":[]}), Some(OWNED_BROCA))
                            .unwrap_err()
                            .code,
                        "attest_not_person_message",
                        "an envelope role alone does not prove a person's words: {name}"
                    );
                }
            }
        }
    }

    #[test]
    fn broca_send_ids_tag_read_rows_do_not_gain_person_attribution() {
        use crate::broca_send_ids_samples as samples;
        for name in samples::READS {
            let mut decoded = Vec::new();
            for version in ["before", "after"] {
                let raw = samples::body(version, name);
                let page: cortexkit_role_llm_runner::read::ReadPage =
                    serde_json::from_value(raw.clone()).unwrap();
                let mut entries = Vec::new();
                for (index, entry) in page.messages.into_iter().enumerate() {
                    let mut decoded = serde_json::to_value(&entry).unwrap();
                    // The contract retains unknown extensions without assigning meaning.
                    assert_eq!(
                        decoded.get("send_id"),
                        raw["messages"][index].get("send_id")
                    );
                    decoded.as_object_mut().unwrap().remove("send_id");
                    entries.push(decoded);
                    let error = validate_row(
                        TagReadReply::new(entry, 0),
                        &json!({"senders":[]}),
                        Some(OWNED_BROCA),
                    )
                    .unwrap_err();
                    assert_eq!(error.code, "attest_not_person_message", "{version}/{name}");
                }
                assert_eq!(entries.len(), 15);
                assert!(entries.iter().all(|entry| entry.get("send_id").is_none()));
                decoded.push(entries);
            }
            assert_eq!(decoded[0], decoded[1], "{name}");
        }
    }

    #[tokio::test]
    async fn broca_contract_named_speaker_tag_read_cannot_attest_an_agents_words() {
        let value: Value = cortexkit_role_llm_runner::wire::read_reply(include_bytes!(
            "../../../test-vectors/broca-speaks-for-name-v1/named-marks-read.json"
        ))
        .unwrap();
        let page: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(value.clone()).unwrap();
        let entry = &page.messages[1];
        assert_eq!(entry.mid, "m1");
        assert!(entry.notice);
        assert_eq!(entry.speaks_for.as_ref().unwrap().agent_id, "agent-a");
        assert_eq!(value["messages"][1]["speaks_for"]["name"], "Ada");

        // Even a sender allowed to relay a person's words cannot attest an
        // agent's marked input. Check each mark separately as well as together.
        for (notice, speaks_for) in [(true, true), (true, false), (false, true)] {
            let mut fake = Fake::new();
            fake.entry = entry.clone();
            fake.entry.notice = notice;
            if !speaks_for {
                fake.entry.speaks_for = None;
            }
            fake.plan = json!({"senders":[{"module":prefrontal_core::MODULE_ID, "person":true}]});
            let error = resolve_tag(7, Some("named-speaker-call"), Some(&fake))
                .await
                .unwrap_err();
            assert_eq!(error.code, "attest_marked_message");
            let calls = fake.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0]["tag"], 7);
            assert_eq!(calls[0]["call_key"], "named-speaker-call");
        }
    }

    struct Fake {
        description: Value,
        plan: Value,
        entry: cortexkit_role_llm_runner::read::ReadMessage,
        part: u32,
        host: bool,
        error: Option<&'static str>,
        history_error: Option<&'static str>,
        calls: Mutex<Vec<Value>>,
    }
    impl Fake {
        fn new() -> Self {
            let sample = tag_sample();
            let mut answer: TagReadReply =
                serde_json::from_value(sample["answer"].clone()).unwrap();
            // The published sample has no sender. Core requires an explicit app
            // sender in addition to the sample's user role and app message id.
            answer.entry.sender = Some("occipital".into());
            Self {
                description: json!({"capabilities":["tag_read","message_senders","message_marks","client_message_id","read_display_facts"]}),
                plan: json!({"senders":[{"module":"occipital","person":true}]}),
                entry: answer.entry,
                part: answer.part,
                host: answer.host,
                error: None,
                history_error: None,
                calls: Mutex::new(Vec::new()),
            }
        }
    }
    #[async_trait]
    impl TagReadPort for Fake {
        fn description(&self) -> &Value {
            &self.description
        }
        fn plan(&self) -> &Value {
            &self.plan
        }
        async fn read_tag(&self, request: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
            let request = serde_json::to_value(request).unwrap();
            let error = if request["window"] == "history" {
                self.history_error
            } else {
                self.error
            };
            self.calls.lock().unwrap().push(request);
            if let Some(error) = error {
                return Err(ErrorBody::new(error, "fake"));
            }
            Ok(TagReadReply::new(self.entry.clone(), self.part).with_host(self.host))
        }
    }

    #[tokio::test]
    async fn reader_0854_numbers_unknown_is_a_tag_refusal_not_a_transport_error() {
        struct RefusedTag(Fake);
        #[async_trait]
        impl TagReadPort for RefusedTag {
            fn description(&self) -> &Value {
                &self.0.description
            }
            fn plan(&self) -> &Value {
                &self.0.plan
            }
            async fn read_tag(&self, _: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
                let body: ErrorBody = serde_json::from_value(
                    crate::llm_runner_consumer::reader_0854_tests::sample("unknown_tag"),
                )
                .unwrap();
                Err(crate::runner_head::call_error(
                    "session.tag_read",
                    subc_client_rs::CallError::Module(body),
                ))
            }
        }
        let error = resolve_tag(7, Some("call-7"), Some(&RefusedTag(Fake::new())))
            .await
            .unwrap_err();
        assert_eq!(error.code, "attest_unknown_tag");
        assert_eq!(error.message, "Your runner has no message with this tag number. Check the tag in your context and send again. Nothing was sent.");
        assert!(!error.message.contains("try again in a moment"));
    }

    #[tokio::test]
    async fn attest_tag_refuses_history_only_tag_as_outside_window() {
        let mut fake = Fake::new();
        fake.description["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!("tag_read_history"));
        fake.error = Some("unknown_tag");

        let error = resolve_tag(7, Some("call-7"), Some(&fake))
            .await
            .unwrap_err();
        assert_eq!(error.code, "attest_tag_outside_window");
        assert_eq!(
            *fake.calls.lock().unwrap(),
            [
                json!({"tag":7,"call_key":"call-7"}),
                json!({"tag":7,"call_key":"call-7","window":"history"}),
            ]
        );
    }

    #[tokio::test]
    async fn attest_tag_keeps_unknown_tag_when_history_does_not_find_it() {
        for history_error in ["unknown_tag", "runner_busy"] {
            let mut fake = Fake::new();
            fake.description["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("tag_read_history"));
            fake.error = Some("unknown_tag");
            fake.history_error = Some(history_error);

            let error = resolve_tag(7, Some("call-7"), Some(&fake))
                .await
                .unwrap_err();
            assert_eq!(error.code, "attest_unknown_tag");
            assert_eq!(
                *fake.calls.lock().unwrap(),
                [
                    json!({"tag":7,"call_key":"call-7"}),
                    json!({"tag":7,"call_key":"call-7","window":"history"}),
                ]
            );
        }
    }

    #[tokio::test]
    async fn attest_tag_uses_exact_call_key_and_app_id_not_runner_mid() {
        let fake = Fake::new();
        let sample = tag_sample();
        let request: TagReadRequest = serde_json::from_value(sample["request"].clone()).unwrap();
        let words = resolve_tag(request.tag, Some(&request.call_key), Some(&fake))
            .await
            .unwrap();
        assert_eq!(*fake.calls.lock().unwrap(), [sample["request"].clone()]);
        assert!(
            matches!(&words, VerifiedWords::UserMessage { message_id, part_index: 1, text } if message_id == "app-message-7" && text == "the person's words")
        );
        let stored = serde_json::to_string(&words).unwrap();
        let snapshot = serde_json::from_str(&stored).unwrap();
        let rendered = prefrontal_core::attestation::render_verified_words(&[snapshot]);
        assert!(rendered.contains("the person&apos;s words"));
        assert!(rendered.contains("app-message-7"));
        assert!(!rendered.contains("original-message"));
        assert!(!rendered.contains("earlier part"));
    }

    #[test]
    fn pi_photo_display_recording_checksums_are_pinned() {
        use sha2::{Digest, Sha256};
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/pi-photo-display-v2");
        let manifest = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(manifest.as_bytes())),
            "f20a92a14e8b6055b27e6cd7539ee4a5e10cc58a361ab34d4822d94986ea1912"
        );
        assert_eq!(manifest.lines().count(), 5);
        for line in manifest.lines() {
            let (expected, name) = line.split_once("  ").unwrap();
            assert_eq!(
                format!(
                    "{:x}",
                    Sha256::digest(std::fs::read(root.join(name)).unwrap())
                ),
                expected,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn attest_tag_accepts_content_array_without_substituting_another_part() {
        let mut fake = Fake::new();
        let parts = fake
            .entry
            .message
            .as_object_mut()
            .unwrap()
            .remove("parts")
            .unwrap();
        fake.entry.message["content"] = parts;
        let words = resolve_tag(7, Some("call-before-undo"), Some(&fake))
            .await
            .unwrap();
        assert!(
            matches!(words, VerifiedWords::UserMessage { part_index: 1, text, .. } if text == "the person's words")
        );
    }

    #[test]
    fn host_parts_0846_tag_read_decode_and_attestation_characterization() {
        use crate::test_support::host_parts as samples;

        let sample = samples::case(4);
        let entry = serde_json::from_value(sample["read"].clone()).unwrap();
        let answer = TagReadReply::new(entry, 0).with_host_code(
            sample["read"]["host_parts"][0]["host_code"]
                .as_str()
                .unwrap(),
        );
        let wire = serde_json::to_value(&answer).unwrap();
        let decoded: TagReadReply = serde_json::from_value(wire).unwrap();
        assert!(decoded.host);
        assert_eq!(decoded.host_code.as_deref(), Some("server_fallback"));
        assert_eq!(decoded.entry.message, sample["read"]["message"]);
        let error = validate_row(decoded, &json!({}), None).unwrap_err();
        assert_eq!(error.code, "attest_host_written");
        assert!(!error.message.contains(&samples::marker(4)));
    }

    #[tokio::test]
    async fn thalamus_host_rows_v2_tag_read_refuses_host_written() {
        use crate::llm_runner_consumer::synthetic_host_codes_0848_tests as samples;

        struct RecordedAnswer {
            answer: Value,
            description: Value,
            plan: Value,
        }
        #[async_trait]
        impl TagReadPort for RecordedAnswer {
            fn description(&self) -> &Value {
                &self.description
            }
            fn plan(&self) -> &Value {
                &self.plan
            }
            async fn read_tag(&self, request: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
                assert_eq!(request.tag, 7);
                assert_eq!(request.call_key, "recorded-citation");
                Ok(serde_json::from_value(self.answer.clone()).unwrap())
            }
        }
        for (code, _, answer, _) in samples::thalamus_host_rows_v2() {
            let decoded: TagReadReply = serde_json::from_value(answer.clone()).unwrap();
            assert!(decoded.host, "{code}");
            assert_eq!(decoded.host_code.as_deref(), Some(code));
            let port = RecordedAnswer {
                answer: answer.clone(),
                description: json!({"capabilities":["tag_read", "message_senders", "message_marks", "client_message_id", "read_display_facts"]}),
                plan: json!({}),
            };
            let error = resolve_tag(7, Some("recorded-citation"), Some(&port))
                .await
                .unwrap_err();
            assert_eq!(error.code, "attest_host_written", "{code}");
            assert!(!error
                .message
                .contains(answer["entry"]["message"]["text"].as_str().unwrap()));
        }
    }

    #[tokio::test]
    async fn synthetic_host_codes_0848_tag_read_refuses_native_answer_as_host_written() {
        use crate::llm_runner_consumer::synthetic_host_codes_0848_tests as samples;

        let sample = samples::sample();
        let answer = sample["tag_read_answers"][0]["answer"].clone();
        let decoded: TagReadReply = serde_json::from_value(answer.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(&decoded).unwrap()["entry"]["message"],
            answer["entry"]["message"]
        );
        assert_eq!(decoded.entry.role.as_deref(), Some("synthetic"));
        assert!(decoded.host);
        assert_eq!(
            decoded.host_code.as_deref(),
            Some("continued_after_interruption")
        );
        let error = validate_row(decoded, &json!({}), Some(OPENCODE_V2)).unwrap_err();
        assert_eq!(error.code, "attest_host_written");
        assert!(!error
            .message
            .contains(answer["entry"]["message"]["text"].as_str().unwrap()));

        struct NativeAnswer {
            answer: Value,
            description: Value,
            plan: Value,
            calls: Mutex<Vec<Value>>,
        }
        #[async_trait]
        impl TagReadPort for NativeAnswer {
            fn description(&self) -> &Value {
                &self.description
            }
            fn plan(&self) -> &Value {
                &self.plan
            }
            async fn read_tag(&self, request: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
                self.calls
                    .lock()
                    .unwrap()
                    .push(serde_json::to_value(request).unwrap());
                Ok(serde_json::from_value(self.answer.clone()).unwrap())
            }
        }
        let port = NativeAnswer {
            answer,
            description: json!({"capabilities": [
                "tag_read", "message_senders", "message_marks", "client_message_id", "read_display_facts"
            ]}),
            plan: json!({}),
            calls: Mutex::new(Vec::new()),
        };
        let error = resolve_tag(7, Some("synthetic-citation"), Some(&port))
            .await
            .unwrap_err();
        assert_eq!(error.code, "attest_host_written");
        assert_eq!(
            *port.calls.lock().unwrap(),
            vec![json!({"tag": 7, "call_key": "synthetic-citation"})]
        );
    }

    #[test]
    fn synthetic_host_codes_0848_non_person_roles_refused_even_without_host_marks() {
        use crate::llm_runner_consumer::synthetic_host_codes_0848_tests as samples;

        let sample = samples::sample();
        let plan = json!({"senders": [{"module": "person-app", "person": true}]});
        for entry in [
            &sample["cases"][0]["read"],
            &sample["invalid_cases"][0]["read"],
        ] {
            let marked = TagReadReply::new(serde_json::from_value(entry.clone()).unwrap(), 0)
                .with_host_code("continued_after_interruption");
            assert_eq!(
                validate_row(marked, &plan, Some(OPENCODE_V2))
                    .unwrap_err()
                    .code,
                "attest_host_written"
            );

            // Isolate the role guard: make the entry otherwise eligible as a
            // person's text and remove all host marks from this derived input.
            let mut unmarked = entry.clone();
            unmarked.as_object_mut().unwrap().remove("host_parts");
            unmarked["sender"] = json!("person-app");
            unmarked["client_message_id"] = json!("person-message");
            unmarked["message"]["parts"] =
                json!([{"type": "text", "text": entry["message"]["text"]}]);
            let answer =
                TagReadReply::new(serde_json::from_value(unmarked).unwrap(), 0).with_host(false);
            assert!(!answer.host);
            assert_eq!(
                validate_row(answer, &plan, Some(OPENCODE_V2))
                    .unwrap_err()
                    .code,
                "attest_not_person_message"
            );
        }
    }

    fn host_parts_sample() -> Value {
        serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("display-host-parts.json").unwrap(),
        )
        .unwrap()
    }

    fn fake_for_host_parts_answer(value: &Value) -> Fake {
        let mut answer: TagReadReply = serde_json::from_value(value.clone()).unwrap();
        // The vectors isolate part origin; app provenance is core's additional
        // requirement, so supply it for the otherwise unchanged mixed entry.
        answer.entry.sender = Some("occipital".into());
        answer.entry.client_message_id = Some("app-mixed-entry".into());
        if answer.entry.role.is_none() {
            answer.entry.role = Some("user".into());
        }
        let mut fake = Fake::new();
        fake.entry = answer.entry;
        fake.part = answer.part;
        fake.host = answer.host;
        fake
    }

    #[tokio::test]
    async fn attest_tag_quotes_only_resolved_user_part_in_published_mixed_entry() {
        let sample = host_parts_sample();
        let case = &sample["tag_read_answers"][1];
        let fake = fake_for_host_parts_answer(&case["answer"]);
        let words = resolve_tag(7, Some("mixed-entry-call"), Some(&fake))
            .await
            .unwrap();
        assert!(matches!(
            &words,
            VerifiedWords::UserMessage { message_id, part_index: 1, text }
                if message_id == "app-mixed-entry" && text == "Please continue with the summary."
        ));
        assert_eq!(
            serde_json::to_value(&words).unwrap()["text"],
            case["person_words"]
        );
        let stored = serde_json::to_string(&words).unwrap();
        let snapshot = serde_json::from_str(&stored).unwrap();
        let rendered = prefrontal_core::attestation::render_verified_words(&[snapshot]);
        assert!(rendered.contains("Please continue with the summary."));
        assert!(!rendered.contains("Request interrupted"));
    }

    #[tokio::test]
    async fn attest_tag_refuses_host_part_in_published_mixed_entry() {
        let sample = host_parts_sample();
        for index in [0, 2] {
            let case = &sample["tag_read_answers"][index];
            assert!(case["person_words"].is_null());
            let fake = fake_for_host_parts_answer(&case["answer"]);
            let error = resolve_tag(7, Some("mixed-entry-call"), Some(&fake))
                .await
                .unwrap_err();
            assert_eq!(error.code, "attest_host_written", "{}", case["name"]);
            assert_eq!(
                error.message,
                "The cited text was written by your runner, not the user (an interrupt marker, for example), so core can't present it as the user's words. Cite the user's own words instead. Nothing was sent."
            );
        }
    }

    #[tokio::test]
    async fn attest_tag_refuses_plugin_unknown_tag_unknown_call_and_unsupported_runner() {
        assert_eq!(
            resolve_tag(1, Some("key"), None).await.unwrap_err().code,
            "attest_plugin_no_runner"
        );
        for (runner, expected) in [
            ("unknown_call", "attest_unknown_call"),
            ("unknown_tag", "attest_unknown_tag"),
        ] {
            let mut fake = Fake::new();
            fake.error = Some(runner);
            assert_eq!(
                resolve_tag(1, Some("key"), Some(&fake))
                    .await
                    .unwrap_err()
                    .code,
                expected
            );
            assert_eq!(
                *fake.calls.lock().unwrap(),
                [json!({"tag":1,"call_key":"key"})]
            );
        }
        for missing in [
            "tag_read",
            "message_senders",
            "message_marks",
            "client_message_id",
            "read_display_facts",
        ] {
            let mut fake = Fake::new();
            fake.description["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != missing);
            assert_eq!(
                resolve_tag(1, Some("key"), Some(&fake))
                    .await
                    .unwrap_err()
                    .code,
                "attest_tag_read_unsupported"
            );
            assert!(fake.calls.lock().unwrap().is_empty());
        }
        let fake = Fake::new();
        assert_eq!(
            resolve_tag(1, None, Some(&fake)).await.unwrap_err().code,
            "attest_call_key_required"
        );
        assert!(fake.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn attest_tag_refuses_non_person_marked_and_unidentified_rows() {
        use cortexkit_role_llm_runner::message_marks::SpeaksFor;
        for (case, expected) in [
            ("sender", "attest_not_person_message"),
            ("no_sender", "attest_not_person_message"),
            ("notice", "attest_marked_message"),
            ("speaks_for", "attest_marked_message"),
            ("client_message_id", "attest_client_message_id_missing"),
            ("send_id_only", "attest_client_message_id_missing"),
            ("role", "attest_not_person_message"),
            ("plan_person", "attest_not_person_message"),
            ("part_notice", "attest_not_text"),
            ("part_nontext", "attest_not_text"),
            ("unknown_part", "attest_not_text"),
        ] {
            let mut fake = Fake::new();
            match case {
                "sender" => fake.entry.sender = Some("agent".into()),
                "no_sender" => fake.entry.sender = None,
                "notice" => fake.entry.notice = true,
                "speaks_for" => fake.entry.speaks_for = Some(SpeaksFor::new("other")),
                "client_message_id" => fake.entry.client_message_id = None,
                "send_id_only" => {
                    fake.entry.client_message_id = None;
                    fake.entry.send_id = Some("occipital-generated-send".into());
                }
                "role" => fake.entry.role = Some("assistant".into()),
                "plan_person" => fake.plan["senders"][0]["person"] = json!(false),
                "part_notice" => fake.entry.message["parts"][1]["notice"] = json!(true),
                "part_nontext" => fake.entry.message["parts"][1]["type"] = json!("image"),
                "unknown_part" => fake.part = 99,
                _ => unreachable!(),
            }
            assert_eq!(
                resolve_tag(1, Some("key"), Some(&fake))
                    .await
                    .unwrap_err()
                    .code,
                expected,
                "{case}"
            );
        }
    }
}
