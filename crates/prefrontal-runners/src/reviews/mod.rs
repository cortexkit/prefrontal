//! Reviews: durable notes the user pins to a file or a diff, read and answered
//! by agents (the `review` tool, [`tool`]) and the Alfonso apps (the
//! `review.*` operations here, served on operator routes only).
//!
//! A review is with one agent and holds rounds: each round is a version of
//! the subject (a file's sha256, a diff's head commit) and the notes made on
//! it. A note is anchored as its writer anchored it; core stores the anchor
//! as written and never re-anchors. A diff round's range is read once when the
//! round is created and stored as an artifact, which `review.diff` pages.
//!
//! Request fields are capped in UTF-8 bytes; an over-cap field is refused
//! `too_large` with detail `{field, limit}` (a note in `notes` also gets `part`
//! and `index`). File copies have a separate byte cap: an oversized file keeps
//! its round with a `too_large` snapshot outcome. Neither fields nor file
//! copies are ever cut to fit.

mod round_send;
mod snapshots;
pub mod text;
pub mod tool;

use std::path::Path;

use base64::Engine;
use prefrontal_core_store::inbox::{InboxTarget, RUNNER_HEAD_ADAPTER};
use prefrontal_core_store::reviews::{
    CreateReviewInput, NoteInput, NoteRecord, RespondInput, ReviewListFilter, ReviewListPosition,
    ReviewParty, ReviewRecord, ReviewRefusal, ReviewSnapshot, ReviewSummary, ReviewWrite,
    RoundInput, SendKey, SetStateInput,
};
use prefrontal_core_store::{AlfonsoCoreStore, ArtifactKind, ArtifactRecord};
use serde_json::{json, Map, Value};

pub const OP_CREATE: &str = "review.create";
pub const OP_ROUND: &str = "review.round";
pub const OP_RESPOND: &str = "review.respond";
pub const OP_SET_STATE: &str = "review.set_state";
pub const OP_GET: &str = "review.get";
pub const OP_LIST: &str = "review.list";
pub const OP_WATCH: &str = "review.watch";
pub const OP_DIFF: &str = "review.diff";

pub const OPERATIONS: [&str; 8] = [
    OP_CREATE,
    OP_ROUND,
    OP_RESPOND,
    OP_SET_STATE,
    OP_GET,
    OP_LIST,
    OP_WATCH,
    OP_DIFF,
];

/// The `review` tool's capability tag, in core's namespace.
pub const REVIEW_CAPABILITY: &str = prefrontal_core::module_name!(":review/v1");

/// Caps, in UTF-8 bytes unless named otherwise.
pub mod caps {
    pub const EXACT: usize = 4096;
    pub const PREFIX: usize = 256;
    pub const SUFFIX: usize = 256;
    pub const ANCHOR: usize = 8 * 1024;
    pub const NOTE_TEXT: usize = 8 * 1024;
    pub const REPLY: usize = 8 * 1024;
    pub const REPLACEMENT: usize = 16 * 1024;
    pub const REASON: usize = 1024;
    pub const PATH: usize = 4096;
    /// Notes in one round (a count, not bytes).
    pub const NOTES_PER_ROUND: usize = 100;
    pub const REQUEST: usize = 512 * 1024;
}

/// A refused operation: a stable code, the text, and machine-readable detail.
#[derive(Clone, Debug, PartialEq)]
pub struct ReviewError {
    pub code: &'static str,
    pub message: String,
    pub detail: Option<Value>,
}

impl ReviewError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: None,
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_request", message)
    }

    fn store(error: impl std::fmt::Display) -> Self {
        Self::new("store_error", error.to_string())
    }

    pub fn write_store(error: prefrontal_core_store::CoreStoreError) -> Self {
        use prefrontal_core_store::{agent_move, CoreStoreError, StoreRefusal};
        match error.refusal() {
            Some(refusal @ StoreRefusal::AgentMoveFrozen) => {
                Self::new(refusal.payload(), agent_move::FROZEN_REFUSAL)
            }
            Some(refusal @ StoreRefusal::AgentMoveReleased) => {
                let message = error.to_string();
                let message = CoreStoreError::move_released_detail(&message)
                    .map_or(message.clone(), agent_move::released_refusal);
                Self::new(refusal.payload(), message)
            }
            Some(refusal @ StoreRefusal::ProjectFolderChanging) => Self {
                code: refusal.payload(),
                message: prefrontal_core::causes::refusals::projects::PROJECT_FOLDER_CHANGING_TEXT
                    .into(),
                detail: Some(json!({"group":"wait","retryable":true})),
            },
            _ => Self::store(error),
        }
    }

    pub fn too_large(field: &str, size: usize, limit: usize) -> Self {
        Self {
            code: "too_large",
            message: text::too_large(field, size, limit),
            detail: Some(json!({"field": field, "limit": limit})),
        }
    }

    fn too_many_notes(count: usize) -> Self {
        Self {
            code: "too_large",
            message: format!(
                "notes has {count} notes; the limit is {} notes. Nothing was saved.",
                caps::NOTES_PER_ROUND
            ),
            detail: Some(json!({"field": "notes", "limit": caps::NOTES_PER_ROUND})),
        }
    }
}

/// Refuse `value` when it is over `limit` bytes. Never cut it.
pub fn cap(field: &str, value: &str, limit: usize) -> Result<(), ReviewError> {
    if value.len() > limit {
        Err(ReviewError::too_large(field, value.len(), limit))
    } else {
        Ok(())
    }
}

fn store_refusal(refusal: ReviewRefusal, review: &str, note: Option<&str>) -> ReviewError {
    match refusal {
        ReviewRefusal::ReviewNotFound => {
            ReviewError::new("review_not_found", text::review_not_found(review))
        }
        ReviewRefusal::NoteNotFound => ReviewError::new(
            "note_not_found",
            text::note_not_found(review, note.unwrap_or_default()),
        ),
        ReviewRefusal::RoundNoteNotFound { part, index, note } => round_send::part_error(
            part,
            index,
            ReviewError::new("note_not_found", text::note_not_found(review, &note)),
        ),
        ReviewRefusal::AttachmentChanged => attachment_digest_mismatch(),
        ReviewRefusal::SendIdConflict { operation } => ReviewError {
            code: "send_id_conflict",
            message: format!(
                "This sendId was already used for a different {operation} request. Nothing was saved."
            ),
            detail: Some(json!({"operation": operation})),
        },
    }
}

fn string<'a>(params: &'a Value, key: &str) -> Result<&'a str, ReviewError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ReviewError::invalid(format!("{key} must be a non-empty string")))
}

fn optional_string<'a>(params: &'a Value, key: &str) -> Result<Option<&'a str>, ReviewError> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(ReviewError::invalid(format!("{key} must be a string"))),
    }
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn integer(value: &Value, key: &str) -> Option<i64> {
    value.get(key).and_then(Value::as_i64)
}

/// Check one anchor against the subject kind and the caps. The anchor is
/// stored as written; only what core reads to write messages is required.
fn check_anchor(subject_kind: &str, anchor: &Value) -> Result<(), ReviewError> {
    let Some(object) = anchor.as_object() else {
        return Err(ReviewError::new(
            "invalid_anchor",
            "anchor must be an object, or absent for a note on the whole subject",
        ));
    };
    for (field, limit) in [
        ("exact", caps::EXACT),
        ("prefix", caps::PREFIX),
        ("suffix", caps::SUFFIX),
    ] {
        if let Some(value) = object.get(field).and_then(Value::as_str) {
            cap(field, value, limit)?;
        }
    }
    let size = serde_json::to_string(anchor).map_or(0, |text| text.len());
    if size > caps::ANCHOR {
        return Err(ReviewError::too_large("anchor", size, caps::ANCHOR));
    }
    let lines = integer(anchor, "startLine")
        .zip(integer(anchor, "endLine"))
        .is_some_and(|(start, end)| start >= 1 && end >= start);
    let exact = object.get("exact").is_some_and(Value::is_string);
    let well_formed = match subject_kind {
        "diff" => {
            lines
                && exact
                && object
                    .get("path")
                    .and_then(Value::as_str)
                    .is_some_and(|p| !p.is_empty())
                && matches!(
                    object.get("side").and_then(Value::as_str),
                    Some("old" | "new")
                )
        }
        _ => lines && exact,
    };
    if well_formed {
        Ok(())
    } else if subject_kind == "diff" {
        Err(ReviewError::new(
            "invalid_anchor",
            "a diff anchor needs path, side (old or new), startLine, endLine and exact",
        ))
    } else {
        Err(ReviewError::new(
            "invalid_anchor",
            "a file anchor needs exact, startLine and endLine (prefix, suffix, start and end are kept as sent)",
        ))
    }
}

/// Parse and check a round's notes. Kinds the user writes are comment,
/// question and change; a change carries `replacement`, empty for a delete.
pub fn parse_notes(subject_kind: &str, notes: &Value) -> Result<Vec<NoteInput>, ReviewError> {
    parse_round_notes(subject_kind, notes, false)
}

fn parse_round_notes(
    subject_kind: &str,
    notes: &Value,
    indexed_errors: bool,
) -> Result<Vec<NoteInput>, ReviewError> {
    let notes = match notes {
        Value::Null => return Ok(Vec::new()),
        Value::Array(notes) => notes,
        _ => return Err(ReviewError::invalid("notes must be an array")),
    };
    if notes.len() > caps::NOTES_PER_ROUND {
        return Err(ReviewError::too_many_notes(notes.len()));
    }
    let mut seen = std::collections::BTreeSet::new();
    notes
        .iter()
        .map(|note| {
            let kind = string(note, "kind")?;
            if !matches!(kind, "comment" | "question" | "change") {
                return Err(ReviewError::new(
                    "invalid_note",
                    "a note's kind must be comment, question or change",
                ));
            }
            let client_note_id = optional_string(note, "clientNoteId")?.map(str::to_string);
            if let Some(client) = &client_note_id {
                if !seen.insert(client.clone()) {
                    return Err(ReviewError::new(
                        "invalid_note",
                        format!("clientNoteId {client} appears twice"),
                    ));
                }
            }
            let text = optional_string(note, "text")?.unwrap_or_default();
            cap("text", text, caps::NOTE_TEXT)?;
            if kind != "change" && text.trim().is_empty() {
                return Err(ReviewError::new(
                    "invalid_note",
                    "a comment or question needs text",
                ));
            }
            let replacement = optional_string(note, "replacement")?;
            match (kind, replacement) {
                ("change", None) => {
                    return Err(ReviewError::new(
                        "invalid_note",
                        "a change needs replacement (empty to delete the quoted text)",
                    ))
                }
                ("change", Some(replacement)) => {
                    cap("replacement", replacement, caps::REPLACEMENT)?
                }
                (_, Some(_)) => {
                    return Err(ReviewError::new(
                        "invalid_note",
                        "only a change carries replacement",
                    ))
                }
                _ => {}
            }
            let anchor = match note.get("anchor") {
                None | Some(Value::Null) => None,
                Some(anchor) => {
                    check_anchor(subject_kind, anchor)?;
                    Some(anchor.clone())
                }
            };
            if kind == "change" && anchor.is_none() {
                return Err(ReviewError::new(
                    "invalid_note",
                    "a change needs an anchor naming the text it replaces",
                ));
            }
            let attachments = match note.get("attachments") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(ids)) => ids
                    .iter()
                    .map(|id| {
                        id.as_str()
                            .map(str::to_string)
                            .ok_or_else(|| ReviewError::invalid("attachments must be artifact ids"))
                    })
                    .collect::<Result<_, _>>()?,
                Some(_) => return Err(ReviewError::invalid("attachments must be an array")),
            };
            Ok(NoteInput {
                client_note_id,
                kind: kind.to_string(),
                anchor,
                text: text.to_string(),
                replacement: replacement.map(str::to_string),
                severity: None,
                attachments,
            })
        })
        .enumerate()
        .map(|(index, result)| {
            result.map_err(|error| {
                if indexed_errors {
                    round_send::part_error("notes", index, error)
                } else if error.code == "too_large" {
                    round_send::part_detail("notes", index, error)
                } else {
                    error
                }
            })
        })
        .collect()
}

/// The canonical fingerprint of a request, without its `sendId`.
fn fingerprint(params: &Value) -> String {
    let mut request = params.clone();
    if let Some(object) = request.as_object_mut() {
        object.remove("sendId");
    }
    prefrontal_core::rfc8785::canonical_digest(&request).unwrap_or_else(|_| request.to_string())
}

fn send_key(params: &Value, operation: &'static str) -> Result<SendKey, ReviewError> {
    let send_id = string(params, "sendId")?;
    cap("sendId", send_id, 256)?;
    Ok(SendKey {
        sender: "user".into(),
        send_id: send_id.to_string(),
        operation,
        fingerprint: fingerprint(params),
    })
}

/// The last path component, for messages and pushes.
pub fn base_name(path: &str) -> String {
    Path::new(path)
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.to_string())
}

/// How a review's subject is named in messages: a file's name, or a diff's
/// repository folder name.
pub fn subject_name(review: &ReviewRecord) -> String {
    match review.subject_kind.as_str() {
        "diff" => base_name(review.subject["repository"].as_str().unwrap_or_default()),
        "artifact" => review
            .attachment_source
            .as_ref()
            .and_then(|s| s["title"].as_str())
            .unwrap_or_default()
            .to_string(),
        _ => base_name(review.subject["path"].as_str().unwrap_or_default()),
    }
}

fn anchor_place(subject_kind: &str, anchor: &Value) -> Option<(String, String)> {
    let start = integer(anchor, "startLine")?;
    let end = integer(anchor, "endLine")?;
    let exact = anchor.get("exact").and_then(Value::as_str)?.to_string();
    let place = match subject_kind {
        "diff" => text::diff_anchor(
            anchor.get("path").and_then(Value::as_str)?,
            start,
            end,
            anchor.get("side").and_then(Value::as_str)?,
        ),
        _ => text::file_anchor(start, end),
    };
    Some((place, exact))
}

fn note_block(subject_kind: &str, note: &NoteRecord) -> String {
    let place = note
        .anchor
        .as_ref()
        .and_then(|anchor| anchor_place(subject_kind, anchor));
    let mut lines = vec![text::note_line(
        &note.note_id,
        &note.kind,
        place
            .as_ref()
            .map(|(place, exact)| (place.as_str(), exact.as_str())),
    )];
    if note.kind == "change" {
        match note.replacement.as_deref() {
            Some(replacement) if !replacement.is_empty() => {
                lines.push(text::replace_with(replacement))
            }
            _ => lines.push(text::DELETE_IT.to_string()),
        }
        if !note.text.is_empty() {
            lines.push(note.text.clone());
        }
    } else {
        lines.push(note.text.clone());
    }
    lines.join("\n")
}

fn log_unresolved_channel_once(review: &str, agent: &str) -> bool {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static LOGGED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let first = prefrontal_core::held_memory::once("reviews.log", &LOGGED)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(review.to_string());
    if first {
        eprintln!("[reviews] recipient channel unresolved for review {review} (agent {agent}); keeping review tool instructions");
    }
    first
}

fn recipient_has_review_tool(store: &AlfonsoCoreStore, review: &ReviewRecord) -> bool {
    let residence = store
        .inbox_target_residence(&prefrontal_core_store::inbox::InboxTarget::Head(
            review.agent_id.clone(),
        ))
        .ok()
        .flatten();
    if let Some(residence) = residence {
        // Runner-hosted heads have the review tool; a historical OpenCode or Pi
        // residence without a runner still needs the app-only instructions.
        if crate::entorhinal_sessions::hosting_runner(&residence.harness).is_some() {
            return true;
        }
        if matches!(residence.harness.as_str(), "opencode" | "pi")
            && residence.address["session"]
                .as_str()
                .is_some_and(|session| !session.is_empty())
        {
            return false;
        }
    }
    log_unresolved_channel_once(&review.review_id, &review.agent_id);
    true
}

/// The message one round sends the agent: header, each note, footer.
pub fn round_message(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    round: i64,
) -> Option<String> {
    let version = review
        .rounds
        .iter()
        .find(|r| r.number == round)?
        .version
        .clone();
    let notes: Vec<&NoteRecord> = review.notes.iter().filter(|n| n.round == round).collect();
    let header = match review.subject_kind.as_str() {
        "artifact" => {
            let source = review.attachment_source.as_ref()?;
            let header = text::artifact_round_header(
                &review.review_id,
                &subject_name(review),
                &version,
                notes.len(),
                source["ask"].as_str().unwrap_or_default(),
                source["question"].as_str().unwrap_or_default(),
            );
            let revision = source["revision"]
                .as_i64()
                .map(|revision| revision.to_string())
                .unwrap_or_else(|| "unknown".into());
            let current = prefrontal_core::ask::store::AskStore::get(
                store,
                source["ask"].as_str().unwrap_or_default(),
            )
            .ok()
            .flatten()
            .and_then(|ask| store.ask_wire_projection(&ask).ok());
            let current_revision = current
                .as_ref()
                .map(|ask| ask["revision"].as_i64().unwrap_or(1));
            let current_artifacts = current.as_ref().map(|ask| {
                ask["attachments"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|file| file["artifactId"].as_str())
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            });
            let artifact = review.subject["artifact"].as_str().unwrap_or_default();
            // Notes on the file the question still carries need no extra line;
            // notes on a file the question has since replaced tell the asker
            // to carry them into the current version.
            match (current_revision, current_artifacts) {
                (_, Some(current)) if current.iter().any(|id| id == artifact) => header,
                (Some(current_revision), Some(current)) => format!(
                    "{header}\nThese notes were written on an earlier version of the file ({artifact}, question revision {revision}). The question now carries revision {current_revision} with {}. Apply the notes to the current version.",
                    current.join(", ")
                ),
                _ => format!(
                    "{header}\nThese notes were written on {artifact} (question revision {revision}), and the question is no longer available."
                ),
            }
        }
        "diff" => text::diff_round_header(
            &review.review_id,
            &subject_name(review),
            review.subject["base"].as_str().unwrap_or_default(),
            &version,
            notes.len(),
        ),
        _ => text::file_round_header(
            &review.review_id,
            &subject_name(review),
            review.subject["path"].as_str().unwrap_or_default(),
            &version,
            notes.len(),
        ),
    };
    let mut parts = vec![header];
    parts.extend(
        notes
            .iter()
            .map(|note| note_block(&review.subject_kind, note)),
    );
    let has_review_tool = recipient_has_review_tool(store, review);
    let served = crate::fetch_plan::head_text_tools::accepted_tools(store, &review.agent_id);
    parts.push(
        crate::fetch_plan::head_text_tools::HeadText::ReviewReply.when_available(
            |tool| {
                served
                    .as_ref()
                    .is_ok_and(|tools| tools.as_ref().is_none_or(|names| names.contains(tool)))
            },
            || text::round_footer(&review.review_id, has_review_tool),
        ),
    );
    Some(parts.join("\n\n"))
}

/// The answer a review-request ask's agent gets: the verdict, then the notes
/// the user sent with it in the round format, or the verdict alone.
pub fn answer_message(store: &AlfonsoCoreStore, review: &ReviewRecord, verdict: &str) -> String {
    let verdict = text::verdict(verdict);
    let round = review
        .answer_round
        .filter(|round| review.notes.iter().any(|note| note.round == *round));
    match round.and_then(|round| round_message(store, review, round)) {
        Some(round) => format!("{verdict}\n\n{round}"),
        None => verdict,
    }
}

/// Render one review inbox item from the review as stored now.
pub fn render_template(
    store: &AlfonsoCoreStore,
    id: &str,
    slots: &Map<String, Value>,
) -> Option<String> {
    use prefrontal_core_store::reviews::{
        REVIEW_REPLY_TEMPLATE, REVIEW_ROUND_TEMPLATE, REVIEW_SEND_TEMPLATE, REVIEW_STATE_TEMPLATE,
    };
    let review_id = slots.get("review")?.as_str()?;
    let review = store.review_get(review_id).ok()??;
    match id {
        REVIEW_ROUND_TEMPLATE => round_message(store, &review, slots.get("round")?.as_i64()?),
        REVIEW_REPLY_TEMPLATE => round_send::reply_message(
            &review,
            slots.get("note")?.as_str()?,
            slots.get("reply")?.as_str()?,
        ),
        REVIEW_STATE_TEMPLATE => Some(round_send::state_message(
            review_id,
            slots.get("note")?.as_str()?,
            slots.get("state")?.as_str()?,
            slots.get("reason").and_then(Value::as_str),
        )),
        REVIEW_SEND_TEMPLATE => {
            round_send::send_message(store, &review, slots.get("sendId")?.as_str()?)
        }
        _ => None,
    }
}

/// How many notes end their thread with a reply from the review's agent:
/// the count a reply push names.
pub fn notes_with_agent_reply_waiting(review: &ReviewRecord) -> usize {
    review
        .notes
        .iter()
        .filter(|note| {
            note.replies
                .last()
                .is_some_and(|reply| reply.author.kind == "agent")
        })
        .count()
}

fn party_value(party: &ReviewParty) -> Value {
    match &party.id {
        Some(id) => json!({"kind": party.kind, "id": id}),
        None => json!({"kind": party.kind}),
    }
}

/// One note with its thread, as the apps and the tool read it.
pub fn note_view(note: &NoteRecord) -> Value {
    json!({
        "id": note.note_id,
        "round": note.round,
        "clientNoteId": note.client_note_id,
        "author": party_value(&note.author),
        "kind": note.kind,
        "anchor": note.anchor,
        "text": note.text,
        "replacement": note.replacement,
        "severity": note.severity,
        "attachments": note.attachments,
        "state": note.state,
        "reason": note.state_reason,
        "stateBy": note.state_by.as_ref().map(party_value),
        "stateAtMs": note.state_at_ms,
        "createdAtMs": note.created_at_ms,
        "replies": note.replies.iter().map(|reply| json!({
            "id": reply.reply_id,
            "author": party_value(&reply.author),
            "text": reply.text,
            "createdAtMs": reply.created_at_ms,
        })).collect::<Vec<_>>(),
    })
}

/// Where a round sent to the agent's inbox stands. A round core can't
/// deliver shows as `held` with the reason, never as delivered.
fn round_delivery(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    round: &prefrontal_core_store::reviews::RoundRecord,
) -> Value {
    if review.answer_round == Some(round.number) {
        return json!({"state": "with_answer"});
    }
    // Only the user's rounds with notes go to the agent's inbox.
    let carries_notes = review.notes.iter().any(|note| note.round == round.number);
    if round.sender.kind != "user" || !carries_notes {
        return Value::Null;
    }
    let pending = match &round.delivery {
        Some(item) => match item.state.as_str() {
            "landed" => return json!({"state": "delivered"}),
            "in_flight" => return json!({"state": "sending"}),
            "unconfirmed" => return json!({"state": "unconfirmed"}),
            "retired" => return json!({"state": "not_delivered", "reason": item.retired_reason}),
            _ => true,
        },
        // The inbox refused the item, or kept no record of it.
        None => false,
    };
    let target = InboxTarget::Head(review.agent_id.clone());
    match store.inbox_target_residence(&target) {
        Ok(None) => json!({"state": "held", "reason": "agent_not_live"}),
        // The runner harness delivers review items on the next step without a plugin turn.
        Ok(Some(residence))
            if !matches!(
                residence.harness.as_str(),
                "opencode" | "pi" | RUNNER_HEAD_ADAPTER
            ) =>
        {
            json!({"state": "held", "reason": "harness_cannot_start_turn", "harness": residence.harness})
        }
        _ if !pending => json!({"state": "not_delivered", "reason": "inbox_refused"}),
        Ok(Some(_))
            if !prefrontal_core_store::inbox::passes_dnd(
                store.inbox_dnd_hold(&target).unwrap_or_default(),
                "review",
                &Value::Null,
                false,
            ) =>
        {
            json!({"state": "held", "reason": "do_not_disturb"})
        }
        _ => json!({"state": "pending"}),
    }
}

pub fn add_artifact_subject_metadata(
    subject: &mut Value,
    mime: Option<&str>,
    byte_count: Option<i64>,
) {
    if let Some(mime) = mime.filter(|mime| !mime.trim().is_empty()) {
        subject["mime"] = json!(mime);
    }
    if let Some(byte_count) = byte_count {
        subject["byte_count"] = json!(byte_count);
    }
}

fn subject_artifact(
    store: &AlfonsoCoreStore,
    kind: &str,
    subject: &Value,
) -> Result<Option<ArtifactRecord>, ReviewError> {
    match (kind, subject["artifact"].as_str()) {
        ("artifact", Some(id)) => store.artifact(id).map_err(ReviewError::store),
        _ => Ok(None),
    }
}

fn app_review_view(store: &AlfonsoCoreStore, review: &ReviewRecord) -> Result<Value, ReviewError> {
    // App replies describe the current artifact without changing the saved subject.
    let artifact = subject_artifact(store, &review.subject_kind, &review.subject)?;
    let mut value = review_view(store, review, false);
    if let Some(artifact) = artifact {
        add_artifact_subject_metadata(
            &mut value["subject"],
            Some(&artifact.mime),
            artifact.byte_count,
        );
    }
    Ok(value)
}

/// With `open_first`, open notes come before done and won't-fix ones;
/// otherwise notes are in the order they were written.
pub fn review_view(store: &AlfonsoCoreStore, review: &ReviewRecord, open_first: bool) -> Value {
    let mut notes: Vec<&NoteRecord> = review.notes.iter().collect();
    if open_first {
        notes.sort_by_key(|note| (note.state != "open", note.seq));
    }
    let mut view = json!({
        "id": review.review_id,
        "agentId": review.agent_id,
        "openedBy": party_value(&review.opened_by),
        "subject": review.subject,
        "askId": review.ask_request_id,
        "createdAtMs": review.created_at_ms,
        "updatedAtMs": review.updated_at_ms,
        "rounds": review.rounds.iter().map(|round| {
            let snapshot = snapshots::round_snapshot(store, review, round);
            let mut value = json!({
            "number": round.number,
            "version": round.version,
            "sender": party_value(&round.sender),
            "sendId": round.send_id,
            "hasSnapshot": snapshot.as_ref().and_then(ReviewSnapshot::artifact_id).is_some(),
            "createdAtMs": round.created_at_ms,
            "delivery": round_delivery(store, review, round),
            });
            if let Some(snapshot) = snapshot {
                value["snapshot"] = serde_json::to_value(snapshot).expect("snapshot serializes");
            }
            value
        }).collect::<Vec<_>>(),
        "notes": notes.into_iter().map(note_view).collect::<Vec<_>>(),
    });
    if lacks_its_question(store, review) {
        view["askMissing"] = json!(QUESTION_NEVER_FILED);
    }
    view
}

const QUESTION_NEVER_FILED: &str = "its question was never filed; request the review again";

/// Whether the review names a question that doesn't exist. A review and its question are
/// written together now, but an earlier version could stop between the two.
fn lacks_its_question(store: &AlfonsoCoreStore, review: &ReviewRecord) -> bool {
    use prefrontal_core::ask::store::AskStore;
    review.answer_round.is_none()
        && review
            .ask_request_id
            .as_deref()
            .is_some_and(|ask| matches!(store.get(ask), Ok(None)))
}

fn load(store: &AlfonsoCoreStore, review_id: &str) -> Result<ReviewRecord, ReviewError> {
    store
        .review_get(review_id)
        .map_err(ReviewError::store)?
        .ok_or_else(|| ReviewError::new("review_not_found", text::review_not_found(review_id)))
}

/// A round write returns the current review and the IDs from the original
/// write. A send that edits threads also returns its reply and state receipts.
fn round_reply(store: &AlfonsoCoreStore, write: &ReviewWrite) -> Result<Value, ReviewError> {
    let review = load(store, &write.review_id)?;
    let mapping: Map<String, Value> = write
        .notes
        .iter()
        .filter_map(|(client, id)| client.as_ref().map(|client| (client.clone(), json!(id))))
        .collect();
    let mut reply = json!({
        "review": app_review_view(store, &review)?,
        "round": write.round,
        "clientNoteIds": mapping,
        "replayed": write.replayed,
    });
    if !write.replies.is_empty() || !write.states.is_empty() {
        reply["noteIds"] = json!(write.notes.iter().map(|(_, note)| note).collect::<Vec<_>>());
        reply["replies"] = json!(write.replies);
        reply["states"] = json!(write.states);
    }
    Ok(reply)
}

/// The reply to a write on one note: the note and its thread.
fn note_reply(store: &AlfonsoCoreStore, write: &ReviewWrite) -> Result<Value, ReviewError> {
    let review = load(store, &write.review_id)?;
    let note_id = write.note.as_deref().unwrap_or_default();
    let note = review
        .notes
        .iter()
        .find(|note| note.note_id == note_id)
        .ok_or_else(|| {
            ReviewError::new(
                "note_not_found",
                text::note_not_found(&review.review_id, note_id),
            )
        })?;
    let mut reply = json!({
        "review": review.review_id,
        "note": note_view(note),
        "replayed": write.replayed,
    });
    if let Some(reply_id) = &write.reply {
        reply["reply"] = json!(reply_id);
    }
    Ok(reply)
}

/// A diff round's snapshot: the range read once, each file with the agent's
/// confidence and reason, least confident first.
pub struct DiffSnapshot {
    pub value: Value,
}

fn confidence_rank(confidence: Option<&str>) -> u8 {
    match confidence {
        Some("low") => 0,
        Some("medium") => 1,
        Some("high") => 2,
        _ => 3,
    }
}

/// Read `base..head` in `repository` once and shape it as a snapshot.
pub fn read_diff_snapshot(
    repository: &str,
    base: &str,
    head: &str,
    files: &[Value],
) -> Result<DiffSnapshot, ReviewError> {
    use crate::delivery_review::range_snapshot::{read_commit_range, RangeError};
    let range =
        read_commit_range(Path::new(repository), base, head).map_err(|error| match error {
            RangeError::UnknownRange => {
                ReviewError::new("diff_range_unknown", text::diff_range_unknown(base, head))
            }
            RangeError::Git(error) => ReviewError::new("git_failed", error),
        })?;
    let mut entries: Vec<Value> = range
        .files
        .into_iter()
        .map(|file| {
            let absolute = Path::new(repository).join(&file.path);
            let agent = files.iter().find(|entry| {
                entry["path"].as_str().is_some_and(|path| {
                    Path::new(path) == absolute || path == file.path
                })
            });
            json!({
                "path": file.path,
                "oldPath": file.old_path,
                "status": file.status,
                "confidence": agent.and_then(|entry| entry.get("confidence")).cloned().unwrap_or(Value::Null),
                "reason": agent.and_then(|entry| entry.get("reason")).cloned().unwrap_or(Value::Null),
                "hunks": file.hunks,
            })
        })
        .collect();
    entries.sort_by_key(|entry| confidence_rank(entry["confidence"].as_str()));
    Ok(DiffSnapshot {
        value: json!({
            "repository": repository,
            "base": range.base,
            "head": range.head,
            "files": entries,
        }),
    })
}

/// Store a snapshot as an artifact owned by the review's agent.
pub fn store_snapshot(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    snapshot: &DiffSnapshot,
) -> Result<ReviewSnapshot, ReviewError> {
    let bytes = serde_json::to_vec(&snapshot.value).expect("a snapshot serializes");
    snapshots::store_bytes(
        store,
        agent_id,
        "review diff snapshot",
        "application/json",
        &bytes,
    )
}

/// Check a diff subject's file list: absolute paths, a confidence of low,
/// medium or high, and a one-line reason.
pub fn check_diff_files(files: &Value) -> Result<Vec<Value>, ReviewError> {
    let bad = || ReviewError::new("invalid_subject", text::INVALID_SUBJECT);
    let files = match files {
        Value::Null => return Ok(Vec::new()),
        Value::Array(files) => files,
        _ => return Err(bad()),
    };
    for file in files {
        let path = file["path"].as_str().ok_or_else(bad)?;
        if !Path::new(path).is_absolute() {
            return Err(bad());
        }
        cap("path", path, caps::PATH)?;
        if !matches!(file["confidence"].as_str(), Some("low" | "medium" | "high")) {
            return Err(bad());
        }
        let reason = file["reason"].as_str().ok_or_else(bad)?;
        if reason.contains('\n') {
            return Err(bad());
        }
        cap("reason", reason, caps::REASON)?;
    }
    Ok(files.clone())
}

fn check_request_size(params: &Value) -> Result<(), ReviewError> {
    let size = serde_json::to_string(params).map_or(0, |text| text.len());
    if size > caps::REQUEST {
        return Err(ReviewError::too_large("request", size, caps::REQUEST));
    }
    Ok(())
}

/// A subject the app sends with `review.create`, checked, with its version
/// and, for a diff, the snapshot of its range.
struct CheckedSubject {
    kind: String,
    subject: Value,
    version: String,
    file: Option<(String, String)>,
    snapshot: Option<ReviewSnapshot>,
}

fn check_app_subject(
    store: &AlfonsoCoreStore,
    subject: &Value,
    agent: &str,
) -> Result<CheckedSubject, ReviewError> {
    let bad = || {
        ReviewError::new("invalid_subject", "subject must be {\"kind\": \"file\", \"path\", \"sha256\"} or {\"kind\": \"diff\", \"repository\", \"base\", \"head\", \"files\"}, with absolute paths. Nothing was saved.")
    };
    match subject["kind"].as_str() {
        Some("file") => {
            let path = subject["path"].as_str().ok_or_else(bad)?;
            cap("path", path, caps::PATH)?;
            if !Path::new(path).is_absolute() {
                return Err(bad());
            }
            let sha = subject["sha256"]
                .as_str()
                .filter(|sha| is_sha256(sha))
                .ok_or_else(bad)?;
            let computer = match subject["computer"].as_str() {
                Some(computer) => computer.to_string(),
                None => local_computer(store)?,
            };
            let mut checked = subject.clone();
            checked["computer"] = json!(computer);
            Ok(CheckedSubject {
                kind: "file".into(),
                version: sha.to_string(),
                file: Some((computer.clone(), path.to_string())),
                subject: checked,
                snapshot: Some(snapshots::capture_file(store, agent, &computer, path, sha)?),
            })
        }
        Some("diff") => {
            let repository = subject["repository"].as_str().ok_or_else(bad)?;
            cap("path", repository, caps::PATH)?;
            if !Path::new(repository).is_absolute() {
                return Err(bad());
            }
            let base = subject["base"]
                .as_str()
                .filter(|b| !b.is_empty())
                .ok_or_else(bad)?;
            let head = subject["head"]
                .as_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(bad)?;
            let files = check_diff_files(&subject["files"])?;
            let snapshot = read_diff_snapshot(repository, base, head, &files)?;
            Ok(CheckedSubject {
                kind: "diff".into(),
                version: head.to_string(),
                subject: subject.clone(),
                file: None,
                snapshot: Some(store_snapshot(store, agent, &snapshot)?),
            })
        }
        _ => Err(bad()),
    }
}

/// The notes sent with a review-request ask's answer (`ask.persist_answer`'s
/// `reviewRound`), checked. Only the user's own device sends a round: the
/// route stamps `callerOperatorAuthenticated`, never the caller.
pub fn answer_round_notes(
    store: &AlfonsoCoreStore,
    params: &Value,
) -> Result<Vec<NoteInput>, ReviewError> {
    if params
        .get("callerOperatorAuthenticated")
        .and_then(Value::as_bool)
        != Some(true)
    {
        return Err(ReviewError::new(
            "operator_route_required",
            "reviewRound is accepted only from the user's own devices",
        ));
    }
    let round = &params["reviewRound"];
    if !round.is_object() {
        return Err(ReviewError::invalid(
            "reviewRound must be an object with notes",
        ));
    }
    check_request_size(params)?;
    let id = string(params, "requestID")?;
    let review = store
        .review_for_ask(id)
        .map_err(ReviewError::store)?
        .ok_or_else(|| {
            ReviewError::new(
                "review_not_found",
                format!("Ask {id} was not filed with a review, so nothing was saved."),
            )
        })?;
    parse_notes(&review.subject_kind, &round["notes"])
}

/// This machine's id, which names a file subject's computer.
pub fn local_computer(store: &AlfonsoCoreStore) -> Result<String, ReviewError> {
    Ok(store
        .review_local_computer()
        .map_err(ReviewError::store)?
        .unwrap_or_else(|| "local".to_string()))
}

/// A fresh review id.
pub fn new_review_id() -> String {
    use rand_core::RngCore;
    format!("rv_{:016x}", rand_core::OsRng.next_u64())
}

/// An attachment already admitted by `ask::authorized_attachment_artifact`.
/// This context is supplied by the operator route, never by app parameters.
pub struct ArtifactSubject {
    pub record: ArtifactRecord,
    pub agent: String,
    pub source: Value,
}

/// Create an attachment review after the transport has authorized its source ask.
pub fn create_artifact(
    params: &Value,
    store: &AlfonsoCoreStore,
    now: i64,
    artifact: ArtifactSubject,
) -> Result<Value, ReviewError> {
    check_request_size(params)?;
    create(params, store, now, new_review_id(), Some(artifact))
}

fn check_artifact_version(
    record: &ArtifactRecord,
    version: &str,
    mismatch: impl FnOnce(&str) -> ReviewError,
) -> Result<(), ReviewError> {
    use sha2::{Digest, Sha256};
    let mime = record.mime.as_str();
    let text = crate::artifacts_v2::is_text_media_type(&crate::artifacts_v2::media_type(mime));
    if record.kind != ArtifactKind::File || !text {
        return Err(ReviewError {
            code: "invalid_subject",
            message: format!("Only text documents take notes today; attachment type {mime} is not supported. Nothing was saved."),
            detail: Some(json!({"mime": mime})),
        });
    }
    if !is_sha256(version) {
        return Err(ReviewError::new(
            "invalid_version",
            "an artifact version is its sha256, as 64 lowercase hex digits",
        ));
    }
    let sha = if record.sealed {
        crate::artifacts_v2::sealed_sha256(record)
            .map_err(|e| ReviewError::new(e.code, e.message))?
    } else {
        let mut hash = Sha256::new();
        let mut offset = 0;
        let size = record.byte_count.unwrap_or(0);
        while offset < size {
            let bytes = crate::artifacts_v2::read_authorized_range(
                record,
                offset,
                crate::artifacts_v2::ARTIFACT_RANGE_MAX_BYTES,
            )
            .map_err(|e| ReviewError::new(e.code, e.message))?;
            if bytes.is_empty() {
                return Err(ReviewError::new(
                    "invalid_subject",
                    "artifact bytes changed while reading. Nothing was saved.",
                ));
            }
            offset += bytes.len() as i64;
            hash.update(bytes);
        }
        format!("{:x}", hash.finalize())
    };
    if sha != version {
        return Err(mismatch(&sha));
    }
    Ok(())
}

fn attachment_digest_mismatch() -> ReviewError {
    ReviewError::new(
        "attachment_digest_mismatch",
        "sha256 does not match the stored artifact's bytes. Nothing was saved.",
    )
}

fn check_operation_params(params: &Value) -> Result<(), ReviewError> {
    if !params.is_object() {
        return Err(ReviewError::invalid("params must be an object"));
    }
    check_request_size(params)
}

pub fn serve_create(
    params: &Value,
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<Value, ReviewError> {
    serve_create_with_id(params, store, now, new_review_id)
}

pub fn serve_create_with_id(
    params: &Value,
    store: &AlfonsoCoreStore,
    now: i64,
    review_id: impl FnOnce() -> String,
) -> Result<Value, ReviewError> {
    check_operation_params(params)?;
    let outcome = create(params, store, now, review_id(), None);
    collect_snapshot_garbage(store);
    outcome
}

pub fn serve_round(
    params: &Value,
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<Value, ReviewError> {
    check_operation_params(params)?;
    let outcome = round(params, store, now);
    collect_snapshot_garbage(store);
    outcome
}

pub fn serve_get(params: &Value, store: &AlfonsoCoreStore) -> Result<Value, ReviewError> {
    check_operation_params(params)?;
    let review = load(store, string(params, "review")?)?;
    app_review_view(store, &review)
}

pub fn serve_respond(
    params: &Value,
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<Value, ReviewError> {
    check_operation_params(params)?;
    respond(params, store, now)
}

pub fn serve_set_state(
    params: &Value,
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<Value, ReviewError> {
    check_operation_params(params)?;
    set_state(params, store, now)
}

pub fn serve_list(params: &Value, store: &AlfonsoCoreStore) -> Result<Value, ReviewError> {
    check_operation_params(params)?;
    list(params, store)
}

pub fn serve_watch(params: &Value, store: &AlfonsoCoreStore) -> Result<Value, ReviewError> {
    check_operation_params(params)?;
    watch(params, store)
}

pub fn serve_diff(params: &Value, store: &AlfonsoCoreStore) -> Result<Value, ReviewError> {
    check_operation_params(params)?;
    diff(params, store)
}

#[cfg(test)]
fn dispatch_with_id(
    method: &str,
    params: &Value,
    store: &AlfonsoCoreStore,
    now: i64,
    review_id: impl FnOnce() -> String,
) -> Result<Value, ReviewError> {
    match method {
        OP_CREATE => serve_create_with_id(params, store, now, review_id),
        OP_ROUND => serve_round(params, store, now),
        OP_RESPOND => serve_respond(params, store, now),
        OP_SET_STATE => serve_set_state(params, store, now),
        OP_GET => serve_get(params, store),
        OP_LIST => serve_list(params, store),
        OP_WATCH => serve_watch(params, store),
        OP_DIFF => serve_diff(params, store),
        _ => panic!("unknown review test method {method}"),
    }
}

/// Retry committed snapshot-file removals without changing a round's result.
pub fn collect_snapshot_garbage(store: &AlfonsoCoreStore) {
    if let Err(error) = crate::artifacts_v2::collect_unreferenced_blobs(store) {
        eprintln!("[reviews] snapshot file cleanup pending: {}", error.message);
    }
}

/// Delete metadata transactionally, then remove only unreferenced blob files.
pub fn delete(store: &AlfonsoCoreStore, review_id: &str) -> Result<(), ReviewError> {
    store
        .review_delete(review_id)
        .map_err(ReviewError::write_store)?;
    crate::artifacts_v2::collect_unreferenced_blobs(store)
        .map_err(|error| ReviewError::new(error.code, error.message))
}

fn create(
    params: &Value,
    store: &AlfonsoCoreStore,
    now: i64,
    review_id: String,
    artifact: Option<ArtifactSubject>,
) -> Result<Value, ReviewError> {
    let send = send_key(params, OP_CREATE)?;
    let agent = match artifact.as_ref() {
        Some(artifact) => artifact.agent.clone(),
        None => string(params, "agent")?.to_string(),
    };
    // A repeat of an earlier create returns what it created, before any check
    // that could read the file system or git again.
    if let Some(write) = replay_only(store, &send)? {
        return round_reply(store, &write);
    }
    if !store
        .review_agent_exists(&agent)
        .map_err(ReviewError::store)?
    {
        return Err(ReviewError::new(
            "agent_not_found",
            format!("No agent {agent} exists. Nothing was saved."),
        ));
    }
    let notes = parse_notes(
        params["subject"]["kind"].as_str().unwrap_or_default(),
        &params["notes"],
    )?;
    let (subject, attachment_source) = match artifact {
        Some(artifact) => {
            let id = string(&params["subject"], "artifact")?;
            if id != artifact.record.artifact_id {
                return Err(ReviewError::new(
                    "invalid_subject",
                    "authorized artifact does not match subject",
                ));
            }
            let sha = string(&params["subject"], "sha256")?;
            check_artifact_version(&artifact.record, sha, |_| attachment_digest_mismatch())?;
            (
                CheckedSubject {
                    kind: "artifact".into(),
                    version: sha.into(),
                    file: None,
                    snapshot: Some(snapshots::artifact_snapshot(&artifact.record, sha)),
                    subject: json!({"kind": "artifact", "artifact": id, "sha256": sha, "ask": artifact.source["ask"], "askRevision": artifact.source["revision"]}),
                },
                Some(artifact.source),
            )
        }
        None => (check_app_subject(store, &params["subject"], &agent)?, None),
    };
    let input = CreateReviewInput {
        attachment_source,
        review_id: Some(review_id),
        agent_id: agent.to_string(),
        opened_by: ReviewParty::user(),
        subject_kind: subject.kind,
        subject: subject.subject,
        file_computer: subject.file.as_ref().map(|(computer, _)| computer.clone()),
        file_path: subject.file.as_ref().map(|(_, path)| path.clone()),
        version: subject.version,
        snapshot: subject.snapshot,
        notify_agent: !notes.is_empty(),
        notes,
        send: Some(send),
        ask_request_id: None,
        now,
    };
    let write = store
        .review_create(&input)
        .map_err(ReviewError::write_store)?
        .map_err(|refusal| store_refusal(refusal, "", None))?;
    round_reply(store, &write)
}

/// What a `sendId` created earlier, without writing anything. A conflict is
/// left for the write itself to refuse.
fn replay_only(
    store: &AlfonsoCoreStore,
    send: &SendKey,
) -> Result<Option<ReviewWrite>, ReviewError> {
    store
        .review_send_replay(send)
        .map_err(ReviewError::store)?
        .transpose()
        .map_err(|refusal| store_refusal(refusal, "", None))
}

/// The subject at `version`: a file's sha256, or a diff's head.
fn subject_at(review: &ReviewRecord, version: &str) -> Value {
    let mut subject = review.subject.clone();
    match review.subject_kind.as_str() {
        "diff" => subject["head"] = json!(version),
        _ => subject["sha256"] = json!(version),
    }
    subject
}

/// Check a new version for a review's subject and, for a diff, snapshot
/// base..version. Shared by the app's rounds and the agent's.
pub fn new_version(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    version: &str,
) -> Result<Option<ReviewSnapshot>, ReviewError> {
    new_version_with_file_bytes(store, review, version, None)
}

pub fn new_version_with_file_bytes(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    version: &str,
    bytes: Option<&[u8]>,
) -> Result<Option<ReviewSnapshot>, ReviewError> {
    if let Some(round) = review
        .rounds
        .last()
        .filter(|r| r.version == version && review.subject_kind != "artifact")
    {
        return Ok(snapshots::round_snapshot(store, review, round));
    }
    match review.subject_kind.as_str() {
        "artifact" => {
            let id = review.subject["artifact"].as_str().unwrap_or_default();
            let record = store
                .artifact(id)
                .map_err(ReviewError::store)?
                .ok_or_else(|| ReviewError::new("invalid_subject", "artifact no longer exists"))?;
            check_artifact_version(&record, version, |held| {
                if review.attachment_ask_id().is_none() {
                    return attachment_digest_mismatch();
                }
                ReviewError::new(
                    "attachment_digest_mismatch",
                    format!("version doesn't match the attached file (sha256 {held}) or the file on disk, so nothing was saved. Pass the sha256 of the file as it is now."),
                )
            })?;
            Ok(Some(snapshots::artifact_snapshot(&record, version)))
        }
        "diff" => {
            let repository = review.subject["repository"].as_str().unwrap_or_default();
            let base = review.subject["base"].as_str().unwrap_or_default();
            let files: Vec<Value> = review.subject["files"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let snapshot = read_diff_snapshot(repository, base, version, &files)?;
            store_snapshot(store, &review.agent_id, &snapshot).map(Some)
        }
        "file" if is_sha256(version) => match bytes {
            Some(bytes) => snapshots::file_bytes(store, &review.agent_id, bytes, version),
            None => snapshots::capture_file(
                store,
                &review.agent_id,
                review.subject["computer"].as_str().unwrap_or_default(),
                review.subject["path"].as_str().unwrap_or_default(),
                version,
            ),
        }
        .map(Some),
        _ => Err(ReviewError::new(
            "invalid_version",
            "a file round's version is the file's sha256, as 64 lowercase hex digits",
        )),
    }
}

fn round(params: &Value, store: &AlfonsoCoreStore, now: i64) -> Result<Value, ReviewError> {
    let send = send_key(params, OP_ROUND)?;
    let review_id = string(params, "review")?;
    if let Some(write) = replay_only(store, &send)? {
        return round_reply(store, &write);
    }
    let review = load(store, review_id)?;
    let replies = round_send::parse_replies(params)?;
    let states = round_send::parse_states(params)?;
    if !replies.is_empty() || !states.is_empty() {
        return round_send::write(params, store, &review, send, &replies, &states, now);
    }
    let version = string(params, "version")?;
    cap("version", version, 256)?;
    let notes = parse_notes(&review.subject_kind, &params["notes"])?;
    // A round on the version the review is already at adds notes; a new
    // version is read (a diff's range snapshotted) first.
    let snapshot = new_version(store, &review, version)?;
    let write = store
        .review_round(&RoundInput {
            review_id: review_id.to_string(),
            version: version.to_string(),
            sender: ReviewParty::user(),
            subject: subject_at(&review, version),
            snapshot,
            notify_agent: !notes.is_empty(),
            notes,
            send: Some(send),
            now,
        })
        .map_err(ReviewError::write_store)?
        .map_err(|refusal| store_refusal(refusal, review_id, None))?;
    round_reply(store, &write)
}

/// Check a state change: done, open, or won't fix with a reason.
pub fn check_state(state: &str, reason: Option<&str>) -> Result<(), ReviewError> {
    match state {
        "done" | "open" => Ok(()),
        "wont_fix" => {
            let reason = reason
                .filter(|reason| !reason.trim().is_empty())
                .ok_or_else(|| ReviewError::new("reason_required", text::REASON_REQUIRED))?;
            cap("reason", reason, caps::REASON)
        }
        _ => Err(ReviewError::new("invalid_state", text::INVALID_STATE)),
    }
}

fn respond(params: &Value, store: &AlfonsoCoreStore, now: i64) -> Result<Value, ReviewError> {
    let send = send_key(params, OP_RESPOND)?;
    let review_id = string(params, "review")?;
    let note = string(params, "note")?;
    let reply = string(params, "text")?;
    cap("text", reply, caps::REPLY)?;
    let write = store
        .review_respond(&RespondInput {
            review_id: review_id.to_string(),
            note_id: note.to_string(),
            author: ReviewParty::user(),
            text: reply.to_string(),
            send: Some(send),
            notify_agent: true,
            now,
        })
        .map_err(ReviewError::write_store)?
        .map_err(|refusal| store_refusal(refusal, review_id, Some(note)))?;
    note_reply(store, &write)
}

fn set_state(params: &Value, store: &AlfonsoCoreStore, now: i64) -> Result<Value, ReviewError> {
    let send = send_key(params, OP_SET_STATE)?;
    let review_id = string(params, "review")?;
    let note = string(params, "note")?;
    let state = string(params, "state")?;
    let reason = optional_string(params, "reason")?;
    check_state(state, reason)?;
    let write = store
        .review_set_state(&SetStateInput {
            review_id: review_id.to_string(),
            note_id: note.to_string(),
            by: ReviewParty::user(),
            state: state.to_string(),
            reason: reason.map(str::to_string),
            send: Some(send),
            notify_agent: true,
            now,
        })
        .map_err(ReviewError::write_store)?
        .map_err(|refusal| store_refusal(refusal, review_id, Some(note)))?;
    note_reply(store, &write)
}

const LIST_DEFAULT: usize = 50;
const LIST_MAX: usize = 200;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ListCursor {
    version: u8,
    filter: ReviewListFilter,
    before: ReviewListPosition,
}

fn list_cursor(
    params: &Value,
    filter: &ReviewListFilter,
) -> Result<Option<ReviewListPosition>, ReviewError> {
    let invalid = |reason: &str| {
        let mut error = ReviewError::new(INVALID_CURSOR, "cursor is not one review.list returned");
        error.detail = Some(json!({"reason": reason}));
        error
    };
    let text = match params.get("cursor") {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(text)) => text,
        _ => return Err(invalid("malformed")),
    };
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .map_err(|_| invalid("malformed"))?;
    let cursor: ListCursor = serde_json::from_slice(&bytes).map_err(|_| invalid("malformed"))?;
    if cursor.version != 1 || cursor.before.review_id.is_empty() {
        return Err(invalid("malformed"));
    }
    if &cursor.filter != filter {
        return Err(invalid("filter_mismatch"));
    }
    Ok(Some(cursor.before))
}

pub fn summary_title(review: &ReviewSummary, artifact_title: Option<&str>) -> String {
    if review.subject_kind == "artifact" {
        return artifact_title.unwrap_or_default().to_string();
    }
    if review.subject_kind == "diff" {
        let short = |key: &str| {
            review.subject[key]
                .as_str()
                .unwrap_or_default()
                .chars()
                .take(7)
                .collect::<String>()
        };
        format!(
            "{} {}..{}",
            base_name(review.subject["repository"].as_str().unwrap_or_default()),
            short("base"),
            short("head")
        )
    } else {
        base_name(review.subject["path"].as_str().unwrap_or_default())
    }
}

fn list(params: &Value, store: &AlfonsoCoreStore) -> Result<Value, ReviewError> {
    let mut filter = ReviewListFilter {
        agent_id: optional_string(params, "agent")?.map(str::to_string),
        open: match params.get("open") {
            None | Some(Value::Null) => None,
            Some(Value::Bool(open)) => Some(*open),
            Some(_) => return Err(ReviewError::invalid("open must be a boolean")),
        },
        ..ReviewListFilter::default()
    };
    match params.get("subject") {
        None | Some(Value::Null) => {}
        Some(subject) => match subject["kind"].as_str() {
            Some("file") => {
                let path = subject["path"]
                    .as_str()
                    .ok_or_else(|| ReviewError::invalid("a file subject filter needs path"))?;
                let computer = match subject["computer"].as_str() {
                    Some(computer) => computer.to_string(),
                    None => local_computer(store)?,
                };
                filter.file = Some((computer, path.to_string()));
            }
            Some("diff") => filter.subject_kind = Some("diff".into()),
            Some("artifact") => {
                filter.artifact = Some(string(subject, "artifact")?.to_string());
                filter.artifact_ask = optional_string(subject, "ask")?.map(str::to_string);
            }
            _ => {
                return Err(ReviewError::invalid(
                    "subject.kind must be file, diff or artifact",
                ))
            }
        },
    }
    let limit = match params.get("limit").and_then(Value::as_u64) {
        Some(limit) => (limit as usize).clamp(1, LIST_MAX),
        None => LIST_DEFAULT,
    };
    let before = list_cursor(params, &filter)?;
    let mut reviews = store
        .review_list_page(&filter, before.as_ref(), limit + 1)
        .map_err(ReviewError::store)?;
    let has_more = reviews.len() > limit;
    reviews.truncate(limit);
    let next_cursor = if has_more {
        reviews.last().map(|last| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                serde_json::to_vec(&ListCursor {
                    version: 1,
                    filter,
                    before: ReviewListPosition {
                        created_at_ms: last.created_at_ms,
                        review_id: last.review_id.clone(),
                    },
                })
                .expect("list cursor serializes"),
            )
        })
    } else {
        None
    };
    let rows = reviews
        .iter()
        .map(|review| {
            let artifact = subject_artifact(store, &review.subject_kind, &review.subject)?;
            if review.subject_kind == "artifact" && artifact.is_none() {
                return Err(ReviewError::new("invalid_subject", "artifact no longer exists"));
            }
            let mut subject = review.subject.clone();
            if let Some(artifact) = &artifact {
                add_artifact_subject_metadata(&mut subject, Some(&artifact.mime), artifact.byte_count);
            }
            Ok(json!({
                "id": review.review_id,
                "agentId": review.agent_id,
                "subject": subject,
                "askId": review.ask_request_id,
                "createdAtMs": review.created_at_ms,
                "updatedAtMs": review.updated_at_ms,
                "rounds": review.rounds,
                "notes": review.notes,
                "openNotes": review.open_notes,
                "title": summary_title(review, artifact.as_ref().map(|record| record.title.as_str())),
                "agentReplies": review.agent_replies,
                "lastAgentReplyAtMs": review.last_agent_reply_at_ms,
            }))
        })
        .collect::<Result<Vec<_>, ReviewError>>()?;
    Ok(json!({
        "nextCursor": next_cursor,
        "reviews": rows,
    }))
}

const WATCH_PAGE: usize = 200;

/// The position `review.watch` resumes from, or the refusal that stops it.
///
/// The apps treat the cursor as opaque, so it names its review and a position
/// inside that review: `<review id>:<seq>`. A position alone cannot say which
/// review it came from (the event sequence is shared by every review), so a
/// bare number was replaced rather than extended and is now refused as
/// `legacy`. Every cursor the watch cannot serve is refused with
/// [`INVALID_CURSOR`] and a `reason` of `malformed`, `other_review`, `ahead`
/// or `legacy`, so the caller resets and reads the whole review instead of
/// waiting for events it will never see.
fn watch_cursor(
    params: &Value,
    review_id: &str,
    store: &AlfonsoCoreStore,
) -> Result<i64, ReviewError> {
    let invalid = |reason: &str| {
        let mut error = ReviewError::new(INVALID_CURSOR, "cursor is not one review.watch returned");
        error.detail = Some(json!({"reason": reason}));
        error
    };
    let text = match optional_string(params, "cursor")? {
        None => return Ok(0),
        Some(text) => text,
    };
    // Text with no colon is either a bare number from the earlier format or
    // not a cursor at all; both are refused, but only the number is `legacy`,
    // because it is the one a phone may still be holding from before.
    let Some((named, seq)) = text.rsplit_once(':') else {
        return Err(match text.parse::<i64>() {
            Ok(_) => invalid("legacy"),
            Err(_) => invalid("malformed"),
        });
    };
    let seq = seq.parse::<i64>().map_err(|_| invalid("malformed"))?;
    if named != review_id {
        return Err(invalid("other_review"));
    }
    // A cursor equal to the last event is the newest position and reads
    // nothing more; one past it cannot have come from this review.
    let last = store
        .review_last_event_seq(review_id)
        .map_err(ReviewError::store)?;
    if seq > last {
        return Err(invalid("ahead"));
    }
    Ok(seq)
}

/// The refusal code for a cursor the watch cannot resume from.
const INVALID_CURSOR: &str = "invalid_cursor";

/// The cursor to hand back for `seq`, which the apps hold verbatim.
fn watch_cursor_out(review_id: &str, seq: i64) -> String {
    format!("{review_id}:{seq}")
}

fn watch(params: &Value, store: &AlfonsoCoreStore) -> Result<Value, ReviewError> {
    let review_id = string(params, "review")?;
    load(store, review_id)?;
    let cursor = watch_cursor(params, review_id, store)?;
    let events = store
        .review_events(review_id, cursor, WATCH_PAGE)
        .map_err(ReviewError::store)?;
    let next = events.last().map_or(cursor, |event| event.seq);
    Ok(json!({
        "review": review_id,
        "events": events.iter().map(|event| json!({
            "kind": event.kind, "body": event.body, "atMs": event.at_ms,
        })).collect::<Vec<_>>(),
        "cursor": watch_cursor_out(review_id, next),
        "more": events.len() == WATCH_PAGE,
    }))
}

/// Files per `review.diff` page, and the most hunk text a page carries; a
/// page always holds at least one file, whole.
const DIFF_PAGE_FILES: usize = 50;
const DIFF_PAGE_BYTES: usize = 256 * 1024;

fn diff(params: &Value, store: &AlfonsoCoreStore) -> Result<Value, ReviewError> {
    let review_id = string(params, "review")?;
    let round = params
        .get("round")
        .and_then(Value::as_i64)
        .ok_or_else(|| ReviewError::invalid("round must be a round number"))?;
    let review = load(store, review_id)?;
    if review.subject_kind != "diff" {
        return Err(ReviewError::new(
            "not_a_diff",
            format!("Review {review_id} is not on a diff."),
        ));
    }
    if !review.rounds.iter().any(|r| r.number == round) {
        return Err(ReviewError::new(
            "round_not_found",
            format!("Review {review_id} has no round {round}."),
        ));
    }
    // A round on a version an earlier round already read shares its snapshot.
    let artifact = review
        .rounds
        .iter()
        .filter(|r| r.number <= round)
        .rev()
        .find_map(|r| r.snapshot_artifact_id.clone())
        .ok_or_else(|| {
            ReviewError::new(
                "snapshot_missing",
                format!("Round {round} has no diff snapshot."),
            )
        })?;
    let bytes = crate::artifacts_v2::read_core_file(store, &artifact)
        .map_err(|error| ReviewError::new(error.code, error.message))?;
    let snapshot: Value = serde_json::from_slice(&bytes).map_err(ReviewError::store)?;
    let start = match optional_string(params, "fileCursor")? {
        None => 0,
        Some(cursor) => cursor.parse::<usize>().map_err(|_| {
            ReviewError::new(
                "invalid_cursor",
                "fileCursor is not one review.diff returned",
            )
        })?,
    };
    let files = snapshot["files"].as_array().cloned().unwrap_or_default();
    let mut page = Vec::new();
    let mut bytes = 0;
    for file in files.iter().skip(start) {
        let size = file["hunks"].as_str().map_or(0, str::len);
        if !page.is_empty() && (page.len() == DIFF_PAGE_FILES || bytes + size > DIFF_PAGE_BYTES) {
            break;
        }
        bytes += size;
        page.push(file.clone());
    }
    let end = start + page.len();
    Ok(json!({
        "review": review_id,
        "round": round,
        "repository": snapshot["repository"],
        "base": snapshot["base"],
        "head": snapshot["head"],
        "fileCount": files.len(),
        "files": page,
        "nextFileCursor": (end < files.len()).then(|| end.to_string()),
    }))
}

#[cfg(test)]
pub mod tests;

#[cfg(test)]
mod list_tests;

#[cfg(test)]
mod snapshot_tests;
