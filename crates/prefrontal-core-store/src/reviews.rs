//! Reviews: durable notes pinned to a file or a diff, each with its own thread
//! and state, read and answered by an agent and the Alfonso apps.
//!
//! All SQL for reviews lives here, as plain data in and out. Callers validate
//! sizes and shapes before writing; the store records exactly what it is given
//! and never re-anchors a note.
//!
//! A `sendId` is recorded with what it created and matched with no time
//! condition: a repeat of the same request returns what the first one created,
//! and the same `sendId` with different content is refused.
//!
//! Each send from the user reaches the review's agent as one inbox item,
//! written in the same transaction as its notes, replies and state changes, so
//! it is delivered exactly once. A round written together with the answer to a
//! review-request ask is delivered on the ask-answer path instead.

use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::inbox::{insert_core_notice_tx, CoreNotice, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

mod round_send;
pub use round_send::{RoundReplyInput, RoundStateInput, REVIEW_SEND_TEMPLATE};

/// The inbox family of every review message to an agent.
pub const REVIEW_FAMILY: &str = "review";
/// One round of the user's notes.
pub const REVIEW_ROUND_TEMPLATE: &str = "review.round.v1";
/// One reply the user wrote under a note.
pub const REVIEW_REPLY_TEMPLATE: &str = "review.reply.v1";
/// One state change the user made on a note.
pub const REVIEW_STATE_TEMPLATE: &str = "review.state.v1";

/// Who wrote a note, reply or round, or changed a state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReviewParty {
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

impl ReviewParty {
    pub fn user() -> Self {
        Self {
            kind: "user".into(),
            id: None,
        }
    }

    pub fn agent(agent_id: &str) -> Self {
        Self {
            kind: "agent".into(),
            id: Some(agent_id.into()),
        }
    }
}

/// One note as a caller sends it.
#[derive(Clone, Debug, PartialEq)]
pub struct NoteInput {
    pub client_note_id: Option<String>,
    pub kind: String,
    pub anchor: Option<Value>,
    pub text: String,
    pub replacement: Option<String>,
    pub severity: Option<String>,
    pub attachments: Vec<String>,
}

/// The `sendId` a write carries: who sent it, the operation, and a canonical
/// fingerprint of the request without the `sendId` itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendKey {
    pub sender: String,
    pub send_id: String,
    pub operation: &'static str,
    pub fingerprint: String,
}

impl SendKey {
    /// The `sendId` a round shows the apps: only a person's app sends one.
    /// An agent's receipt holds its runner's call key, which stays internal.
    fn app_send_id(&self) -> Option<&str> {
        (self.sender == "user").then_some(self.send_id.as_str())
    }
}

/// A round's immutable document copy, or why the copy could not be captured.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ReviewSnapshot {
    Stored {
        #[serde(rename = "artifactId")]
        artifact_id: String,
        sha256: String,
        #[serde(rename = "sizeBytes")]
        size_bytes: u64,
    },
    TooLarge {
        #[serde(rename = "sizeBytes")]
        size_bytes: u64,
    },
    Unavailable {
        reason: String,
    },
}

impl ReviewSnapshot {
    pub fn artifact_id(&self) -> Option<&str> {
        match self {
            Self::Stored { artifact_id, .. } => Some(artifact_id),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CreateReviewInput {
    /// Set by tests and vectors; production lets the store mint one.
    pub review_id: Option<String>,
    pub agent_id: String,
    pub opened_by: ReviewParty,
    pub subject_kind: String,
    pub subject: Value,
    pub file_computer: Option<String>,
    pub file_path: Option<String>,
    /// The source ask and attachment label, retained for the agent's wake.
    pub attachment_source: Option<Value>,
    pub version: String,
    pub snapshot: Option<ReviewSnapshot>,
    pub notes: Vec<NoteInput>,
    pub send: Option<SendKey>,
    pub ask_request_id: Option<String>,
    /// Whether round 1 goes to the agent's inbox (a review the user opens).
    pub notify_agent: bool,
    pub now: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RoundInput {
    pub review_id: String,
    pub version: String,
    pub sender: ReviewParty,
    /// The subject at its new version.
    pub subject: Value,
    pub snapshot: Option<ReviewSnapshot>,
    pub notes: Vec<NoteInput>,
    pub send: Option<SendKey>,
    pub notify_agent: bool,
    pub now: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondInput {
    pub review_id: String,
    pub note_id: String,
    pub author: ReviewParty,
    pub text: String,
    pub send: Option<SendKey>,
    pub notify_agent: bool,
    pub now: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SetStateInput {
    pub review_id: String,
    pub note_id: String,
    pub by: ReviewParty,
    pub state: String,
    pub reason: Option<String>,
    pub send: Option<SendKey>,
    pub notify_agent: bool,
    pub now: i64,
}

/// What a write created (or, on a repeat, what the first write created).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ReviewWrite {
    pub review_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub round: Option<i64>,
    /// `(clientNoteId, note id)` for each note the write created, in order.
    pub notes: Vec<(Option<String>, String)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub replies: Vec<RoundReplyReceipt>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub states: Vec<RoundStateReceipt>,
    /// True when the `sendId` had been seen and nothing new was written.
    pub replayed: bool,
    /// There was no open ask to carry the review reply's notice.
    #[serde(skip)]
    pub legacy_reply_push: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct RoundReplyReceipt {
    pub note: String,
    pub reply: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct RoundStateReceipt {
    pub note: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Why a write was refused. Nothing was written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReviewRefusal {
    ReviewNotFound,
    NoteNotFound,
    RoundNoteNotFound {
        part: &'static str,
        index: usize,
        note: String,
    },
    AttachmentChanged,
    /// The `sendId` was used before for a different request.
    SendIdConflict {
        operation: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ReplyRecord {
    pub reply_id: String,
    pub note_id: String,
    pub author: ReviewParty,
    pub text: String,
    pub created_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NoteRecord {
    pub note_id: String,
    pub seq: i64,
    pub round: i64,
    pub client_note_id: Option<String>,
    pub author: ReviewParty,
    pub kind: String,
    pub anchor: Option<Value>,
    pub text: String,
    pub replacement: Option<String>,
    pub severity: Option<String>,
    pub attachments: Vec<String>,
    pub state: String,
    pub state_reason: Option<String>,
    pub state_by: Option<ReviewParty>,
    pub state_at_ms: Option<i64>,
    pub created_at_ms: i64,
    pub replies: Vec<ReplyRecord>,
}

/// Where the inbox item that carries a round to the agent stands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RoundDelivery {
    pub item_id: String,
    pub state: String,
    pub retired_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RoundRecord {
    pub number: i64,
    pub version: String,
    pub sender: ReviewParty,
    pub send_id: Option<String>,
    pub snapshot_artifact_id: Option<String>,
    pub snapshot: Option<ReviewSnapshot>,
    pub created_at_ms: i64,
    pub delivery: Option<RoundDelivery>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ReviewRecord {
    pub review_id: String,
    pub agent_id: String,
    pub opened_by: ReviewParty,
    pub subject_kind: String,
    pub subject: Value,
    pub attachment_source: Option<Value>,
    pub ask_request_id: Option<String>,
    pub answer_round: Option<i64>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub rounds: Vec<RoundRecord>,
    pub notes: Vec<NoteRecord>,
}

impl ReviewRecord {
    /// The ask carrying this review's attachment, including person-opened reviews
    /// that have no review-request ask of their own.
    pub fn attachment_ask_id(&self) -> Option<&str> {
        self.ask_request_id.as_deref().or_else(|| {
            self.attachment_source
                .as_ref()
                .and_then(|source| source["ask"].as_str())
                .or_else(|| self.subject["ask"].as_str())
        })
    }
}

// Match the leading expression of review_by_linked_ask. Queries alias review as r.
pub(crate) const REVIEW_ASK_LINK: &str = "COALESCE(r.ask_request_id, json_extract(r.attachment_source_json,'$.ask'), json_extract(r.subject_json,'$.ask'))";

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ReviewSummary {
    pub review_id: String,
    pub agent_id: String,
    pub subject_kind: String,
    pub subject: Value,
    pub ask_request_id: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub rounds: i64,
    pub notes: i64,
    pub open_notes: i64,
    pub agent_replies: i64,
    pub last_agent_reply_at_ms: Option<i64>,
}

/// `review.list`'s filters. A file filter matches computer and path across
/// versions, never the sha256.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ReviewListFilter {
    pub file: Option<(String, String)>,
    pub artifact: Option<String>,
    pub artifact_ask: Option<String>,
    pub subject_kind: Option<String>,
    pub agent_id: Option<String>,
    pub open: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReviewListPosition {
    pub created_at_ms: i64,
    pub review_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ReviewEvent {
    pub seq: i64,
    pub kind: String,
    pub body: Value,
    pub at_ms: i64,
}

fn review_list_sql(filter: &ReviewListFilter, has_cursor: bool) -> String {
    // Optional predicates are assembled rather than expressed as ORs so
    // SQLite can seek the agent's creation-order index on every page.
    let mut conditions = vec!["1=1"];
    if filter.file.is_some() {
        conditions.push("r.file_computer=?1 AND r.file_path=?2");
    }
    if filter.subject_kind.is_some() {
        conditions.push("r.subject_kind=?3");
    }
    if filter.agent_id.is_some() {
        conditions.push("r.agent_id=?4");
    }
    if filter.artifact.is_some() {
        conditions
            .push("r.subject_kind='artifact' AND json_extract(r.subject_json,'$.artifact')=?9");
    } else {
        conditions.push("?9 IS NULL");
    }
    if filter.artifact_ask.is_some() {
        conditions.push("json_extract(r.subject_json,'$.ask')=?10");
    } else {
        conditions.push("?10 IS NULL");
    }
    if filter.open.is_some() {
        conditions.push("(?5=1) = EXISTS (SELECT 1 FROM review_note n WHERE n.review_id=r.review_id AND n.state='open')");
    }
    if has_cursor {
        conditions.push("(r.created_at_ms,r.review_id) < (?7,?8)");
    } else {
        conditions.push("?7 IS NULL AND ?8 IS NULL");
    }
    format!(
                "SELECT r.review_id,r.agent_id,r.subject_kind,r.subject_json,r.ask_request_id,
                    r.created_at_ms,r.updated_at_ms,
                    (SELECT COUNT(*) FROM review_round x WHERE x.review_id=r.review_id),
                    (SELECT COUNT(*) FROM review_note n WHERE n.review_id=r.review_id),
                    (SELECT COUNT(*) FROM review_note n WHERE n.review_id=r.review_id AND n.state='open'),
                    (SELECT COUNT(*) FROM review_reply p WHERE p.review_id=r.review_id AND p.author_kind='agent'),
                    (SELECT MAX(p.created_at_ms) FROM review_reply p WHERE p.review_id=r.review_id AND p.author_kind='agent')
                 FROM review r
                  WHERE {}
                  ORDER BY r.created_at_ms DESC, r.review_id DESC LIMIT ?6", conditions.join(" AND "))
}

fn party(kind: String, id: Option<String>) -> ReviewParty {
    ReviewParty { kind, id }
}

fn json_text(value: &Value) -> String {
    serde_json::to_string(value).expect("JSON values always serialize")
}

fn parse_json(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or(Value::Null)
}

/// What the `sendId` recorded, or `None` when it is new. No time condition:
/// a repeat days later still finds the first write.
fn send_replay(
    tx: &Connection,
    send: &SendKey,
) -> rusqlite::Result<Option<Result<ReviewWrite, ReviewRefusal>>> {
    let row: Option<(String, String, String)> = tx
        .query_row(
            "SELECT operation, fingerprint, result_json FROM review_send
             WHERE sender=?1 AND send_id=?2",
            params![send.sender, send.send_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((operation, fingerprint, result)) = row else {
        return Ok(None);
    };
    if operation != send.operation || fingerprint != send.fingerprint {
        return Ok(Some(Err(ReviewRefusal::SendIdConflict { operation })));
    }
    Ok(Some(Ok(recorded_write(&parse_json(&result)))))
}

fn recorded_write(result: &Value) -> ReviewWrite {
    ReviewWrite {
        legacy_reply_push: false,
        review_id: result["review"].as_str().unwrap_or_default().to_string(),
        round: result["round"].as_i64(),
        notes: result["notes"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|pair| {
                (
                    pair[0].as_str().map(str::to_string),
                    pair[1].as_str().unwrap_or_default().to_string(),
                )
            })
            .collect(),
        note: result["note"].as_str().map(str::to_string),
        reply: result["reply"].as_str().map(str::to_string),
        replies: serde_json::from_value(result["replies"].clone()).unwrap_or_default(),
        states: serde_json::from_value(result["states"].clone()).unwrap_or_default(),
        replayed: true,
    }
}

fn record_send(
    tx: &Connection,
    send: &SendKey,
    write: &ReviewWrite,
    now: i64,
) -> rusqlite::Result<()> {
    let mut result = json!({
        "review": write.review_id,
        "round": write.round,
        "notes": write.notes.iter().map(|(client, id)| json!([client, id])).collect::<Vec<_>>(),
        "note": write.note,
        "reply": write.reply,
    });
    if !write.replies.is_empty() || !write.states.is_empty() {
        result["replies"] = json!(write.replies);
        result["states"] = json!(write.states);
    }
    tx.execute(
        "INSERT INTO review_send(sender,send_id,operation,fingerprint,review_id,result_json,created_at_ms)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![
            send.sender,
            send.send_id,
            send.operation,
            send.fingerprint,
            write.review_id,
            json_text(&result),
            now
        ],
    )?;
    Ok(())
}

fn record_event(
    tx: &Connection,
    review_id: &str,
    kind: &str,
    body: &Value,
    now: i64,
) -> rusqlite::Result<i64> {
    tx.execute(
        "INSERT INTO review_event(review_id,kind,body_json,at_ms) VALUES(?1,?2,?3,?4)",
        params![review_id, kind, json_text(body), now],
    )?;
    Ok(tx.last_insert_rowid())
}

fn insert_notes(
    tx: &Connection,
    review_id: &str,
    round: i64,
    author: &ReviewParty,
    notes: &[NoteInput],
    now: i64,
) -> rusqlite::Result<Vec<(Option<String>, String)>> {
    let mut created = Vec::with_capacity(notes.len());
    for note in notes {
        let seq: i64 = tx.query_row(
            "UPDATE review SET next_note=next_note+1 WHERE review_id=?1 RETURNING next_note-1",
            [review_id],
            |r| r.get(0),
        )?;
        let note_id = format!("n{seq}");
        tx.execute(
            "INSERT INTO review_note(review_id,note_id,seq,round,client_note_id,author_kind,author_id,
                kind,anchor_json,text,replacement,severity,attachments_json,created_at_ms)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
            params![
                review_id,
                note_id,
                seq,
                round,
                note.client_note_id,
                author.kind,
                author.id,
                note.kind,
                note.anchor.as_ref().map(json_text),
                note.text,
                note.replacement,
                note.severity,
                json_text(&json!(note.attachments)),
                now
            ],
        )?;
        created.push((note.client_note_id.clone(), note_id));
    }
    Ok(created)
}

fn insert_round(
    tx: &Connection,
    review_id: &str,
    number: i64,
    version: &str,
    sender: &ReviewParty,
    send_id: Option<&str>,
    snapshot: Option<&ReviewSnapshot>,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO review_round(review_id,number,version,sender_kind,sender_id,send_id,
            snapshot_artifact_id,created_at_ms,snapshot_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![
            review_id,
            number,
            version,
            sender.kind,
            sender.id,
            send_id,
            snapshot.and_then(ReviewSnapshot::artifact_id),
            now,
            snapshot.map(|s| serde_json::to_string(s).expect("snapshot serializes"))
        ],
    )?;
    Ok(())
}

fn review_owner(
    tx: &Connection,
    review_id: &str,
) -> rusqlite::Result<Option<(String, Option<String>)>> {
    tx.query_row(
        "SELECT agent_id,ask_request_id FROM review WHERE review_id=?1",
        [review_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

fn note_exists(tx: &Connection, review_id: &str, note_id: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM review_note WHERE review_id=?1 AND note_id=?2)",
        params![review_id, note_id],
        |r| r.get(0),
    )
}

/// One inbox item for the review's agent. The item names only ids; core's
/// template renders the message from the review at delivery, so nothing in
/// it is cut to fit the inbox.
fn notify_agent_tx(
    tx: &Transaction<'_>,
    agent_id: &str,
    template: &'static str,
    key: String,
    slots: Map<String, Value>,
    now: i64,
) -> rusqlite::Result<()> {
    let mut source = slots.clone();
    source.insert("key".into(), json!(key));
    let notice = CoreNotice {
        family: REVIEW_FAMILY,
        idempotency_key: key,
        text: String::new(),
        read_more: format!(
            "review(action=\"read\", review=\"{}\")",
            slots
                .get("review")
                .and_then(Value::as_str)
                .unwrap_or_default()
        ),
        source: Value::Object(source),
        template: Some(template),
        slots,
        replace_key: None,
        attention: Attention::Wake,
    };
    insert_core_notice_tx(tx, &InboxTarget::Head(agent_id.to_string()), &notice, now)?;
    Ok(())
}

/// The inbox key of a round's message: one per round.
pub fn round_notice_key(review_id: &str, round: i64) -> String {
    format!("{REVIEW_FAMILY}:{review_id}:round:{round}")
}

fn slots(entries: &[(&str, Value)]) -> Map<String, Value> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_string(), value.clone()))
        .collect()
}

fn notify_round_tx(
    tx: &Transaction<'_>,
    agent_id: &str,
    review_id: &str,
    round: i64,
    now: i64,
) -> rusqlite::Result<()> {
    notify_agent_tx(
        tx,
        agent_id,
        REVIEW_ROUND_TEMPLATE,
        round_notice_key(review_id, round),
        slots(&[("review", json!(review_id)), ("round", json!(round))]),
        now,
    )
}

fn create_tx(
    tx: &Transaction<'_>,
    input: &CreateReviewInput,
) -> rusqlite::Result<Result<ReviewWrite, ReviewRefusal>> {
    if let Some(send) = &input.send {
        if let Some(replay) = send_replay(tx, send)? {
            return Ok(replay);
        }
    }
    crate::agent_move::review_write(tx, &input.agent_id, input.ask_request_id.as_deref())?;
    crate::folder_change::admit_agent(tx, &input.agent_id)?;
    if let Some(path) = input.file_path.as_deref() {
        crate::folder_change::admit_folder(tx, None, path)?;
    }
    let review_id = match &input.review_id {
        Some(id) => id.clone(),
        None => tx.query_row("SELECT 'rv_' || lower(hex(randomblob(8)))", [], |r| {
            r.get(0)
        })?,
    };
    tx.execute(
        "INSERT INTO review(review_id,agent_id,opened_by_kind,opened_by_id,subject_kind,subject_json,
            file_computer,file_path,ask_request_id,created_at_ms,updated_at_ms,attachment_source_json)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,?11)",
        params![
            review_id,
            input.agent_id,
            input.opened_by.kind,
            input.opened_by.id,
            input.subject_kind,
            json_text(&input.subject),
            input.file_computer,
            input.file_path,
            input.ask_request_id,
            input.now,
            input.attachment_source.as_ref().map(json_text)
        ],
    )?;
    insert_round(
        tx,
        &review_id,
        1,
        &input.version,
        &input.opened_by,
        input.send.as_ref().and_then(SendKey::app_send_id),
        input.snapshot.as_ref(),
        input.now,
    )?;
    let notes = insert_notes(tx, &review_id, 1, &input.opened_by, &input.notes, input.now)?;
    record_event(
        tx,
        &review_id,
        "round",
        &json!({"round": 1, "notes": notes.iter().map(|(_, id)| id).collect::<Vec<_>>()}),
        input.now,
    )?;
    if input.notify_agent {
        notify_round_tx(tx, &input.agent_id, &review_id, 1, input.now)?;
    }
    let write = ReviewWrite {
        review_id,
        legacy_reply_push: false,
        round: Some(1),
        notes,
        note: None,
        reply: None,
        replies: Vec::new(),
        states: Vec::new(),
        replayed: false,
    };
    if let Some(send) = &input.send {
        record_send(tx, send, &write, input.now)?;
    }
    Ok(Ok(write))
}

/// Write a round on an existing transaction as an ordinary review write.
pub(crate) fn round_tx(
    tx: &Transaction<'_>,
    input: &RoundInput,
) -> rusqlite::Result<Result<ReviewWrite, ReviewRefusal>> {
    write_round_tx(tx, input, RoundWrite::Ordinary)
}

enum RoundWrite<'a> {
    Ordinary,
    AskAnswer(&'a str),
}

fn write_round_tx(
    tx: &Transaction<'_>,
    input: &RoundInput,
    write: RoundWrite<'_>,
) -> rusqlite::Result<Result<ReviewWrite, ReviewRefusal>> {
    if let Some(send) = &input.send {
        if let Some(replay) = send_replay(tx, send)? {
            return Ok(replay);
        }
    }
    let Some((agent_id, ask)) = review_owner(tx, &input.review_id)? else {
        return Ok(Err(ReviewRefusal::ReviewNotFound));
    };
    match write {
        RoundWrite::Ordinary => crate::agent_move::review_write(tx, &agent_id, ask.as_deref())?,
        // The answer and its round must commit together. When writing both,
        // check whether the move froze the ask rather than the review's owner.
        RoundWrite::AskAnswer(request) if ask.as_deref() == Some(request) => {
            crate::agent_move::ask_write(tx, request)?;
        }
        RoundWrite::AskAnswer(_) => return Err(rusqlite::Error::InvalidQuery),
    }
    let write = append_round_tx(tx, input)?;
    if input.notify_agent {
        if let Some(number) = write.round {
            notify_round_tx(tx, &agent_id, &input.review_id, number, input.now)?;
        }
    }
    if let Some(send) = &input.send {
        record_send(tx, send, &write, input.now)?;
    }
    Ok(Ok(write))
}

fn append_round_tx(tx: &Transaction<'_>, input: &RoundInput) -> rusqlite::Result<ReviewWrite> {
    use crate::ask::review_news;
    let previous_round: Option<(i64, String)> = tx.query_row(
        "SELECT number,version FROM review_round WHERE review_id=?1 ORDER BY number DESC LIMIT 1",
        [&input.review_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    let number = previous_round.as_ref().map_or(1, |(number, _)| number + 1);
    // Notes on an unchanged version share its existing copy, including an
    // unavailable/oversize result. They never create another artifact.
    let previous: Option<String> = tx
        .query_row(
            "SELECT snapshot_json FROM review_round WHERE review_id=?1 AND version=?2
         AND number=(SELECT MAX(number) FROM review_round WHERE review_id=?1)",
            params![input.review_id, input.version],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let previous = previous.and_then(|s| serde_json::from_str::<ReviewSnapshot>(&s).ok());
    let snapshot = previous.as_ref().or(input.snapshot.as_ref());
    insert_round(
        tx,
        &input.review_id,
        number,
        &input.version,
        &input.sender,
        input.send.as_ref().and_then(SendKey::app_send_id),
        snapshot,
        input.now,
    )?;
    if snapshot.is_none() {
        // Older diff rounds predate snapshot metadata but still own an artifact.
        tx.execute(
            "UPDATE review_round SET snapshot_artifact_id=(
                SELECT snapshot_artifact_id FROM review_round
                WHERE review_id=?1 AND number=?2-1 AND version=?3)
             WHERE review_id=?1 AND number=?2",
            params![input.review_id, number, input.version],
        )?;
    }
    tx.execute(
        "UPDATE review SET subject_json=?2, updated_at_ms=?3 WHERE review_id=?1",
        params![input.review_id, json_text(&input.subject), input.now],
    )?;
    let notes = insert_notes(
        tx,
        &input.review_id,
        number,
        &input.sender,
        &input.notes,
        input.now,
    )?;
    record_event(
        tx,
        &input.review_id,
        "round",
        &json!({"round": number, "version": input.version, "sender": input.sender,
            "notes": notes.iter().map(|(_, id)| id).collect::<Vec<_>>()}),
        input.now,
    )?;
    if let Some((_, version)) = previous_round {
        let flags = if version == input.version {
            review_news::REPLIED
        } else {
            review_news::CHANGED
        };
        review_news::for_review_in(tx, &input.review_id, &input.sender, input.now, flags)?;
    }
    Ok(ReviewWrite {
        review_id: input.review_id.clone(),
        legacy_reply_push: false,
        round: Some(number),
        notes,
        note: None,
        reply: None,
        replies: Vec::new(),
        states: Vec::new(),
        replayed: false,
    })
}

fn respond_tx(
    tx: &Transaction<'_>,
    input: &RespondInput,
) -> rusqlite::Result<Result<ReviewWrite, ReviewRefusal>> {
    if let Some(send) = &input.send {
        if let Some(replay) = send_replay(tx, send)? {
            return Ok(replay);
        }
    }
    let Some((agent_id, ask)) = review_owner(tx, &input.review_id)? else {
        return Ok(Err(ReviewRefusal::ReviewNotFound));
    };
    crate::agent_move::review_write(tx, &agent_id, ask.as_deref())?;
    if !note_exists(tx, &input.review_id, &input.note_id)? {
        return Ok(Err(ReviewRefusal::NoteNotFound));
    }
    let (reply_id, legacy_reply_push) = append_reply_tx(tx, input)?;
    if input.notify_agent {
        notify_agent_tx(
            tx,
            &agent_id,
            REVIEW_REPLY_TEMPLATE,
            format!("{REVIEW_FAMILY}:{}:reply:{reply_id}", input.review_id),
            slots(&[
                ("review", json!(input.review_id)),
                ("note", json!(input.note_id)),
                ("reply", json!(reply_id)),
            ]),
            input.now,
        )?;
    }
    let write = ReviewWrite {
        review_id: input.review_id.clone(),
        round: None,
        notes: Vec::new(),
        note: Some(input.note_id.clone()),
        reply: Some(reply_id),
        legacy_reply_push,
        replies: Vec::new(),
        states: Vec::new(),
        replayed: false,
    };
    if let Some(send) = &input.send {
        record_send(tx, send, &write, input.now)?;
    }
    Ok(Ok(write))
}

fn append_reply_tx(tx: &Transaction<'_>, input: &RespondInput) -> rusqlite::Result<(String, bool)> {
    use crate::ask::review_news;
    let seq: i64 = tx.query_row(
        "UPDATE review SET next_reply=next_reply+1, updated_at_ms=?2 WHERE review_id=?1
         RETURNING next_reply-1",
        params![input.review_id, input.now],
        |r| r.get(0),
    )?;
    let reply_id = format!("r{seq}");
    tx.execute(
        "INSERT INTO review_reply(review_id,reply_id,note_id,author_kind,author_id,text,send_id,created_at_ms)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            input.review_id,
            reply_id,
            input.note_id,
            input.author.kind,
            input.author.id,
            input.text,
            input.send.as_ref().map(|send| send.send_id.as_str()),
            input.now
        ],
    )?;
    record_event(
        tx,
        &input.review_id,
        "reply",
        &json!({"note": input.note_id, "reply": reply_id, "author": input.author,
            "text": input.text, "createdAtMs": input.now}),
        input.now,
    )?;
    let carried = review_news::for_review_in(
        tx,
        &input.review_id,
        &input.author,
        input.now,
        review_news::REPLIED,
    )?;
    Ok((reply_id, input.author.kind == "agent" && !carried))
}

fn set_state_tx(
    tx: &Transaction<'_>,
    input: &SetStateInput,
) -> rusqlite::Result<Result<ReviewWrite, ReviewRefusal>> {
    if let Some(send) = &input.send {
        if let Some(replay) = send_replay(tx, send)? {
            return Ok(replay);
        }
    }
    let Some((agent_id, ask)) = review_owner(tx, &input.review_id)? else {
        return Ok(Err(ReviewRefusal::ReviewNotFound));
    };
    crate::agent_move::review_write(tx, &agent_id, ask.as_deref())?;
    if !note_exists(tx, &input.review_id, &input.note_id)? {
        return Ok(Err(ReviewRefusal::NoteNotFound));
    }
    let (event, reason) = apply_state_tx(tx, input)?;
    if input.notify_agent {
        let mut entries = vec![
            ("review", json!(input.review_id)),
            ("note", json!(input.note_id)),
            ("state", json!(input.state)),
        ];
        if let Some(reason) = &reason {
            entries.push(("reason", json!(reason)));
        }
        notify_agent_tx(
            tx,
            &agent_id,
            REVIEW_STATE_TEMPLATE,
            format!("{REVIEW_FAMILY}:{}:state:{event}", input.review_id),
            slots(&entries),
            input.now,
        )?;
    }
    let write = ReviewWrite {
        review_id: input.review_id.clone(),
        round: None,
        notes: Vec::new(),
        note: Some(input.note_id.clone()),
        reply: None,
        legacy_reply_push: false,
        replies: Vec::new(),
        states: Vec::new(),
        replayed: false,
    };
    if let Some(send) = &input.send {
        record_send(tx, send, &write, input.now)?;
    }
    Ok(Ok(write))
}

fn apply_state_tx(
    tx: &Transaction<'_>,
    input: &SetStateInput,
) -> rusqlite::Result<(i64, Option<String>)> {
    use crate::ask::review_news;
    // Either side may change a state at any time; the newest change wins.
    let changed = input.by.kind == "agent"
        && tx.query_row(
            "SELECT state<>?3 FROM review_note WHERE review_id=?1 AND note_id=?2",
            params![input.review_id, input.note_id, input.state],
            |row| row.get::<_, bool>(0),
        )?;
    let reason = (input.state == "wont_fix")
        .then_some(input.reason.clone())
        .flatten();
    tx.execute(
        "UPDATE review_note SET state=?3, state_reason=?4, state_by_kind=?5, state_by_id=?6, state_at_ms=?7
         WHERE review_id=?1 AND note_id=?2",
        params![
            input.review_id,
            input.note_id,
            input.state,
            reason,
            input.by.kind,
            input.by.id,
            input.now
        ],
    )?;
    tx.execute(
        "UPDATE review SET updated_at_ms=?2 WHERE review_id=?1",
        params![input.review_id, input.now],
    )?;
    let event = record_event(
        tx,
        &input.review_id,
        "state",
        &json!({"note": input.note_id, "state": input.state, "reason": reason, "by": input.by}),
        input.now,
    )?;
    if changed {
        review_news::for_review_in(
            tx,
            &input.review_id,
            &input.by,
            input.now,
            review_news::REPLIED,
        )?;
    }
    Ok((event, reason))
}

fn read_review(c: &Connection, review_id: &str) -> rusqlite::Result<Option<ReviewRecord>> {
    let head = c
        .query_row(
            "SELECT review_id,agent_id,opened_by_kind,opened_by_id,subject_kind,subject_json,
                ask_request_id,answer_round,created_at_ms,updated_at_ms,attachment_source_json
             FROM review WHERE review_id=?1",
            [review_id],
            |r| {
                Ok(ReviewRecord {
                    review_id: r.get(0)?,
                    agent_id: r.get(1)?,
                    opened_by: party(r.get(2)?, r.get(3)?),
                    subject_kind: r.get(4)?,
                    subject: parse_json(&r.get::<_, String>(5)?),
                    ask_request_id: r.get(6)?,
                    answer_round: r.get(7)?,
                    created_at_ms: r.get(8)?,
                    updated_at_ms: r.get(9)?,
                    attachment_source: r.get::<_, Option<String>>(10)?.map(|s| parse_json(&s)),
                    rounds: Vec::new(),
                    notes: Vec::new(),
                })
            },
        )
        .optional()?;
    let Some(mut review) = head else {
        return Ok(None);
    };
    review.rounds = c
        .prepare(
            "SELECT r.number,r.version,r.sender_kind,r.sender_id,r.send_id,r.snapshot_artifact_id,
                 r.created_at_ms,i.item_id,i.state,i.retired_reason,r.snapshot_json
             FROM review_round r
             LEFT JOIN inbox_item i ON i.principal='core' AND i.delegated_source=?2
                AND i.target_kind='head' AND i.target_id=?3
                AND i.idempotency_key=('review:' || r.review_id || ':round:' || r.number)
             WHERE r.review_id=?1 ORDER BY r.number",
        )?
        .query_map(params![review_id, REVIEW_FAMILY, review.agent_id], |r| {
            let item: Option<String> = r.get(7)?;
            Ok(RoundRecord {
                number: r.get(0)?,
                version: r.get(1)?,
                sender: party(r.get(2)?, r.get(3)?),
                send_id: r.get(4)?,
                snapshot_artifact_id: r.get(5)?,
                snapshot: r
                    .get::<_, Option<String>>(10)?
                    .and_then(|s| serde_json::from_str(&s).ok()),
                created_at_ms: r.get(6)?,
                delivery: match item {
                    Some(item_id) => Some(RoundDelivery {
                        item_id,
                        state: r.get(8)?,
                        retired_reason: r.get(9)?,
                    }),
                    None => None,
                },
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut replies = c
        .prepare(
            "SELECT reply_id,note_id,author_kind,author_id,text,created_at_ms FROM review_reply
             WHERE review_id=?1 ORDER BY created_at_ms, CAST(substr(reply_id,2) AS INTEGER)",
        )?
        .query_map([review_id], |r| {
            Ok(ReplyRecord {
                reply_id: r.get(0)?,
                note_id: r.get(1)?,
                author: party(r.get(2)?, r.get(3)?),
                text: r.get(4)?,
                created_at_ms: r.get(5)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    review.notes = c
        .prepare(
            "SELECT note_id,seq,round,client_note_id,author_kind,author_id,kind,anchor_json,text,
                replacement,severity,attachments_json,state,state_reason,state_by_kind,state_by_id,
                state_at_ms,created_at_ms
             FROM review_note WHERE review_id=?1 ORDER BY seq",
        )?
        .query_map([review_id], |r| {
            let anchor: Option<String> = r.get(7)?;
            let state_by_kind: Option<String> = r.get(14)?;
            Ok(NoteRecord {
                note_id: r.get(0)?,
                seq: r.get(1)?,
                round: r.get(2)?,
                client_note_id: r.get(3)?,
                author: party(r.get(4)?, r.get(5)?),
                kind: r.get(6)?,
                anchor: anchor.as_deref().map(parse_json),
                text: r.get(8)?,
                replacement: r.get(9)?,
                severity: r.get(10)?,
                attachments: serde_json::from_str(&r.get::<_, String>(11)?).unwrap_or_default(),
                state: r.get(12)?,
                state_reason: r.get(13)?,
                state_by: match state_by_kind {
                    Some(kind) => Some(party(kind, r.get(15)?)),
                    None => None,
                },
                state_at_ms: r.get(16)?,
                created_at_ms: r.get(17)?,
                replies: Vec::new(),
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for note in &mut review.notes {
        let (mine, rest): (Vec<_>, Vec<_>) = replies
            .into_iter()
            .partition(|reply| reply.note_id == note.note_id);
        note.replies = mine;
        replies = rest;
    }
    Ok(Some(review))
}

fn current_ask_artifact(c: &Connection, review: &ReviewRecord) -> rusqlite::Result<Option<String>> {
    let Some(ask) = review.attachment_ask_id() else {
        return Ok(None);
    };
    let Some(artifact) = review.subject["artifact"].as_str() else {
        return Ok(None);
    };
    // Only explicit replacements connect versions of the reviewed file. A
    // matching title or checksum on another attachment does not establish identity.
    c.query_row(
        "WITH RECURSIVE lineage(artifact_id,revision) AS (
            SELECT ?2,0
            UNION
            SELECT e.replacing_artifact_id,e.revision
            FROM ask_artifact_replacement e JOIN lineage l
              ON e.replaced_artifact_id=l.artifact_id
            WHERE e.request_id=?1 AND e.revision>l.revision
         )
         SELECT a.artifact_id FROM lineage l JOIN ask_artifact a
           ON a.request_id=?1 AND a.artifact_id=l.artifact_id AND a.is_current=1
         ORDER BY (a.artifact_id=?2) DESC,l.revision DESC LIMIT 1",
        params![ask, artifact],
        |row| row.get(0),
    )
    .optional()
}

/// Write a requested review in the transaction that files its question, so that neither can
/// exist without the other. Only an earlier version could leave the review alone, and then a
/// repeat of that call finds it here and adds the question.
pub(crate) fn create_with_question_tx(
    tx: &Transaction<'_>,
    input: &CreateReviewInput,
) -> rusqlite::Result<()> {
    match create_tx(tx, input)? {
        Ok(write) if input.review_id.as_ref() == Some(&write.review_id) => Ok(()),
        _ => Err(rusqlite::Error::InvalidParameterName(
            "the review could not be written".into(),
        )),
    }
}

impl AlfonsoCoreStore {
    fn review_write<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<Result<T, ReviewRefusal>>,
    ) -> Result<Result<T, ReviewRefusal>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let outcome = f(&tx)?;
            // A refusal writes nothing.
            if outcome.is_ok() {
                tx.commit_input()?;
            }
            Ok(outcome)
        })
    }

    /// Open a review with its first round of notes.
    pub fn review_create(
        &self,
        input: &CreateReviewInput,
    ) -> Result<Result<ReviewWrite, ReviewRefusal>, CoreStoreError> {
        let outcome = self.review_write(|tx| create_tx(tx, input));
        if matches!(input.subject_kind.as_str(), "file" | "diff") {
            self.release_unused_review_snapshot(input.snapshot.as_ref())?;
        }
        outcome
    }

    /// Add a round: a new version of the subject, with any notes on it.
    pub fn review_round(
        &self,
        input: &RoundInput,
    ) -> Result<Result<ReviewWrite, ReviewRefusal>, CoreStoreError> {
        let outcome = self.review_write(|tx| round_tx(tx, input));
        if matches!(input.subject["kind"].as_str(), Some("file" | "diff")) {
            self.release_unused_review_snapshot(input.snapshot.as_ref())?;
        }
        outcome
    }

    /// The current attachment descended from an artifact review's subject.
    pub fn review_current_ask_artifact(
        &self,
        review: &ReviewRecord,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| current_ask_artifact(c, review))
    }

    /// Advance an agent's review and its ask's subject in the same transaction.
    pub fn review_round_with_ask_artifact(
        &self,
        input: &RoundInput,
        request_id: &str,
        artifact_id: &str,
    ) -> Result<Result<ReviewWrite, ReviewRefusal>, CoreStoreError> {
        let outcome = self.review_write(|tx| {
            let review = read_review(tx, &input.review_id)?
                .filter(|review| review.attachment_ask_id() == Some(request_id))
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let reuses_attachment = review.subject_kind == "artifact";
            if reuses_attachment
                && (current_ask_artifact(tx, &review)?.as_deref() != Some(artifact_id)
                    || input.subject["artifact"].as_str() != Some(artifact_id))
            {
                return Ok(Err(ReviewRefusal::AttachmentChanged));
            }
            let write = round_tx(tx, input)?;
            if !reuses_attachment && write.as_ref().is_ok_and(|write| !write.replayed) {
                crate::ask::replace_review_subject_conn(tx, request_id, artifact_id, input.now)?;
            }
            Ok(write)
        });
        self.release_unused_review_snapshot(input.snapshot.as_ref())?;
        outcome
    }

    /// Publish an artifact review's prepared copy only if its attachment is still current.
    pub fn review_round_with_refreshed_ask_artifact(
        &self,
        input: &RoundInput,
        request_id: &str,
        previous: &str,
    ) -> Result<Result<ReviewWrite, ReviewRefusal>, CoreStoreError> {
        self.review_write(|tx| {
            // Look for the receipt before replacing the attachment: a repeated
            // call must not add its copy to the question a second time.
            if let Some(send) = &input.send {
                if let Some(replay) = send_replay(tx, send)? {
                    return Ok(replay);
                }
            }
            let Some(review) = read_review(tx, &input.review_id)? else {
                return Ok(Err(ReviewRefusal::ReviewNotFound));
            };
            let artifact = input.subject["artifact"]
                .as_str()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            if review.subject_kind != "artifact" || review.attachment_ask_id() != Some(request_id) {
                return Err(rusqlite::Error::InvalidQuery);
            }
            if current_ask_artifact(tx, &review)?.as_deref() != Some(previous)
                || !crate::ask::lineage::replace_review_attachment_in(
                    tx, request_id, previous, artifact, input.now,
                )?
            {
                return Ok(Err(ReviewRefusal::AttachmentChanged));
            }
            let revision: Option<i64> = tx.query_row(
                "SELECT added_revision FROM ask_artifact WHERE request_id=?1 AND artifact_id=?2",
                params![request_id, artifact],
                |row| row.get(0),
            )?;
            let mut input = input.clone();
            input.subject["askRevision"] = json!(revision);
            round_tx(tx, &input)
        })
    }

    // Capture happens before the round transaction. A rejected/replayed write,
    // or a concurrent same-version write, may not use its prepared artifact.
    pub fn release_unused_review_snapshot(
        &self,
        snapshot: Option<&ReviewSnapshot>,
    ) -> Result<(), CoreStoreError> {
        let Some(id) = snapshot.and_then(ReviewSnapshot::artifact_id) else {
            return Ok(());
        };
        self.with_board_input(|c| {
            c.execute(
                "DELETE FROM artifact WHERE artifact_id=?1
                AND NOT EXISTS (SELECT 1 FROM review_round WHERE snapshot_artifact_id=?1)
                AND NOT EXISTS (SELECT 1 FROM ask_artifact WHERE artifact_id=?1)",
                [id],
            )?;
            Ok(())
        })
    }

    /// Add a reply under a note.
    pub fn review_respond(
        &self,
        input: &RespondInput,
    ) -> Result<Result<ReviewWrite, ReviewRefusal>, CoreStoreError> {
        self.review_write(|tx| respond_tx(tx, input))
    }

    /// Set a note's state; the newest change wins.
    pub fn review_set_state(
        &self,
        input: &SetStateInput,
    ) -> Result<Result<ReviewWrite, ReviewRefusal>, CoreStoreError> {
        self.review_write(|tx| set_state_tx(tx, input))
    }

    /// An agent's reply, optionally with a state change, in one transaction.
    /// Neither goes to the agent's own inbox. `receipt` covers both parts, so
    /// a repeated call writes neither again; giving each part the same key
    /// would make the state change look like a repeat of the reply.
    pub fn review_agent_reply(
        &self,
        reply: Option<&RespondInput>,
        state: Option<&SetStateInput>,
        receipt: Option<&SendKey>,
    ) -> Result<Result<ReviewWrite, ReviewRefusal>, CoreStoreError> {
        self.review_write(|tx| {
            if let Some(receipt) = receipt {
                if let Some(replay) = send_replay(tx, receipt)? {
                    return Ok(replay);
                }
            }
            let now = reply
                .map(|reply| reply.now)
                .or(state.map(|state| state.now))
                .unwrap_or_default();
            let mut written = None;
            if let Some(reply) = reply {
                match respond_tx(tx, reply)? {
                    Ok(write) => written = Some(write),
                    Err(refusal) => return Ok(Err(refusal)),
                }
            }
            if let Some(state) = state {
                match set_state_tx(tx, state)? {
                    Ok(write) => {
                        written = Some(match written {
                            Some(reply) => reply,
                            None => write,
                        })
                    }
                    Err(refusal) => return Ok(Err(refusal)),
                }
            }
            let Some(write) = written else {
                return Ok(Err(ReviewRefusal::NoteNotFound));
            };
            if let Some(receipt) = receipt {
                record_send(tx, receipt, &write, now)?;
            }
            Ok(Ok(write))
        })
    }

    /// What `send` created earlier, without writing: `None` for a new
    /// `sendId`, a refusal for one used with different content.
    pub fn review_send_replay(
        &self,
        send: &SendKey,
    ) -> Result<Option<Result<ReviewWrite, ReviewRefusal>>, CoreStoreError> {
        self.with_read(|c| send_replay(c, send))
    }

    pub fn review_get(&self, review_id: &str) -> Result<Option<ReviewRecord>, CoreStoreError> {
        self.with_read(|c| read_review(c, review_id))
    }

    /// The review a review-request ask was filed with.
    pub fn review_for_ask(&self, request_id: &str) -> Result<Option<ReviewRecord>, CoreStoreError> {
        self.with_read(|c| {
            let id: Option<String> = c
                .query_row(
                    "SELECT review_id FROM review WHERE ask_request_id=?1",
                    [request_id],
                    |r| r.get(0),
                )
                .optional()?;
            match id {
                Some(id) => read_review(c, &id),
                None => Ok(None),
            }
        })
    }

    /// Reviews newest first. A file filter matches computer and absolute path
    /// across every version.
    pub fn review_list(
        &self,
        filter: &ReviewListFilter,
        limit: usize,
    ) -> Result<Vec<ReviewSummary>, CoreStoreError> {
        self.review_list_page(filter, None, limit)
    }

    pub fn review_list_page(
        &self,
        filter: &ReviewListFilter,
        before: Option<&ReviewListPosition>,
        limit: usize,
    ) -> Result<Vec<ReviewSummary>, CoreStoreError> {
        let (computer, path) = filter
            .file
            .as_ref()
            .map(|(computer, path)| (Some(computer.as_str()), Some(path.as_str())))
            .unwrap_or((None, None));
        let sql = review_list_sql(filter, before.is_some());
        self.with_read(|c| {
            c.prepare(&sql)?
                .query_map(
                    params![
                        computer,
                        path,
                        filter.subject_kind,
                        filter.agent_id,
                        filter.open,
                        limit as i64,
                        before.map(|p| p.created_at_ms),
                        before.map(|p| p.review_id.as_str()),
                        filter.artifact,
                        filter.artifact_ask,
                    ],
                    |r| {
                        Ok(ReviewSummary {
                            review_id: r.get(0)?,
                            agent_id: r.get(1)?,
                            subject_kind: r.get(2)?,
                            subject: parse_json(&r.get::<_, String>(3)?),
                            ask_request_id: r.get(4)?,
                            created_at_ms: r.get(5)?,
                            updated_at_ms: r.get(6)?,
                            rounds: r.get(7)?,
                            notes: r.get(8)?,
                            open_notes: r.get(9)?,
                            agent_replies: r.get(10)?,
                            last_agent_reply_at_ms: r.get(11)?,
                        })
                    },
                )?
                .collect()
        })
    }

    /// The sequence number of the review's newest event, or `0` when it has
    /// none: the highest position a `review.watch` cursor may name.
    pub fn review_last_event_seq(&self, review_id: &str) -> Result<i64, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT COALESCE(MAX(seq),0) FROM review_event WHERE review_id=?1",
                [review_id],
                |r| r.get(0),
            )
        })
    }

    /// The review's events after `cursor`, oldest first.
    pub fn review_events(
        &self,
        review_id: &str,
        cursor: i64,
        limit: usize,
    ) -> Result<Vec<ReviewEvent>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(
                "SELECT seq,kind,body_json,at_ms FROM review_event
                 WHERE review_id=?1 AND seq>?2 ORDER BY seq LIMIT ?3",
            )?
            .query_map(params![review_id, cursor, limit as i64], |r| {
                Ok(ReviewEvent {
                    seq: r.get(0)?,
                    kind: r.get(1)?,
                    body: parse_json(&r.get::<_, String>(2)?),
                    at_ms: r.get(3)?,
                })
            })?
            .collect()
        })
    }

    /// Whether `agent_id` names an agent that has not ended: a review is
    /// with one agent.
    pub fn review_agent_exists(&self, agent_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
                [agent_id],
                |r| r.get(0),
            )
        })
    }

    /// This machine's id, which names the computer of a file subject.
    pub fn review_local_computer(&self) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()
        })
    }

    /// Delete a review and its owned snapshot artifacts in one transaction.
    pub fn review_delete(&self, review_id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            if let Some((agent, ask)) = review_owner(&tx, review_id)? {
                crate::agent_move::review_write(&tx, &agent, ask.as_deref())?;
            }
            tx.execute("DELETE FROM review WHERE review_id=?1", [review_id])?;
            tx.commit_input()
        })
    }
}

#[cfg(test)]
#[path = "review_snapshot_tests.rs"]
mod snapshot_tests;

/// Write the round sent with a review-request ask's answer, on the answer's
/// own transaction. The round reaches the agent with the answer, not through
/// the inbox.
pub(crate) fn answer_round_tx(
    tx: &Transaction<'_>,
    request_id: &str,
    notes: &[NoteInput],
    now: i64,
) -> rusqlite::Result<Result<ReviewWrite, ReviewRefusal>> {
    let review: Option<(String, String, String)> = tx
        .query_row(
            "SELECT r.review_id, r.subject_json,
                (SELECT version FROM review_round x WHERE x.review_id=r.review_id
                 ORDER BY number DESC LIMIT 1)
             FROM review r WHERE r.ask_request_id=?1",
            [request_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((review_id, subject, version)) = review else {
        return Ok(Err(ReviewRefusal::ReviewNotFound));
    };
    let write = write_round_tx(
        tx,
        &RoundInput {
            review_id: review_id.clone(),
            version,
            sender: ReviewParty::user(),
            subject: parse_json(&subject),
            snapshot: None,
            notes: notes.to_vec(),
            send: None,
            notify_agent: false,
            now,
        },
        RoundWrite::AskAnswer(request_id),
    )?;
    if let Ok(write) = &write {
        tx.execute(
            "UPDATE review SET answer_round=?2 WHERE review_id=?1",
            params![review_id, write.round],
        )?;
    }
    Ok(write)
}

/// The review a review-request ask names, for the ask's wire projection.
pub(crate) fn review_id_for_ask(
    c: &Connection,
    request_id: &str,
) -> rusqlite::Result<Option<String>> {
    c.prepare_cached("SELECT review_id FROM review WHERE ask_request_id=?1")?
        .query_row([request_id], |r| r.get(0))
        .optional()
}

#[cfg(test)]
mod list_query_tests {
    use super::*;

    #[test]
    fn artifact_keyset_pages_use_the_artifact_index_without_scanning_or_sorting() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(&crate::baseline::objects_sql(&[
            "review",
            "review_by_file",
            "review_by_agent",
            "review_round",
            "review_note",
            "review_note_open",
            "review_reply",
            "review_reply_by_note",
            "review_send",
            "review_event",
            "review_event_by_review",
        ]))
        .unwrap();
        c.execute_batch(&crate::baseline::objects_sql(&[
            "review_list_by_agent",
            "review_list_newest",
            "review_reply_by_author",
        ]))
        .unwrap();
        c.execute_batch(&crate::baseline::objects_sql(&["review_by_artifact"]))
            .unwrap();
        for ask in [None, Some("ask_a")] {
            let filter = ReviewListFilter {
                artifact: Some("art_0000000000000001".into()),
                artifact_ask: ask.map(str::to_string),
                ..Default::default()
            };
            for has_cursor in [false, true] {
                let sql = format!(
                    "EXPLAIN QUERY PLAN {}",
                    review_list_sql(&filter, has_cursor)
                );
                let plan = c
                    .prepare(&sql)
                    .unwrap()
                    .query_map(
                        params![
                            None::<String>,
                            None::<String>,
                            None::<String>,
                            None::<String>,
                            None::<bool>,
                            51,
                            has_cursor.then_some(1700000000000_i64),
                            has_cursor.then_some("rv_b"),
                            filter.artifact,
                            filter.artifact_ask,
                        ],
                        |r| r.get::<_, String>(3),
                    )
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                println!(
                    "artifact={} ask={ask:?} cursor={has_cursor}:\n{}",
                    filter.artifact.as_deref().unwrap(),
                    plan.join("\n")
                );
                assert!(
                    plan.iter()
                        .any(|line| line.contains("SEARCH r USING INDEX review_by_artifact")),
                    "{plan:?}"
                );
                assert!(
                    plan.iter()
                        .all(|line| !line.contains("SCAN ") && !line.contains("TEMP B-TREE")),
                    "{plan:?}"
                );
            }
        }
    }

    #[test]
    fn agent_open_keyset_pages_use_indexes_without_scanning_or_sorting() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(&crate::baseline::objects_sql(&[
            "review",
            "review_by_file",
            "review_by_agent",
            "review_round",
            "review_note",
            "review_note_open",
            "review_reply",
            "review_reply_by_note",
            "review_send",
            "review_event",
            "review_event_by_review",
        ]))
        .unwrap();
        c.execute_batch(&crate::baseline::objects_sql(&[
            "review_list_by_agent",
            "review_list_newest",
            "review_reply_by_author",
        ]))
        .unwrap();
        c.execute_batch(&crate::baseline::objects_sql(&["review_by_artifact"]))
            .unwrap();
        for open in [true, false] {
            let filter = ReviewListFilter {
                agent_id: Some("head-a".into()),
                open: Some(open),
                ..Default::default()
            };
            for has_cursor in [false, true] {
                let sql = format!(
                    "EXPLAIN QUERY PLAN {}",
                    review_list_sql(&filter, has_cursor)
                );
                let plan = c
                    .prepare(&sql)
                    .unwrap()
                    .query_map(
                        params![
                            None::<String>,
                            None::<String>,
                            None::<String>,
                            "head-a",
                            open,
                            51,
                            has_cursor.then_some(1700000000000_i64),
                            has_cursor.then_some("rv_b"),
                            None::<String>,
                            None::<String>
                        ],
                        |r| r.get::<_, String>(3),
                    )
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                println!(
                    "agent=head-a open={open} cursor={has_cursor}:\n{}",
                    plan.join("\n")
                );
                assert!(
                    plan.iter()
                        .any(|line| line.contains("SEARCH r USING INDEX review_list_by_agent")),
                    "{plan:?}"
                );
                assert!(
                    plan.iter().any(|line| line.contains("review_note_open")),
                    "{plan:?}"
                );
                assert!(
                    plan.iter()
                        .all(|line| !line.contains("SCAN ") && !line.contains("TEMP B-TREE")),
                    "{plan:?}"
                );
            }
        }
    }
}
