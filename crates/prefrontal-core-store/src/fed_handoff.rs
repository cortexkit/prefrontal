//! Durable hand-off between paired computers. Both versions use `delivery_id`
//! for custody and deduplication, and both receive version 1 custody replies.
//!
//! Version 1 has `v`, `delivery_id`, recipient `agent_id`, claim epoch `gen`,
//! `family` (`peer` or `wake`), nullable `sender` (`agent_id`, `name`), and
//! `item` (`kind`, `attention`, optional `title`, `text`, `created_at_ms`).
//!
//! Version 2 peer frames keep the same envelope, with `v: 2`, `family: "peer"`,
//! `sender: null`, and a `peer_message` item with empty `text` and no `title`.
//! The nonempty `peer_messages` array carries one entry per message, in order:
//! `pmid`, nullable `reply_to_pmid`, `one_way`, the unabridged text `body`,
//! nullable `sender_agent_id`, `sender_name`, `urgency` (`low`, `medium`, or
//! `high`), `created_at_ms`, and `verified_words` (the stored structured
//! attestation blocks, or an empty array). Session coordinates never travel.
//! A missing sender agent ID means there is no portable reply address.
//! Version 2 supervisor frames use the wake family and a `supervisor_ask`
//! item. The question is addressed to its original holder; decisions and
//! retractions are addressed to the stores that own the ask and mirror.

use cortexkit_bus_naming::{federation::BoxId, AccountNames};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core::ask::{form::FormQuestion, types::AskOption};
use prefrontal_core::{attestation::VerifiedWords, peer_messages::types::PeerMessageUrgency};
use rusqlite::{
    named_params, params, Connection, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::atomic::Ordering;

#[cfg(test)]
mod candidate_tests;
mod retention;
mod terminal;

pub(crate) use retention::{remember_received, RETENTION_NAMESPACE};

use crate::{
    ask::supervisor::remote,
    bus_outbox::{write_outbox, OutboxRow},
    inbox::{self, InboxContext, InboxItem, InboxTarget},
    AlfonsoCoreStore, CoreStoreError,
};

// Rebuild after the first handoff migration adds holder_box to the claim table.
// Every paired computer reads v2 peer and supervisor frames since prefrontal
// a1bce57435. A computer still on an older build drops what it can't decode.
pub const SEND_PEER_V2: bool = true;
pub(crate) const SUPERVISOR_ITEM: &str = "supervisor_ask";

pub const RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const FIRST_RETRY_MS: i64 = 60_000;
const MAX_RETRY_MS: i64 = 30 * FIRST_RETRY_MS;
/// Leave room for ck-bus sealing and the hub envelope under the hub's 1 MiB limit.
pub const MAX_BODY_BYTES: usize = 512 * 1024;
pub const INBOX_FAMILY: &str = "handoff";
pub const OUTBOX_FAMILY: &str = "fed_handoff";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Family {
    Peer,
    Wake,
}

impl Family {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Peer => "peer",
            Self::Wake => "wake",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Sender {
    pub agent_id: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PortableItem {
    pub kind: String,
    pub attention: Attention,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub text: String,
    pub created_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PortablePeerMessage {
    pub pmid: String,
    pub reply_to_pmid: Option<String>,
    pub one_way: bool,
    pub body: String,
    pub sender_agent_id: Option<String>,
    pub sender_name: String,
    pub urgency: PeerMessageUrgency,
    pub created_at_ms: i64,
    pub verified_words: Vec<VerifiedWords>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PortableChatMessage {
    gateway: String,
    source: inbox::chat::Source,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisorQuestion {
    pub hire_agent_id: String,
    pub question: String,
    pub context: Option<String>,
    pub options: Option<Vec<AskOption>>,
    pub form: Option<Vec<FormQuestion>>,
    pub attachment_names: Vec<String>,
    pub removed_option_labels: Vec<String>,
    pub deliver_by_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum SupervisorDecision {
    Answer {
        answer: String,
    },
    FormAnswer {
        answers: serde_json::Map<String, serde_json::Value>,
    },
    Escalate {
        note: Option<String>,
    },
    Retired {
        answered: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SupervisorPayload {
    Question {
        ask_id: String,
        revision: i64,
        question: SupervisorQuestion,
    },
    Decision {
        ask_id: String,
        revision: i64,
        supervisor_agent_id: String,
        decision: SupervisorDecision,
    },
    Retract {
        ask_id: String,
        revision: i64,
        hire_agent_id: String,
    },
}

impl SupervisorPayload {
    fn kind(&self) -> &'static str {
        match self {
            Self::Question { .. } => "question",
            Self::Decision { .. } => "decision",
            Self::Retract { .. } => "retract",
        }
    }

    fn valid(&self) -> bool {
        let (id, revision, agent) = match self {
            Self::Question {
                ask_id,
                revision,
                question,
            } => (ask_id, revision, &question.hire_agent_id),
            Self::Decision {
                ask_id,
                revision,
                supervisor_agent_id,
                ..
            } => (ask_id, revision, supervisor_agent_id),
            Self::Retract {
                ask_id,
                revision,
                hire_agent_id,
            } => (ask_id, revision, hire_agent_id),
        };
        !id.is_empty() && *revision > 0 && AccountNames::consumer_name(agent).is_ok()
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub v: u8,
    pub delivery_id: String,
    pub agent_id: String,
    pub gen: i64,
    pub family: Family,
    pub sender: Option<Sender>,
    pub item: PortableItem,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_peer_messages"
    )]
    pub peer_messages: Option<Vec<PortablePeerMessage>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_supervisor_payload"
    )]
    pub supervisor_ask: Option<SupervisorPayload>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_message: Option<PortableChatMessage>,
}

fn present_supervisor_payload<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SupervisorPayload>, D::Error> {
    SupervisorPayload::deserialize(deserializer).map(Some)
}

fn present_peer_messages<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<PortablePeerMessage>>, D::Error> {
    Vec::deserialize(deserializer).map(Some)
}

impl Frame {
    pub fn valid_payload(&self) -> bool {
        match (
            self.v,
            self.family,
            &self.peer_messages,
            &self.supervisor_ask,
            &self.chat_message,
        ) {
            (1, _, None, None, None) => {
                self.item.kind != SUPERVISOR_ITEM
                    && self.item.kind != inbox::chat::FAMILY
                    && (self.family != Family::Wake || self.sender.is_none())
            }
            (2, Family::Wake, None, None, Some(message)) => {
                self.sender.is_none()
                    && self.item.kind == inbox::chat::FAMILY
                    && self.item.title.is_none()
                    && self.item.attention == Attention::Wake
                    && !message.gateway.is_empty()
                    && !message.source.turn_id.is_empty()
            }
            (2, Family::Wake, None, Some(payload), None) => {
                self.sender.is_none()
                    && self.item.kind == SUPERVISOR_ITEM
                    && self.item.title.is_none()
                    && self.item.text.is_empty()
                    && payload.valid()
            }
            (2, Family::Peer, Some(messages), None, None) => {
                let mut ids = std::collections::HashSet::new();
                self.sender.is_none()
                    && self.item.kind == inbox::PEER_MESSAGE
                    && self.item.title.is_none()
                    && self.item.text.is_empty()
                    && !messages.is_empty()
                    && messages.iter().all(|message| {
                        use crate::peer_messages::is_valid_message_id;
                        is_valid_message_id(&message.pmid)
                            && ids.insert(message.pmid.as_str())
                            && message
                                .reply_to_pmid
                                .as_deref()
                                .is_none_or(is_valid_message_id)
                            && message
                                .sender_agent_id
                                .as_deref()
                                .is_none_or(|id| AccountNames::consumer_name(id).is_ok())
                    })
            }
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CustodyOutcome {
    Accepted,
    AgentHeldElsewhere,
}

impl CustodyOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::AgentHeldElsewhere => "agent_held_elsewhere",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Custody {
    pub v: u8,
    pub delivery_id: String,
    pub outcome: CustodyOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gen: Option<i64>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Receive {
    Ack,
    Delay,
}

#[derive(Debug, Eq, PartialEq)]
pub enum SendOutcome {
    Sent,
    Changed,
    TooLarge,
}

pub enum HoldReason {
    Files,
    TooLarge,
}

impl HoldReason {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Files => "files",
            Self::TooLarge => "too_large",
        }
    }
}

const REDIRECT_DUE_SQL: &str =
    "FROM fed_handoff h JOIN entorhinal_residence e ON e.agent_id=h.agent_id
    WHERE h.state='sent' AND h.supervisor_kind IS NULL AND e.epoch>h.gen
      AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=h.agent_id AND a.terminal_reason IS NOT NULL)
      AND (e.status='held_here' OR
        (e.status='held_elsewhere' AND e.holder_box<>:local_box
            AND length(e.holder_box)=32 AND e.holder_box NOT GLOB '*[^0-9a-f]*'))";
const EXPIRY_DUE_SQL: &str =
    "FROM fed_handoff h WHERE :expire AND state='sent' AND supervisor_kind IS NULL
       AND sent_at_ms>0 AND sent_at_ms<=:cutoff
       AND NOT EXISTS(SELECT 1 FROM bus_outbox o
         WHERE o.msg_id=h.delivery_id||':'||h.dest_box||':'||h.gen
           AND (o.published_at IS NULL OR o.published_at>:cutoff))";
const RETRY_DUE_SQL: &str =
    "FROM fed_handoff h WHERE state='sent' AND retry_at_ms<=:now AND
      (supervisor_kind IS NOT NULL OR ((sent_at_ms=0 OR sent_at_ms>:cutoff
         OR EXISTS(SELECT 1 FROM bus_outbox o WHERE o.msg_id=h.delivery_id||':'||h.dest_box||':'||h.gen
                    AND (o.published_at IS NULL OR o.published_at>:cutoff)))
        AND NOT EXISTS(SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=h.agent_id AND e.status='archived')
        AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=h.agent_id AND a.terminal_reason IS NOT NULL)))";

pub fn valid_box(id: &str) -> bool {
    BoxId::parse(id).is_ok()
}

fn fedsend(acct: &str, dest: &str, family: &str, suffix: &[&str]) -> rusqlite::Result<String> {
    let names = AccountNames::derive(acct).map_err(|_| rusqlite::Error::InvalidQuery)?;
    let dest = BoxId::parse(dest).map_err(|_| rusqlite::Error::InvalidQuery)?;
    names
        .fedsend(&dest, family, suffix)
        .map_err(|_| rusqlite::Error::InvalidQuery)
}

fn json_text(value: &impl Serialize) -> rusqlite::Result<String> {
    serde_jcs::to_string(value).map_err(|_| rusqlite::Error::InvalidQuery)
}

pub(crate) fn admission_would_hold(
    family: &str,
    notice: &Notice,
    source: &serde_json::Value,
) -> rusqlite::Result<bool> {
    if crate::agent_move::is_room(family, source) {
        return Ok(false);
    }
    if has_file_parts(source) {
        return Ok(true);
    }
    if let ("peer_message", Content::Template(content)) = (family, &notice.content) {
        if content
            .template
            .slots
            .get("messages")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|messages| messages.iter().any(has_file_parts))
        {
            return Ok(true);
        }
    }
    Ok(json_text(notice)?.len() > MAX_BODY_BYTES)
}

fn publish(
    tx: &Connection,
    msg_id: String,
    subject: String,
    kind: &str,
    delivery_id: &str,
    body: String,
    now: i64,
) -> rusqlite::Result<()> {
    write_outbox(
        tx,
        &OutboxRow {
            outbox_seq: 0,
            msg_id,
            family: OUTBOX_FAMILY.into(),
            subject: Some(subject),
            object_kind: kind.into(),
            object_key: delivery_id.into(),
            object_key2: None,
            context_json: None,
            payload_json: Some(body),
            created_at: now,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        },
    )?;
    Ok(())
}

#[derive(Debug)]
pub struct Candidate {
    pub item: InboxItem,
    pub agent_id: String,
    pub dest_box: String,
    pub gen: i64,
}

// Select the bounded page before reading notice bodies. insert_seq is the
// table's rowid, so each selected item is then read directly, without a lookup
// by item ID.
const FED_CANDIDATES_SQL: &str = "WITH candidates AS MATERIALIZED (
    SELECT i.insert_seq, e.holder_box, e.epoch
    FROM entorhinal_residence e
    CROSS JOIN inbox_item i INDEXED BY inbox_item_pending_targets
      ON i.target_kind='head' AND i.target_id=e.agent_id
    WHERE e.status='held_elsewhere' AND e.holder_box IS NOT NULL AND i.state='pending'
      AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=e.agent_id AND a.terminal_reason IS NOT NULL)
      AND i.insert_seq>?1 AND i.deliver_after_ms<=?2
      AND (i.family='peer_message' OR i.expires_at_ms IS NULL OR i.expires_at_ms>?2)
      AND i.family NOT IN ('room_post','room_lifecycle','room_fold')
      AND NOT (i.family='ask_wake' AND COALESCE(json_extract(i.source_json,'$.supervisor_question'),0)=1)
      AND json_type(i.source_json,'$.room_fold') IS NULL
      AND NOT EXISTS (SELECT 1 FROM agent_move_incoming_fence f WHERE f.agent_id=i.target_id)
      AND NOT EXISTS (SELECT 1 FROM agent_move_freeze f JOIN agent_move_member m USING(cut_id)
          WHERE f.agent_id=i.target_id AND m.table_name='inbox_item' AND m.row_key=json_array(i.item_id))
      AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t JOIN agent_move_kept k USING(cut_id)
          WHERE t.agent_id=i.target_id AND k.table_name='inbox_item' AND k.row_key=json_array(i.item_id))
      AND NOT (i.family IN ('ask_wake','parent_question_reminder')
          AND EXISTS (SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=i.target_id))
      AND NOT EXISTS(SELECT 1 FROM fed_handoff_held held WHERE held.item_id=i.item_id AND held.at_ms>=0)
    ORDER BY i.insert_seq LIMIT 64
) SELECT i.*, candidates.holder_box, candidates.epoch
    FROM candidates CROSS JOIN inbox_item i ON i.insert_seq=candidates.insert_seq
   ORDER BY candidates.insert_seq";

fn read_fed_candidates_in(
    conn: &Connection,
    after: i64,
    now: i64,
) -> rusqlite::Result<Vec<Candidate>> {
    conn.prepare_cached(FED_CANDIDATES_SQL)?
        .query_map(params![after, now], |row| {
            let item = inbox::row_to_item(row)?;
            Ok(Candidate {
                agent_id: row.get("target_id")?,
                dest_box: row.get("holder_box")?,
                gen: row.get("epoch")?,
                item,
            })
        })?
        .collect()
}

pub struct PeerProjection {
    pub sender: Sender,
    pub text: String,
    pub has_files: bool,
    pub peer_messages: Option<Vec<PortablePeerMessage>>,
}

pub fn has_file_parts(value: &serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            ((key == "file_parts" || key == "attachments")
                && value.as_array().is_some_and(|parts| !parts.is_empty()))
                || (key == "type" && value == "file")
                || has_file_parts(value)
        }),
        Value::Array(values) => values.iter().any(has_file_parts),
        _ => false,
    }
}

#[derive(Debug)]
struct Sent {
    item_id: String,
    dest_box: String,
    attempt: i64,
    frame: Frame,
    body: String,
    remaining_ms: Option<i64>,
    retry_count: i64,
}

impl Sent {
    fn msg_id(&self, count: i64) -> String {
        let id = format!(
            "{}:{}:{}",
            self.frame.delivery_id, self.dest_box, self.frame.gen
        );
        if count == 0 {
            id
        } else {
            format!("{id}:retry:{count}")
        }
    }
}

fn read_sent(row: &rusqlite::Row<'_>) -> rusqlite::Result<Sent> {
    let wire: String = row.get(3)?;
    Ok(Sent {
        item_id: row.get(0)?,
        dest_box: row.get(1)?,
        attempt: row.get(2)?,
        frame: serde_json::from_str(&wire).map_err(|_| rusqlite::Error::InvalidQuery)?,
        body: wire,
        remaining_ms: row.get(4)?,
        retry_count: row.get(5)?,
    })
}

fn send(
    tx: &Connection,
    local_acct: &str,
    dest_box: &str,
    item_id: &str,
    frame: &Frame,
    body: String,
    attempt: i64,
    remaining_ms: Option<i64>,
    now: i64,
) -> rusqlite::Result<()> {
    let supervisor_kind = frame.supervisor_ask.as_ref().map(SupervisorPayload::kind);
    // An older receiver may reject the chat payload before it can reply.
    // Schedule a retry even if it never reports that it accepted the item.
    let retry_at = (supervisor_kind.is_some() || frame.chat_message.is_some())
        .then(|| now.saturating_add(FIRST_RETRY_MS));
    tx.execute("INSERT INTO fed_handoff(delivery_id,item_id,agent_id,gen,family,dest_box,state,sent_at_ms,attempt,frame_json,remaining_ms,supervisor_kind,retry_at_ms)
        VALUES(?1,?2,?3,?4,?5,?6,'sent',?7,?8,?9,?10,?11,?12)",
        params![frame.delivery_id, item_id, frame.agent_id, frame.gen, frame.family.as_str(), dest_box, 0, attempt, body, remaining_ms,
            supervisor_kind, retry_at])?;
    publish(
        tx,
        format!("{}:{dest_box}:{}", frame.delivery_id, frame.gen),
        fedsend(
            local_acct,
            dest_box,
            frame.family.as_str(),
            &[&frame.agent_id, "handoff"],
        )?,
        "handoff",
        &frame.delivery_id,
        body,
        now,
    )
}

// Published outbox rows are pruned on the bus's retention clock. Keep the
// first publication on the active hand-off so a long outage cannot erase it.
pub(crate) fn stamp_publication(tx: &Connection, outbox_seq: i64) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "UPDATE fed_handoff AS h SET sent_at_ms=o.published_at
         FROM bus_outbox o WHERE o.outbox_seq=?1 AND o.family='fed_handoff' AND o.object_kind='handoff'
           AND o.published_at IS NOT NULL AND h.delivery_id=o.object_key AND h.state='sent'
           AND o.msg_id=h.delivery_id||':'||h.dest_box||':'||h.gen",
    )?.execute([outbox_seq])?;
    Ok(())
}

pub(crate) fn send_supervisor(
    tx: &Connection,
    account: &str,
    dest: &str,
    ask_id: &str,
    agent: &str,
    gen: i64,
    payload: SupervisorPayload,
    now: i64,
) -> rusqlite::Result<SendOutcome> {
    let frame = Frame {
        v: 2,
        delivery_id: crate::mint_id(tx, "handoff")?,
        agent_id: agent.into(),
        gen,
        family: Family::Wake,
        sender: None,
        item: PortableItem {
            kind: SUPERVISOR_ITEM.into(),
            attention: Attention::Wake,
            title: None,
            text: String::new(),
            created_at_ms: now,
        },
        peer_messages: None,
        supervisor_ask: Some(payload),
        chat_message: None,
    };
    if !frame.valid_payload() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let body = json_text(&frame)?;
    if body.len() > MAX_BODY_BYTES {
        return Ok(SendOutcome::TooLarge);
    }
    send(tx, account, dest, ask_id, &frame, body, 1, None, now)?;
    Ok(SendOutcome::Sent)
}

pub(crate) fn stop_supervisor_questions(
    tx: &Connection,
    ask_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let rows = tx
        .prepare_cached(
            "SELECT item_id,dest_box,attempt,frame_json,remaining_ms,retry_count
        FROM fed_handoff WHERE item_id=?1 AND supervisor_kind='question' AND state='sent'",
        )?
        .query_map([ask_id], read_sent)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for row in rows {
        close(tx, &row, "expired", now)?;
    }
    Ok(())
}

fn retry(tx: &Connection, account: &str, sent: Sent, now: i64) -> rusqlite::Result<()> {
    let frame = &sent.frame;
    // A retry already queued for a stopped publisher does not need another copy.
    let pending: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM bus_outbox WHERE msg_id=?1 AND published_at IS NULL)",
        [sent.msg_id(sent.retry_count)],
        |row| row.get(0),
    )?;
    let count = if pending {
        sent.retry_count
    } else {
        let next = sent.retry_count + 1;
        publish(
            tx,
            sent.msg_id(next),
            fedsend(
                account,
                &sent.dest_box,
                frame.family.as_str(),
                &[&frame.agent_id, "handoff"],
            )?,
            "handoff",
            &frame.delivery_id,
            sent.body,
            now,
        )?;
        next
    };
    let delay = (FIRST_RETRY_MS << count.min(5)).min(MAX_RETRY_MS);
    tx.execute(
        "UPDATE fed_handoff SET retry_at_ms=?3,retry_count=?4 WHERE delivery_id=?1 AND attempt=?2",
        params![
            frame.delivery_id,
            sent.attempt,
            now.saturating_add(delay),
            count
        ],
    )?;
    Ok(())
}

fn close(tx: &Connection, sent: &Sent, state: &str, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE fed_handoff SET state=?3,frame_json=NULL,retry_at_ms=NULL,settled_at_ms=?4 WHERE delivery_id=?1 AND attempt=?2 AND state='sent'",
        params![sent.frame.delivery_id, sent.attempt, state, now],
    )?;
    // A frame that never left the outbox must not go out after it loses custody.
    tx.execute(
        "DELETE FROM bus_outbox WHERE msg_id=?1 AND published_at IS NULL",
        [sent.msg_id(sent.retry_count)],
    )?;
    Ok(())
}

fn redirect(
    tx: &Connection,
    local_acct: &str,
    sent: Sent,
    holder: &str,
    gen: i64,
    now: i64,
) -> rusqlite::Result<()> {
    if local_acct.strip_prefix("box_") == Some(holder) {
        close(tx, &sent, "returned", now)?;
        return_local(tx, &sent, now)?;
    } else {
        let mut next = sent.frame.clone();
        next.gen = gen;
        let body = json_text(&next)?;
        if body.len() > MAX_BODY_BYTES {
            return Ok(());
        }
        close(tx, &sent, "readdressed", now)?;
        send(
            tx,
            local_acct,
            holder,
            &sent.item_id,
            &next,
            body,
            sent.attempt + 1,
            sent.remaining_ms,
            now,
        )?;
    }
    Ok(())
}

fn return_local(tx: &Connection, sent: &Sent, now: i64) -> rusqlite::Result<()> {
    let edition: Option<(String, bool)> = tx.query_row("SELECT pending.item_id,pending.insert_seq>prior.insert_seq
        FROM inbox_item prior JOIN inbox_item pending USING(principal,delegated_source,target_kind,target_id,replace_key)
        WHERE prior.item_id=?1 AND pending.state='pending'", [&sent.item_id],
        |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
    if let Some((other, newer)) = edition {
        tx.execute("UPDATE inbox_item SET state='retired',retired_reason='replaced',terminal_at_ms=?2 WHERE item_id=?1",
            params![if newer { &sent.item_id } else { &other }, now])?;
        if newer {
            return Ok(());
        }
    }
    let expiry = sent.remaining_ms.map(|left| now.saturating_add(left));
    tx.execute("UPDATE inbox_item SET state='pending',expires_at_ms=?2,
        notice_json=CASE WHEN ?2 IS NULL THEN notice_json ELSE json_set(notice_json,'$.expires_at_ms',?2) END
        WHERE item_id=?1 AND state='handed_off'", params![sent.item_id, expiry])?;
    if sent.frame.family == Family::Peer {
        tx.execute("UPDATE agent_delivery SET expires_at_ms=?3 WHERE agent_id=?1 AND delivery_id IN
            (SELECT message_id FROM inbox_peer_message WHERE item_id=?2) AND state='accepted_queued'",
            params![sent.frame.agent_id, sent.item_id, expiry])?;
    }
    Ok(())
}

fn land_remotely(tx: &Connection, item_id: &str, before: &str, now: i64) -> rusqlite::Result<bool> {
    if tx.execute(
        "UPDATE inbox_item SET state='delivered_remote',terminal_at_ms=?2,retired_reason=NULL
         WHERE item_id=?1 AND state=?3",
        params![item_id, now, before],
    )? == 0
    {
        return Ok(false);
    }
    if let Some(item) = inbox::load_item(tx, item_id)? {
        crate::awaited_work::delivery::landed(tx, &item, now)?;
    }
    Ok(true)
}

fn record_peer_acceptance(
    tx: &Connection,
    agent_id: &str,
    item_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE agent_delivery SET state='accepted_delivered',accepted_disposition='delivered'
         WHERE agent_id=?1 AND delivery_id IN (SELECT message_id FROM inbox_peer_message WHERE item_id=?2)
         AND state='accepted_queued' AND bounced_at_ms IS NULL",
        params![agent_id, item_id],
    )?;
    tx.execute(
        "UPDATE peer_messages SET delivered_at=coalesce(delivered_at,?3)
         WHERE recipient_agent_id=?1 AND id IN (SELECT message_id FROM inbox_peer_message WHERE item_id=?2)",
        params![agent_id, item_id, now],
    )?;
    Ok(())
}

fn accept_after_return(
    tx: &Connection,
    origin: &str,
    answer: &Custody,
    now: i64,
) -> rusqlite::Result<()> {
    // The newer residence may have requeued the item before the old box's
    // acceptance arrived. Only settle the old send if the local copy is
    // still waiting; an already claimed item must not be retracted.
    let returned = tx
        .query_row(
            "SELECT delivery_id,item_id,attempt,agent_id,family='peer',state='expired' FROM fed_handoff
             WHERE delivery_id=?1 AND state IN ('returned','expired') AND dest_box=?2 AND (?3 IS NULL OR gen=?3)
             ORDER BY attempt DESC LIMIT 1",
            params![answer.delivery_id, origin, answer.gen],
            read_returned,
        )
        .optional()?;
    returned.map_or(Ok(()), |returned| {
        if returned.expired {
            accept_expired(tx, &returned, origin, now)
        } else {
            accept_returned(tx, &returned, now)
        }
    })
}

/// A hand-off whose item waits on this computer again.
struct Returned {
    delivery_id: String,
    item_id: String,
    attempt: i64,
    agent_id: String,
    peer: bool,
    expired: bool,
}

fn read_returned(row: &rusqlite::Row<'_>) -> rusqlite::Result<Returned> {
    Ok(Returned {
        delivery_id: row.get(0)?,
        item_id: row.get(1)?,
        attempt: row.get(2)?,
        agent_id: row.get(3)?,
        peer: row.get(4)?,
        expired: row.get(5)?,
    })
}

fn accept_expired(
    tx: &Connection,
    sent: &Returned,
    origin: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let retired_at = tx.query_row(
        "SELECT terminal_at_ms FROM inbox_item WHERE item_id=?1 AND state='retired' AND retired_reason='handoff_expired'",
        [&sent.item_id], |row| row.get::<_, i64>(0),
    ).optional()?;
    tx.execute("UPDATE fed_handoff SET state='accepted',settled_at_ms=?3 WHERE delivery_id=?1 AND attempt=?2 AND state='expired'",
        params![sent.delivery_id, sent.attempt, now])?;
    let Some(retired_at) = retired_at else {
        return Ok(());
    };
    if sent.peer {
        let (name, computer) = terminal::destination(tx, &sent.agent_id, origin)?;
        crate::agent_registry::correct_expired_handoff(
            tx,
            &sent.item_id,
            &name,
            computer.as_deref().unwrap_or(origin),
            retired_at,
            now,
        )?;
        record_peer_acceptance(tx, &sent.agent_id, &sent.item_id, now)?;
    } else {
        terminal::correct_chat_expiry(tx, &sent.item_id, &sent.agent_id, origin, now)?;
    }
    land_remotely(tx, &sent.item_id, "retired", now)?;
    Ok(())
}

fn accept_returned(tx: &Connection, returned: &Returned, now: i64) -> rusqlite::Result<()> {
    if !land_remotely(tx, &returned.item_id, "pending", now)? {
        return Ok(());
    }
    tx.execute(
        "UPDATE fed_handoff SET state='accepted',settled_at_ms=?3 WHERE delivery_id=?1 AND attempt=?2 AND state='returned'",
        params![returned.delivery_id, returned.attempt, now],
    )?;
    if returned.peer {
        record_peer_acceptance(tx, &returned.agent_id, &returned.item_id, now)?;
    }
    Ok(())
}

fn accept_sent(tx: &Connection, sent: &Sent, now: i64) -> rusqlite::Result<()> {
    close(tx, sent, "accepted", now)?;
    land_remotely(tx, &sent.item_id, "handed_off", now)?;
    if sent.frame.family == Family::Peer {
        record_peer_acceptance(tx, &sent.frame.agent_id, &sent.item_id, now)?;
    }
    Ok(())
}

/// An agent that moves to this computer brings an inbox item with
/// `idempotency_key`. If it is the copy that another computer made of an item
/// handed over from here, that hand-off was accepted, even if the answer hasn't
/// arrived yet. The item would otherwise wait here again, beside its copy.
pub(crate) fn settle_carried_copy(
    tx: &Connection,
    idempotency_key: &str,
    now: i64,
) -> rusqlite::Result<()> {
    // The key names the hand-off; `insert_peer_unit` puts its family before it.
    let delivery = idempotency_key
        .strip_prefix("peer_message:")
        .unwrap_or(idempotency_key);
    settle_carried(tx, "delivery_id", delivery, now)
}

/// The same for an agent that brings the very post that `item_id` holds here.
pub(crate) fn settle_carried_item(
    tx: &Connection,
    item_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    settle_carried(tx, "item_id", item_id, now)
}

fn settle_carried(tx: &Connection, column: &str, id: &str, now: i64) -> rusqlite::Result<()> {
    let sent = tx
        .query_row(
            &format!(
                "SELECT item_id,dest_box,attempt,frame_json,remaining_ms,retry_count
                 FROM fed_handoff WHERE {column}=?1 AND state='sent' AND supervisor_kind IS NULL"
            ),
            [id],
            read_sent,
        )
        .optional()?;
    if let Some(sent) = sent {
        return accept_sent(tx, &sent, now);
    }
    let returned = tx
        .query_row(
            &format!(
                "SELECT delivery_id,item_id,attempt,agent_id,family='peer',0 FROM fed_handoff
                 WHERE {column}=?1 AND state='returned' ORDER BY attempt DESC LIMIT 1"
            ),
            [id],
            read_returned,
        )
        .optional()?;
    returned.map_or(Ok(()), |returned| accept_returned(tx, &returned, now))
}

/// A message for `agent` that this computer holds, as another one can store it,
/// with the body its registry accepted.
pub(crate) fn portable_peer_message(
    conn: &Connection,
    agent: &str,
    pmid: &str,
) -> rusqlite::Result<Option<(PortablePeerMessage, Option<Vec<u8>>)>> {
    let row = conn
        .prepare_cached(
            "SELECT p.from_name,p.body,p.sender_agent_id,p.reply_to_pmid,p.one_way,p.urgency,p.created_at,
                    d.canonical_body_bytes
             FROM peer_messages p LEFT JOIN agent_delivery d
               ON d.agent_id=p.recipient_agent_id AND d.delivery_id=p.id
             WHERE p.id=?1 AND p.recipient_agent_id=?2 AND p.discarded_at IS NULL",
        )?
        .query_row(params![pmid, agent], |r| {
            let urgency: String = r.get(5)?;
            Ok((
                PortablePeerMessage {
                    pmid: pmid.into(),
                    sender_name: r.get(0)?,
                    body: r.get(1)?,
                    sender_agent_id: r.get(2)?,
                    reply_to_pmid: r.get(3)?,
                    one_way: r.get(4)?,
                    urgency: PeerMessageUrgency::normalize(Some(&urgency)),
                    created_at_ms: r.get(6)?,
                    verified_words: Vec::new(),
                },
                r.get::<_, Option<Vec<u8>>>(7)?,
            ))
        })
        .optional()?;
    let Some((mut message, canonical)) = row else {
        return Ok(None);
    };
    message.verified_words = crate::peer_messages::peer_verified_words_conn(conn, pmid)?;
    Ok(Some((message, canonical)))
}

fn project_peer_messages(
    conn: &Connection,
    agent: &str,
    item: &InboxItem,
    has_files: &mut bool,
) -> rusqlite::Result<Option<Vec<PortablePeerMessage>>> {
    let Some(ids) = item.source["message_ids"]
        .as_array()
        .filter(|ids| !ids.is_empty())
    else {
        return Ok(None);
    };
    let mut messages = Vec::with_capacity(ids.len());
    for id in ids {
        let Some(pmid) = id.as_str() else {
            return Ok(None);
        };
        // Some registry notices use the peer template without a peer row. Only
        // real peer messages can be sent in a version 2 frame.
        let Some((message, canonical)) = portable_peer_message(conn, agent, pmid)? else {
            return Ok(None);
        };
        if let Some(raw) = canonical {
            let body = serde_json::from_slice(&raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
            *has_files |= has_file_parts(&body);
        }
        messages.push(message);
    }
    Ok(Some(messages))
}

/// Store a message for `agent` with the words verified in it. `false` when its id is
/// already here, or the agent isn't.
pub(crate) fn insert_peer_message(
    tx: &Connection,
    agent: &str,
    message: &PortablePeerMessage,
) -> rusqlite::Result<bool> {
    let inserted = tx.execute(
        "INSERT INTO peer_messages(id,from_name,to_name,to_session_id,to_harness,body,urgency,
           created_at,sender_agent_id,recipient_agent_id,reply_to_pmid,one_way)
         SELECT ?1,?2,a.name,COALESCE(json_extract(a.residence_address_json,'$.session'),
           json_extract(a.residence_address_json,'$.lineage')),a.residence_harness,?3,?4,?5,?6,a.agent_id,?8,?9
         FROM agent a WHERE a.agent_id=?7 AND a.terminal_reason IS NULL
         ON CONFLICT(id) DO NOTHING",
        params![message.pmid, message.sender_name, message.body, message.urgency.as_str(),
            message.created_at_ms, message.sender_agent_id, agent, message.reply_to_pmid,
            message.one_way],
    )?;
    if inserted != 0 {
        crate::peer_messages::persist_verified_words_conn(
            tx,
            &message.pmid,
            &message.verified_words,
        )?;
    }
    Ok(inserted != 0)
}

fn land_peer_messages(
    tx: &Connection,
    frame: &Frame,
    messages: &[PortablePeerMessage],
    now: i64,
) -> rusqlite::Result<()> {
    let mut slots = Vec::new();
    // The peer renderer can fill in one registry name per notice. A batch
    // with different senders must keep the recorded name on each message.
    let principal = messages
        .first()
        .and_then(|first| first.sender_agent_id.as_deref())
        .filter(|id| {
            messages
                .iter()
                .all(|message| message.sender_agent_id.as_deref() == Some(*id))
        })
        .unwrap_or("external-peer");
    for message in messages {
        if !insert_peer_message(tx, &frame.agent_id, message)? {
            // A move or another custody transfer may already have copied this
            // pmid. Check the immutable message without replacing local receipts.
            let same: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM peer_messages WHERE id=?1 AND from_name=?2 AND body=?3
                 AND urgency=?4 AND created_at=?5 AND sender_agent_id IS ?6 AND recipient_agent_id=?7
                 AND reply_to_pmid IS ?8 AND one_way=?9)",
                params![message.pmid, message.sender_name, message.body, message.urgency.as_str(),
                    message.created_at_ms, message.sender_agent_id, frame.agent_id, message.reply_to_pmid,
                    message.one_way],
                |r| r.get(0),
            )?;
            if !same {
                return Err(rusqlite::Error::InvalidQuery);
            }
            crate::peer_messages::check_verified_words_conn(
                tx,
                &message.pmid,
                &message.verified_words,
            )?;
            continue;
        }
        slots.push(
            json!({"pmid":message.pmid,"sender":message.sender_name,"body":message.body,
            "urgency":message.urgency,"one_way":message.one_way}),
        );
    }
    if !slots.is_empty() {
        // The hand-off can outlast the origin's wake TTL. Start the new wake's
        // TTL at custody acceptance but retain the original send timestamp.
        inbox::insert_peer_unit(
            tx,
            &frame.agent_id,
            &frame.delivery_id,
            principal,
            slots,
            frame.item.created_at_ms,
            Some(now.saturating_add(inbox::PEER_TTL_MS)),
            now,
        )?;
    }
    Ok(())
}

fn land_forwarded_notice(
    tx: &Connection,
    origin: &str,
    frame: &Frame,
    now: i64,
) -> rusqlite::Result<()> {
    let mut notice = Notice::new(
        &frame.delivery_id,
        Content::text(&frame.item.text),
        frame.item.attention,
    )
    .with_replace_key(&frame.delivery_id);
    let mut data = serde_json::Map::from_iter([("origin_box".into(), json!(origin))]);
    if let Some(sender) = &frame.sender {
        data.insert("sender".into(), json!(sender));
    }
    if let Some(title) = &frame.item.title {
        data.insert("title".into(), json!(title));
    }
    notice.data = Some(data);
    let context = InboxContext::core(INBOX_FAMILY, Attention::Wake);
    let reply = inbox::item::insert_tx(
        tx,
        &context,
        &InboxTarget::Head(frame.agent_id.clone()),
        &notice,
        &[],
        now,
    )?
    .map_err(|_| rusqlite::Error::InvalidQuery)?;
    tx.execute(
        "UPDATE inbox_item SET created_at_ms=?2 WHERE item_id=?1",
        params![reply.item_id, frame.item.created_at_ms],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn fed_peer_projection(
        &self,
        item: &InboxItem,
        project_v2: bool,
    ) -> Result<Option<PeerProjection>, CoreStoreError> {
        let Content::Template(content) = &item.notice.content else {
            return Ok(None);
        };
        let Some(messages) = content
            .template
            .slots
            .get("messages")
            .and_then(|v| v.as_array())
        else {
            return Ok(None);
        };
        let InboxTarget::Head(agent) = &item.target else {
            return Ok(None);
        };
        self.with_read(|conn| {
            let mut result = PeerProjection {
                sender: Sender { agent_id: item.principal.clone(), name: String::new() },
                text: String::new(),
                has_files: has_file_parts(&item.source),
                peer_messages: None,
            };
            for message in messages {
                let id = message["pmid"].as_str().unwrap_or_default();
                let row = conn.query_row("SELECT p.from_name,p.body,p.sender_agent_id,d.canonical_body_bytes
                    FROM peer_messages p LEFT JOIN agent_delivery d ON d.agent_id=p.recipient_agent_id AND d.delivery_id=p.id
                    WHERE p.id=?1 AND p.recipient_agent_id=?2 AND p.discarded_at IS NULL", params![id,agent],
                    |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<Vec<u8>>>(3)?)))
                    .optional()?;
                let (name, text, sender_id, canonical) = row.unwrap_or_else(|| (
                    message["sender"].as_str().unwrap_or_default().into(),
                    message["body"].as_str().unwrap_or_default().into(), None, None,
                ));
                if let Some(raw) = canonical {
                    let body = serde_json::from_slice(&raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
                    result.has_files |= has_file_parts(&body);
                }
                result.has_files |= has_file_parts(message);
                if result.sender.name.is_empty() {
                    result.sender.name = name;
                    if let Some(id) = sender_id { result.sender.agent_id = id; }
                } else {
                    result.text.push_str("\n\n");
                }
                result.text.push_str(&text);
            }
            if project_v2 && !result.has_files {
                result.peer_messages = project_peer_messages(conn, agent, item, &mut result.has_files)?;
            }
            Ok(Some(result))
        })
    }

    pub fn fed_hold_item(
        &self,
        candidate: &Candidate,
        reason: HoldReason,
        sender: Option<&Sender>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let item_id = &candidate.item.item_id;
            if crate::agent_move::protected_item(&tx, item_id)? || crate::agent_move::kept_item(&tx, item_id)? {
                return Ok(());
            }
            if matches!(candidate.item.family.as_str(), "ask_wake" | "parent_question_reminder")
                && crate::agent_move::frozen(&tx, &candidate.agent_id)? {
                return Ok(());
            }
            let previous: Option<String> = tx.query_row("SELECT reason FROM fed_handoff_held WHERE item_id=?1",
                [item_id], |row| row.get(0)).optional()?;
            if candidate.item.family == "peer_message" {
                let Some(item) = inbox::load_item(&tx, item_id)? else { return Ok(()); };
                if inbox::dnd::expiry_passed(&tx, &item, now, Some(&self.head_availability))? {
                    return Ok(());
                }
            }
            let marked = tx.execute("INSERT INTO fed_handoff_held(item_id,reason,at_ms)
                SELECT i.item_id,?2,?3 FROM inbox_item i JOIN entorhinal_residence e ON e.agent_id=i.target_id
                WHERE i.item_id=?1 AND i.state='pending' AND i.target_kind='head'
                    AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=e.agent_id AND a.terminal_reason IS NOT NULL)
                     AND (i.family='peer_message' OR i.expires_at_ms IS NULL OR i.expires_at_ms>?3)
                    AND e.status='held_elsewhere' AND e.holder_box=?4 AND e.epoch=?5
                 ON CONFLICT(item_id) DO UPDATE SET reason=excluded.reason,at_ms=excluded.at_ms
                 WHERE fed_handoff_held.at_ms<0",
                params![item_id, reason.as_str(), now, candidate.dest_box, candidate.gen])?;
            if marked == 0 || previous.as_deref() == Some(reason.as_str()) {
                return tx.commit();
            }
            let Some(sender) = sender else {
                if candidate.item.family == inbox::chat::FAMILY {
                    terminal::chat_failure(&tx, item_id, &candidate.agent_id, &candidate.dest_box,
                        terminal::ChatFailure::Held(reason), now)?;
                } else {
                    tracing::warn!(kind=%candidate.item.family, age_ms=now.saturating_sub(candidate.item.created_at_ms),
                        reason=reason.as_str(), "cross-computer hand-off cannot travel");
                }
                return tx.commit();
            };
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
                [&sender.agent_id],
                |row| row.get(0),
            )? {
                let notice = Notice::new(
                    format!("handoff-files:{item_id}"),
                    Content::text("A message you sent is waiting. Its recipient now runs on another computer, and a message with files or over 512 KiB can't follow it there yet. It's delivered if the recipient comes back to this computer."),
                    Attention::Wake,
                );
                inbox::item::insert_tx(
                    &tx,
                    &InboxContext::core("handoff_files", Attention::Wake),
                    &InboxTarget::Head(sender.agent_id.clone()),
                    &notice,
                    &[],
                    now,
                )?
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            }
            tx.commit()
        })
    }

    pub fn fed_receive(
        &self,
        account: &str,
        origin: &str,
        frame: &Frame,
        now: i64,
    ) -> Result<Receive, CoreStoreError> {
        self.with_conn(|conn| {
            let control = matches!(frame.supervisor_ask,
                Some(SupervisorPayload::Decision { .. } | SupervisorPayload::Retract { .. }));
            if control {
                let tx = crate::board_generations::transaction(conn)?;
                remote::receive_control(&tx, account, origin, frame, now)?;
                publish_custody(&tx, account, origin, frame, Custody {
                    v: 1, delivery_id: frame.delivery_id.clone(), outcome: CustodyOutcome::Accepted,
                    holder: None, gen: Some(frame.gen),
                }, now)?;
                tx.commit_input()?;
                return Ok(Receive::Ack);
            }
            let tx = crate::board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            let ordinary = frame.supervisor_ask.is_none()
                && tx.prepare_cached("SELECT 1 FROM fed_handoff_received WHERE delivery_id=?1")?
                    .exists([&frame.delivery_id])?;
            if frame.supervisor_ask.is_none() && !ordinary
                && crate::restored::accepted_before::handoff_replay(&tx, &frame.delivery_id)? {
                publish_custody(&tx, account, origin, frame, Custody {
                    v: 1, delivery_id: frame.delivery_id.clone(), outcome: CustodyOutcome::Accepted,
                    holder: None, gen: Some(frame.gen),
                }, now)?;
                tx.commit_input()?;
                return Ok(Receive::Ack);
            }
            if !self.entorhinal_residence_current.load(Ordering::Acquire) {
                return Ok(Receive::Delay);
            }
            let Some((status, holder, gen)) = tx.query_row("SELECT
                    CASE WHEN EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NOT NULL)
                         THEN 'unclaimed' ELSE status END, holder_box, epoch
                FROM entorhinal_residence WHERE agent_id=?1",
                [&frame.agent_id], |r| Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,i64>(2)?)))
                .optional()? else {
                return Ok(Receive::Delay);
            };
            let mut answer = Custody {
                v: 1,
                delivery_id: frame.delivery_id.clone(),
                outcome: CustodyOutcome::AgentHeldElsewhere,
                holder: None,
                gen: Some(gen),
            };
            match status.as_str() {
                     "held_here" | "held_elsewhere" | "archived" if gen < frame.gen => return Ok(Receive::Delay),
                    "held_elsewhere" => answer.holder = holder.filter(|id| valid_box(id)),
                     "held_here" => {
                         if let Some(SupervisorPayload::Question { ask_id, revision, question }) = &frame.supervisor_ask {
                             if !remote::receive_question(&tx, account, origin, frame, ask_id, *revision, question, now)? {
                                 return Ok(Receive::Delay);
                             }
                         } else if !ordinary {
                              // A new handoff is not in this head's frozen snapshot. Leave
                              // custody with the sender so it can redirect the same delivery ID.
                              if crate::agent_move::frozen(&tx, &frame.agent_id)? {
                                  return Ok(Receive::Delay);
                              }
                              remember_received(&tx, &frame.delivery_id, now)?;
                              if let Some(messages) = &frame.peer_messages {
                                  land_peer_messages(&tx, frame, messages, now)?;
                              } else if let Some(message) = &frame.chat_message {
                                  let item_id = inbox::chat::insert(
                                      &tx, &message.gateway, &frame.agent_id, &message.source,
                                      &frame.delivery_id, &frame.item.text, now,
                                  )?;
                                  tx.execute("UPDATE inbox_item SET created_at_ms=?2 WHERE item_id=?1",
                                      params![item_id, frame.item.created_at_ms])?;
                              } else if frame.family == Family::Wake && frame.item.kind == inbox::voice_call::FAMILY {
                                  // A build without this family stores the same version 1 frame as
                                  // an ordinary forwarded notice, so the text arrives there too.
                                  inbox::voice_call::land_handed_over(
                                      &tx, &frame.agent_id, &frame.delivery_id, &frame.item.text,
                                      frame.item.created_at_ms, now,
                                  )?;
                              } else {
                                 land_forwarded_notice(&tx, origin, frame, now)?;
                             }
                        }
                        answer.outcome = CustodyOutcome::Accepted;
                        // Identify the accepted send by its frame generation, even if the current claim has advanced.
                        answer.gen = Some(frame.gen);
                    }
                     "unclaimed" | "archived" => {}
                    _ => return Ok(Receive::Delay),
            }
            if ordinary {
                remember_received(&tx, &frame.delivery_id, now)?;
            }
            publish_custody(&tx, account, origin, frame, answer, now)?;
            tx.commit_input()?;
            Ok(Receive::Ack)
        })
    }

    pub fn fed_reconcile(
        &self,
        local_acct: &str,
        now: i64,
        expire: bool,
    ) -> Result<(), CoreStoreError> {
        let local_box = local_acct.strip_prefix("box_").unwrap_or_default();
        let cutoff = now.saturating_sub(RETENTION_MS);
        let work = self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT EXISTS(SELECT 1 {REDIRECT_DUE_SQL})
                 OR EXISTS(SELECT 1 {EXPIRY_DUE_SQL}) OR EXISTS(SELECT 1 {RETRY_DUE_SQL})
                 OR EXISTS(SELECT 1 {})",
                remote::ROUTES_DUE_SQL.replace(":cutoff", ":route_cutoff")
            ))?
            .query_row(
                named_params! {":local_box": local_box, ":cutoff": cutoff, ":route_cutoff": if expire { cutoff } else { i64::MIN }, ":now": now, ":expire": expire},
                |row| row.get::<_, bool>(0),
            )
        })?;
        if !work {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            remote::reconcile(&tx, local_acct, if expire { cutoff } else { i64::MIN }, now)?;
            let due = tx.prepare_cached(&format!("SELECT h.item_id,h.dest_box,h.attempt,h.frame_json,h.remaining_ms,h.retry_count,e.status,e.holder_box,e.epoch
                {REDIRECT_DUE_SQL} ORDER BY h.sent_at_ms LIMIT 64"))?
                .query_map(named_params! {":local_box": local_box}, |row| Ok((read_sent(row)?,row.get::<_,String>(6)?,row.get::<_,Option<String>>(7)?,row.get(8)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (sent, status, holder, gen) in due {
                let dest = if status == "held_here" { Some(local_box) } else { holder.as_deref() };
                if let Some(dest) = dest.filter(|id| valid_box(id)) {
                    redirect(&tx, local_acct, sent, dest, gen, now)?;
                }
            }
            let expired = tx.prepare_cached(&format!("SELECT item_id,dest_box,attempt,frame_json,remaining_ms,retry_count
                {EXPIRY_DUE_SQL} ORDER BY sent_at_ms LIMIT 64"))?
                .query_map(named_params! {":cutoff": cutoff, ":expire": expire}, read_sent)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for sent in expired {
                close(&tx, &sent, "expired", now)?;
                tx.execute("UPDATE inbox_item SET state='retired',retired_reason='handoff_expired',terminal_at_ms=?2
                    WHERE item_id=?1 AND state='handed_off'", params![sent.item_id, now])?;
                if sent.frame.family == Family::Peer {
                    crate::agent_registry::expire_fed_peer_item(&tx, &sent.item_id, now)?;
                } else if sent.frame.chat_message.is_some() {
                    terminal::chat_failure(&tx, &sent.item_id, &sent.frame.agent_id, &sent.dest_box,
                        terminal::ChatFailure::Expired(&sent.frame.item.text), now)?;
                } else {
                    tracing::warn!(kind=%sent.frame.item.kind, age_ms=now.saturating_sub(sent.frame.item.created_at_ms),
                        "cross-computer hand-off expired");
                }
            }
            let retries = tx.prepare_cached(&format!("SELECT item_id,dest_box,attempt,frame_json,remaining_ms,retry_count
                {RETRY_DUE_SQL} ORDER BY retry_at_ms LIMIT 64"))?
                .query_map(named_params! {":cutoff": cutoff, ":now": now}, read_sent)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for sent in retries {
                retry(&tx, local_acct, sent, now)?;
            }
            tx.commit_at(now)
        })
    }

    pub fn fed_candidates(&self, after: i64, now: i64) -> Result<Vec<Candidate>, CoreStoreError> {
        self.with_read(|conn| read_fed_candidates_in(conn, after, now))
    }

    /// Keep the previous reason so an unchanged verdict doesn't notify twice.
    /// A new program version may be able to send a message the old one held back.
    pub fn fed_retry_held_on_start(&self) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE fed_handoff_held SET at_ms=~at_ms WHERE at_ms>=0",
                [],
            )?;
            Ok(())
        })
    }

    pub fn fed_send(
        &self,
        local_acct: &str,
        candidate: &Candidate,
        family: Family,
        sender: Option<Sender>,
        item: PortableItem,
        now: i64,
    ) -> Result<SendOutcome, CoreStoreError> {
        let chat_message = if candidate.item.family == inbox::chat::FAMILY {
            Some(PortableChatMessage {
                gateway: candidate.item.delegated_source.clone(),
                source: serde_json::from_value(candidate.item.source.clone())
                    .map_err(|error| CoreStoreError::new(error.to_string()))?,
            })
        } else {
            None
        };
        self.fed_send_frame(
            local_acct,
            candidate,
            Frame {
                v: if chat_message.is_some() { 2 } else { 1 },
                delivery_id: String::new(),
                agent_id: candidate.agent_id.clone(),
                gen: candidate.gen,
                family,
                sender,
                item,
                peer_messages: None,
                supervisor_ask: None,
                chat_message,
            },
            now,
        )
    }

    pub fn fed_send_peer_v2(
        &self,
        local_acct: &str,
        candidate: &Candidate,
        messages: Vec<PortablePeerMessage>,
        now: i64,
    ) -> Result<SendOutcome, CoreStoreError> {
        self.fed_send_frame(
            local_acct,
            candidate,
            Frame {
                v: 2,
                delivery_id: String::new(),
                agent_id: candidate.agent_id.clone(),
                gen: candidate.gen,
                family: Family::Peer,
                sender: None,
                item: PortableItem {
                    kind: inbox::PEER_MESSAGE.into(),
                    attention: candidate.item.notice.attention,
                    title: None,
                    text: String::new(),
                    created_at_ms: candidate.item.created_at_ms,
                },
                peer_messages: Some(messages),
                supervisor_ask: None,
                chat_message: None,
            },
            now,
        )
    }

    fn fed_send_frame(
        &self,
        local_acct: &str,
        candidate: &Candidate,
        mut frame: Frame,
        now: i64,
    ) -> Result<SendOutcome, CoreStoreError> {
        self.with_conn(|conn| {
            if !frame.valid_payload() {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if crate::agent_move::protected_item(&tx, &candidate.item.item_id)? || crate::agent_move::kept_item(&tx, &candidate.item.item_id)? {
                return Ok(SendOutcome::Changed);
            }
            if matches!(candidate.item.family.as_str(), "ask_wake" | "parent_question_reminder")
                && crate::agent_move::frozen(&tx, &candidate.agent_id)?
            {
                return Ok(SendOutcome::Changed);
            }
            if candidate.item.family == "peer_message" {
                let Some(item) = inbox::load_item(&tx, &candidate.item.item_id)? else { return Ok(SendOutcome::Changed); };
                if inbox::dnd::expiry_passed(&tx, &item, now, Some(&self.head_availability))? {
                    return Ok(SendOutcome::Changed);
                }
            }
            if tx.execute("UPDATE inbox_item SET state='handed_off' WHERE item_id=?1 AND state='pending'
                AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?2 AND a.terminal_reason IS NOT NULL)
                 AND NOT EXISTS(SELECT 1 FROM fed_handoff_held WHERE item_id=?1 AND at_ms>=0)
                AND NOT EXISTS(SELECT 1 FROM agent_move_incoming_fence WHERE agent_id=?2)
                 AND (family='peer_message' OR expires_at_ms IS NULL OR expires_at_ms>?5)
                AND EXISTS(SELECT 1 FROM entorhinal_residence WHERE agent_id=?2 AND status='held_elsewhere'
                    AND holder_box=?3 AND epoch=?4)",
                params![candidate.item.item_id,candidate.agent_id,candidate.dest_box,candidate.gen,now])? == 0 {
                return Ok(SendOutcome::Changed);
            }
            let prior = tx.query_row("SELECT delivery_id,attempt FROM fed_handoff WHERE item_id=?1 ORDER BY attempt DESC LIMIT 1",
                [&candidate.item.item_id], |r| Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?))).optional()?;
            let (delivery_id, attempt) = match prior {
                Some((id, attempt)) => (id, attempt + 1),
                None if frame.peer_messages.is_none() => (first_delivery_id(&candidate.item.item_id), 1),
                None => (crate::mint_id(&tx,"handoff")?, 1),
            };
            let expiry: Option<i64> = tx.query_row("SELECT expires_at_ms FROM inbox_item WHERE item_id=?1",
                [&candidate.item.item_id], |r| r.get(0))?;
            frame.delivery_id = delivery_id;
            let body = json_text(&frame)?;
            if body.len() > MAX_BODY_BYTES {
                return Ok(SendOutcome::TooLarge);
            }
            send(&tx, local_acct, &candidate.dest_box, &candidate.item.item_id, &frame, body, attempt, expiry.map(|at| at.saturating_sub(now)), now)?;
            tx.commit()?;
            Ok(SendOutcome::Sent)
        })
    }

    pub fn fed_custody(
        &self,
        local_acct: &str,
        origin: &str,
        answer: &Custody,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, TransactionBehavior::Immediate)?;
            if supervisor_custody(&tx, origin, answer, now)? {
                tx.commit_input()?;
                return Ok(());
            }
            let mut scheduled = false;
            let sent = tx.query_row("SELECT item_id,dest_box,attempt,frame_json,remaining_ms,retry_count
                FROM fed_handoff h WHERE delivery_id=?1 AND state='sent'
                AND (?2 OR NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=h.agent_id AND a.terminal_reason IS NOT NULL))",
                params![answer.delivery_id, answer.outcome == CustodyOutcome::Accepted], read_sent).optional()?;
            if let Some(sent) = sent.filter(|sent| origin == sent.dest_box) {
                match answer.outcome {
                    CustodyOutcome::Accepted if answer.gen.is_none_or(|gen| gen == sent.frame.gen) => {
                        accept_sent(&tx, &sent, now)?;
                    }
                    CustodyOutcome::Accepted => {}
                    CustodyOutcome::AgentHeldElsewhere => {
                        let holder = answer.holder.as_deref().filter(|id| valid_box(id) && local_acct.strip_prefix("box_") != Some(id));
                        if let (Some(holder), Some(gen)) = (holder, answer.gen.filter(|&gen| gen > sent.frame.gen)) {
                            redirect(&tx, local_acct, sent, holder, gen, now)?;
                        } else {
                            scheduled = tx.execute("UPDATE fed_handoff SET retry_at_ms=?3
                                WHERE delivery_id=?1 AND attempt=?2 AND retry_at_ms IS NULL",
                                params![answer.delivery_id, sent.attempt, now.saturating_add(FIRST_RETRY_MS)])? != 0;
                        }
                    }
                }
            } else if answer.outcome == CustodyOutcome::Accepted {
                accept_after_return(&tx, origin, answer, now)?;
            }
            tx.commit_input()?;
            if scheduled {
                tracing::warn!(delivery_id=%answer.delivery_id, %origin, holder=?answer.holder, gen=?answer.gen,
                    "the receiving computer says this hand-off's agent isn't there and names no newer computer for it; resending after 1 minute, then less often, until it's accepted, redirected or expires");
            }
            Ok(())
        })
    }
}

/// The ID of an item's first hand-off comes from the item. A store that was put back from an
/// older copy hands the item over again, and the other computer knows the item only by this
/// ID. Messages between agents have IDs of their own, which it compares instead.
fn first_delivery_id(item_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let hex = format!("{:x}", Sha256::digest(item_id.as_bytes()));
    format!("handoff_{}", &hex[..16])
}

fn supervisor_custody(
    tx: &Connection,
    origin: &str,
    answer: &Custody,
    now: i64,
) -> rusqlite::Result<bool> {
    let delivery = tx
        .query_row(
            "SELECT item_id, supervisor_kind, dest_box, gen, state
        FROM fed_handoff WHERE delivery_id=?1 AND supervisor_kind IS NOT NULL",
            [&answer.delivery_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, String>(4)?,
                ))
            },
        )
        .optional()?;
    let Some((ask_id, kind, dest, gen, state)) = delivery else {
        return Ok(false);
    };
    if answer.outcome == CustodyOutcome::Accepted && dest == origin && answer.gen == Some(gen) {
        if kind == "question" {
            tx.execute(
                "UPDATE fed_supervisor_route SET custody=1 WHERE ask_id=?1 AND holder_box=?2",
                params![ask_id, origin],
            )?;
        }
        if state == "sent" {
            let sent = tx.query_row(
                "SELECT item_id,dest_box,attempt,frame_json,remaining_ms,retry_count
                FROM fed_handoff WHERE delivery_id=?1 AND state='sent'",
                [&answer.delivery_id],
                read_sent,
            )?;
            close(tx, &sent, "accepted", now)?;
        }
    }
    Ok(true)
}

fn publish_custody(
    tx: &Connection,
    account: &str,
    origin: &str,
    frame: &Frame,
    answer: Custody,
    now: i64,
) -> rusqlite::Result<()> {
    let msg_id = format!(
        "{}:custody:{}:{}",
        answer.delivery_id,
        answer.outcome.as_str(),
        answer.gen.unwrap_or(frame.gen)
    );
    // The bus and the outbox send one ID only once. A sender that asks again after its
    // acceptance went out has lost that answer, for example with a store put back from an
    // older copy, and would report the message as not delivered.
    let msg_id = if frame.supervisor_ask.is_some()
        || (answer.outcome == CustodyOutcome::Accepted
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM bus_outbox WHERE msg_id=?1 AND published_at IS NOT NULL)",
                [&msg_id],
                |row| row.get(0),
            )?) {
        crate::mint_id(tx, "handoff_custody")?
    } else {
        msg_id
    };
    publish(
        tx,
        msg_id,
        fedsend(account, origin, "peer", &["custody"])?,
        "custody",
        &answer.delivery_id,
        json_text(&answer)?,
        now,
    )
}
