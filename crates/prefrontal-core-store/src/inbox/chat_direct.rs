//! Direct messages from an external chat (Slack, Discord, Teams, Telegram) to
//! a head's bot, and the head's replies to them.
//!
//! A direct message is a peer message from an external sender: it gets a
//! pmid and shows in `peer_inbox`, and the head answers it with
//! `peer_send(reply_to_pmid=…)`. The wake itself is the ordinary chat notice,
//! written in the same transaction. `external_chat_message` keeps the room
//! and message refs the reply needs, and the replies themselves, because Chat
//! Bots has no history to read back for some platforms.

use super::chat::{insert, Delivery, Source};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension, Row, Transaction, TransactionBehavior};

/// One incoming direct message, as the intake prepared it.
pub struct DirectMessage<'a> {
    pub room_ref: &'a str,
    pub message_ref: &'a str,
    /// Who sent it, as the head should see them named.
    pub author: String,
    /// The message text, already sanitized for display.
    pub body: String,
}

/// A row of `external_chat_message`: an incoming direct message (keyed by its
/// pmid) or one of the head's replies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalChatEntry {
    pub entry_id: String,
    pub agent_id: String,
    pub incoming: bool,
    pub gateway: String,
    pub platform: String,
    pub room_ref: String,
    pub message_ref: Option<String>,
    pub reply_to_pmid: Option<String>,
    pub author: String,
    pub body: String,
    pub sent_at_ms: i64,
}

/// One stored peer message between two agents, for a conversation read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConversationMessage {
    pub pmid: String,
    pub sender_agent_id: Option<String>,
    pub from_name: String,
    pub body: String,
    pub reply_to_pmid: Option<String>,
    pub created_at: i64,
}

const ENTRY_COLUMNS: &str = "entry_id, agent_id, direction, gateway, platform, room_ref, \
     message_ref, reply_to_pmid, author, body, sent_at_ms";

fn entry(row: &Row<'_>) -> rusqlite::Result<ExternalChatEntry> {
    Ok(ExternalChatEntry {
        entry_id: row.get(0)?,
        agent_id: row.get(1)?,
        incoming: row.get::<_, String>(2)? == "in",
        gateway: row.get(3)?,
        platform: row.get(4)?,
        room_ref: row.get(5)?,
        message_ref: row.get(6)?,
        reply_to_pmid: row.get(7)?,
        author: row.get(8)?,
        body: row.get(9)?,
        sent_at_ms: row.get(10)?,
    })
}

impl AlfonsoCoreStore {
    /// Accept a direct message: one peer message row (already delivered, so
    /// the peer delivery path doesn't wake the head a second time), its
    /// external refs, and the chat notice that wakes the head. `render`
    /// builds the notice text from the minted pmid. A replayed turn id
    /// answers from its receipt, exactly as for a channel message.
    #[allow(clippy::too_many_arguments)]
    pub fn deliver_chat_direct(
        &self,
        gateway: &str,
        agent_id: &str,
        source: &Source,
        request_hash: &[u8],
        message: &DirectMessage<'_>,
        render: impl FnOnce(&str) -> String,
        now: i64,
    ) -> Result<Delivery, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let agent =
                match self.admit_chat_delivery(&tx, gateway, agent_id, source, request_hash)? {
                    Ok(agent) => agent,
                    Err(decided) => return Ok(decided),
                };
            let to_name = agent.map_or_else(|| agent_id.to_owned(), |row| row.name);
            let pmid = crate::mint_id(&tx, "pm")?;
            tx.execute(
                "INSERT INTO peer_messages(
                   id, from_name, to_name, body, urgency, created_at, delivered_at, attempts,
                   recipient_agent_id, one_way
                 ) VALUES (?1, ?2, ?3, ?4, 'medium', ?5, ?5, 0, ?6, 0)",
                params![pmid, message.author, to_name, message.body, now, agent_id],
            )?;
            tx.execute(
                "INSERT INTO external_chat_message(
                   entry_id, agent_id, direction, gateway, platform, room_ref, message_ref,
                   author, body, sent_at_ms
                 ) VALUES (?1, ?2, 'in', ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    pmid,
                    agent_id,
                    gateway,
                    source.platform,
                    message.room_ref,
                    message.message_ref,
                    message.author,
                    message.body,
                    i64::try_from(source.sent_at_ms).unwrap_or(now),
                ],
            )?;
            let key = crate::mint_id(&tx, "chat-notice-")?;
            let item_id = insert(&tx, gateway, agent_id, source, &key, &render(&pmid), now)?;
            tx.execute(
                "INSERT INTO chat_delivery_receipt (gateway,turn_id,request_hash,item_id) VALUES (?1,?2,?3,?4)",
                params![gateway, source.turn_id, request_hash, item_id],
            )?;
            tx.commit()?;
            Ok(Delivery::Accepted {
                item_id,
                duplicate: false,
            })
        })
    }

    /// The incoming direct message stored under `pmid`, if that pmid is one.
    pub fn external_direct_message(
        &self,
        pmid: &str,
    ) -> Result<Option<ExternalChatEntry>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM external_chat_message
                     WHERE entry_id = ?1 AND direction = 'in'"
                ),
                [pmid],
                entry,
            )
            .optional()
        })
    }

    /// Record the head's reply to `incoming` once per `call_key`, so a
    /// retried tool call leaves one row.
    pub fn record_external_reply(
        &self,
        incoming: &ExternalChatEntry,
        call_key: &str,
        message_ref: Option<&str>,
        body: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let entry_id = crate::mint_id(conn, "extout")?;
            conn.execute(
                "INSERT OR IGNORE INTO external_chat_message(
                   entry_id, agent_id, direction, gateway, platform, room_ref, message_ref,
                   reply_to_pmid, author, body, call_key, sent_at_ms
                 ) VALUES (?1, ?2, 'out', ?3, ?4, ?5, ?6, ?7, '', ?8, ?9, ?10)",
                params![
                    entry_id,
                    incoming.agent_id,
                    incoming.gateway,
                    incoming.platform,
                    incoming.room_ref,
                    message_ref,
                    incoming.entry_id,
                    body,
                    call_key,
                    now,
                ],
            )?;
            Ok(())
        })
    }

    /// One page of what this machine holds for an external direct
    /// conversation, oldest first, and the total. `offset` counts back from
    /// the newest entry.
    pub fn external_conversation(
        &self,
        agent_id: &str,
        room_ref: &str,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<ExternalChatEntry>, i64), CoreStoreError> {
        self.with_read(|conn| {
            let total = conn.query_row(
                "SELECT COUNT(*) FROM external_chat_message WHERE agent_id = ?1 AND room_ref = ?2",
                params![agent_id, room_ref],
                |row| row.get(0),
            )?;
            let mut page = conn
                .prepare(&format!(
                    "SELECT {ENTRY_COLUMNS} FROM external_chat_message
                     WHERE agent_id = ?1 AND room_ref = ?2
                     ORDER BY sent_at_ms DESC, entry_id DESC LIMIT ?3 OFFSET ?4"
                ))?
                .query_map(params![agent_id, room_ref, limit, offset], entry)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            page.reverse();
            Ok((page, total))
        })
    }

    /// One page of the peer messages between two agents in both directions,
    /// oldest first, and the total. `offset` counts back from the newest.
    pub fn peer_conversation(
        &self,
        agent_id: &str,
        other_agent_id: &str,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<ConversationMessage>, i64), CoreStoreError> {
        const BETWEEN: &str = "((sender_agent_id = ?1 AND recipient_agent_id = ?2)
             OR (sender_agent_id = ?2 AND recipient_agent_id = ?1))";
        self.with_read(|conn| {
            let total = conn.query_row(
                &format!("SELECT COUNT(*) FROM peer_messages WHERE {BETWEEN}"),
                params![agent_id, other_agent_id],
                |row| row.get(0),
            )?;
            let mut page = conn
                .prepare(&format!(
                    "SELECT id, sender_agent_id, from_name, body, reply_to_pmid, created_at
                     FROM peer_messages WHERE {BETWEEN}
                     ORDER BY created_at DESC, rowid DESC LIMIT ?3 OFFSET ?4"
                ))?
                .query_map(params![agent_id, other_agent_id, limit, offset], |row| {
                    Ok(ConversationMessage {
                        pmid: row.get(0)?,
                        sender_agent_id: row.get(1)?,
                        from_name: row.get(2)?,
                        body: row.get(3)?,
                        reply_to_pmid: row.get(4)?,
                        created_at: row.get(5)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            page.reverse();
            Ok((page, total))
        })
    }

    /// The two agents a stored peer message is between, sender first, when
    /// both are registry agents.
    pub fn peer_message_agents(
        &self,
        pmid: &str,
    ) -> Result<Option<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT sender_agent_id, recipient_agent_id FROM peer_messages
                 WHERE id = ?1 AND sender_agent_id IS NOT NULL AND recipient_agent_id IS NOT NULL",
                [pmid],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
        })
    }
}
