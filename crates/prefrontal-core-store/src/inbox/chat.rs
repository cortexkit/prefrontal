use super::{item::insert_tx, InboxContext, InboxTarget};
use crate::{
    agent_identity_replica::{query_cutover_state, CutoverState},
    agent_registry::{AgentRole, AgentRow, AgentTerminal},
    AlfonsoCoreStore, CoreStoreError,
};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

pub const FAMILY: &str = "chat_message";

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct Place {
    pub kind: String,
    /// Absent when the delivery names an external room ref instead: Chat Bots
    /// then keeps the platform's channel id to itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// The external room a delivery came from (`ext:` ref) and whether it is a
/// channel or a direct conversation.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct RoomRef {
    #[serde(rename = "ref")]
    pub reference: String,
    pub kind: String,
}

/// Who a sender is to this computer, as Chat Bots knows it from its own list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SenderRole {
    /// The person this computer belongs to. They proved it with a code from Alfonso.
    Owner,
    /// Somebody whom that person lets ask.
    Allowed,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct Sender {
    /// The linked account, or with a role the sender's opaque id in Chat Bots' list. It keeps
    /// one name for both, because apps and older versions on other computers read it.
    pub account_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<SenderRole>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct Source {
    pub platform: String,
    pub place: Place,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    pub sender: Sender,
    pub turn_id: String,
    pub sent_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room: Option<RoomRef>,
    /// The message's external ref; it starts with the room ref.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Delivery {
    Accepted {
        item_id: String,
        duplicate: bool,
    },
    Conflict {
        item_id: String,
    },
    AgentUnknown,
    AgentGone,
    AgentMerged {
        into: String,
    },
    /// The Fonso lives on another computer, where this computer's bot can't be answered from.
    AgentElsewhere {
        computer: Option<String>,
        agent_name: Option<String>,
    },
}

impl Source {
    pub fn from_owner(&self) -> bool {
        self.sender.role == Some(SenderRole::Owner)
    }
}

/// Whether a stored item is a message that the person wrote in an outside chat.
pub(super) fn is_from_owner(family: &str, source: &serde_json::Value) -> bool {
    family == FAMILY && source["sender"]["role"] == "owner"
}

/// Whether Chat Bots took this message back after it was accepted. A notice that waits in the
/// Fonso's chat program is then retracted by the ordinary check for outdated notices.
pub(super) fn is_revoked(item: &super::InboxItem) -> bool {
    item.family == FAMILY && item.source["revoked"] == true
}

/// What [`AlfonsoCoreStore::revoke_chat_sender`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Revocation {
    /// Messages that no Fonso will get.
    pub dropped: usize,
    /// Messages that a Fonso's chat program already has. They are taken back from it, unless
    /// the Fonso started on them first.
    pub recalling: usize,
}

const REVOCABLE_SQL: &str =
    "SELECT item_id, state, target_id, json_extract(source_json,'$.message')
     FROM inbox_item
     WHERE state IN ('pending','in_flight','unconfirmed') AND target_kind='head'
       AND principal=?1 AND family=?2
       AND json_extract(source_json,'$.sender.account_id')=?3
       AND json_extract(source_json,'$.sender.role') IS NOT NULL
     ORDER BY insert_seq";

impl AlfonsoCoreStore {
    /// Take back every message of one sender that its Fonso hasn't started on. `None` when a
    /// Fonso with such a message is moving to another computer: nothing changed then, and the
    /// caller asks again.
    pub fn revoke_chat_sender(
        &self,
        gateway: &str,
        reference: &str,
        now: i64,
    ) -> Result<Option<Revocation>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let rows = tx
                .prepare_cached(REVOCABLE_SQL)?
                .query_map(params![principal(gateway), FAMILY, reference], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut revocation = Revocation::default();
            for (item_id, state, agent_id, message) in rows {
                // The Fonso moved to another computer and took this message along. This row is kept
                // for the record only, so changing it would take nothing back.
                if crate::agent_move::kept_item(&tx, &item_id)? {
                    continue;
                }
                if crate::agent_move::protected_item(&tx, &item_id)? {
                    return Ok(None);
                }
                if state == "pending" {
                    tx.execute(
                        "UPDATE inbox_item SET state='retired', retired_reason='withdrawn', terminal_at_ms=?2
                         WHERE item_id=?1",
                        params![item_id, now],
                    )?;
                    revocation.dropped += 1;
                } else {
                    tx.execute(
                        "UPDATE inbox_item SET source_json=json_set(source_json,'$.revoked',json('true'))
                         WHERE item_id=?1",
                        [&item_id],
                    )?;
                    revocation.recalling += 1;
                }
                super::chat_direct::forget_unread(&tx, gateway, &agent_id, message.as_deref())?;
            }
            tx.commit()?;
            Ok(Some(revocation))
        })
    }

    pub fn deliver_chat_message(
        &self,
        gateway: &str,
        agent_id: &str,
        source: &Source,
        request_hash: &[u8],
        rendered: &str,
        text: &str,
        now: i64,
    ) -> Result<Delivery, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Err(decided) = self.admit_chat_delivery(&tx, gateway, agent_id, source, request_hash)? {
                return Ok(decided);
            }
            let key = crate::mint_id(&tx, "chat-notice-")?;
            let item_id = insert(&tx, gateway, agent_id, source, &key, rendered, now)?;
            let preview = text.chars().take(120).collect::<String>();
            tx.execute("UPDATE inbox_item SET source_json=json_set(source_json,'$.handoff_preview',?2)
                        WHERE item_id=?1", params![item_id, preview])?;
            tx.execute(
                "INSERT INTO chat_delivery_receipt (gateway,turn_id,request_hash,item_id) VALUES (?1,?2,?3,?4)",
                params![gateway, source.turn_id, request_hash, item_id],
            )?;
            tx.commit()?;
            Ok(Delivery::Accepted { item_id, duplicate: false })
        })
    }

    /// The checks every chat delivery makes before it writes: a replayed turn
    /// id answers from its receipt, and the agent must be a live head this
    /// machine holds or one held elsewhere. `Err` carries the decided outcome;
    /// `Ok` carries the agent's row when this machine has one.
    pub(super) fn admit_chat_delivery(
        &self,
        tx: &Transaction<'_>,
        gateway: &str,
        agent_id: &str,
        source: &Source,
        request_hash: &[u8],
    ) -> rusqlite::Result<Result<Option<AgentRow>, Delivery>> {
        let prior = tx.query_row(
            "SELECT request_hash, item_id FROM chat_delivery_receipt WHERE gateway=?1 AND turn_id=?2",
            params![gateway, source.turn_id],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?)),
        ).optional()?;
        if let Some((hash, item_id)) = prior {
            return Ok(Err(if hash == request_hash {
                Delivery::Accepted {
                    item_id,
                    duplicate: true,
                }
            } else {
                Delivery::Conflict { item_id }
            }));
        }
        let (agent, held_elsewhere) = match self.living_recipient(tx, agent_id)? {
            Ok(recipient) => recipient,
            Err(refusal) => return Ok(Err(refusal)),
        };
        // A sender without a role comes from a Chat Bots that doesn't know this refusal.
        if held_elsewhere && source.sender.role.is_some() {
            let computer = tx.query_row(
                "SELECT holder_name FROM entorhinal_residence WHERE agent_id=?1",
                [agent_id],
                |row| row.get(0),
            )?;
            let agent_name = agent.map(|row| row.name);
            return Ok(Err(Delivery::AgentElsewhere {
                computer,
                agent_name,
            }));
        }
        if agent
            .as_ref()
            .is_some_and(|row| row.role == AgentRole::Hiree)
            || (agent.is_none() && !held_elsewhere)
        {
            return Ok(Err(Delivery::AgentUnknown));
        }
        Ok(Ok(agent))
    }

    /// The row this machine has for `agent_id`, and whether another computer
    /// holds the agent. `Err` when the agent was retired, archived or merged.
    /// Both are absent for an id that nobody knows.
    pub(super) fn living_recipient(
        &self,
        tx: &Transaction<'_>,
        agent_id: &str,
    ) -> rusqlite::Result<Result<(Option<AgentRow>, bool), Delivery>> {
        if matches!(
            query_cutover_state(tx, self.is_agent_identity_cut())?,
            Some(CutoverState::AwaitingImport | CutoverState::ImportCommitted)
        ) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let agent = crate::agent_registry::load_agent(tx, agent_id)?;
        match agent.as_ref().and_then(|row| row.terminal.as_ref()) {
            Some(AgentTerminal::Merged { into_agent_id, .. }) => {
                return Ok(Err(Delivery::AgentMerged {
                    into: into_agent_id.clone(),
                }));
            }
            Some(AgentTerminal::Deleted { .. }) => return Ok(Err(Delivery::AgentGone)),
            None => {}
        }
        let residence: Option<String> = tx
            .query_row(
                "SELECT status FROM entorhinal_residence WHERE agent_id=?1",
                [agent_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(match residence.as_deref() {
            Some("archived") => Err(Delivery::AgentGone),
            status => Ok((agent, status == Some("held_elsewhere"))),
        })
    }
}

fn principal(gateway: &str) -> String {
    format!("reserved:{gateway}")
}

pub(crate) fn insert(
    conn: &Connection,
    gateway: &str,
    agent_id: &str,
    source: &Source,
    key: &str,
    rendered: &str,
    now: i64,
) -> rusqlite::Result<String> {
    let context =
        InboxContext::namespaced(&principal(gateway), FAMILY, gateway, Attention::Wake, true)
            .with_source(
                serde_json::to_value(source)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?,
                false,
            );
    let notice = Notice::new(key, Content::text(rendered), Attention::Wake);
    let reply = insert_tx(
        conn,
        &context,
        &InboxTarget::Head(agent_id.into()),
        &notice,
        &[],
        now,
    )?
    .map_err(|error| {
        rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(error.message)))
    })?;
    reply.item_id.ok_or(rusqlite::Error::InvalidQuery)
}
