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

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct Sender {
    pub account_id: String,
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
    Accepted { item_id: String, duplicate: bool },
    Conflict { item_id: String },
    AgentUnknown,
    AgentGone,
    AgentMerged { into: String },
}

impl AlfonsoCoreStore {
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

pub(crate) fn insert(
    conn: &Connection,
    gateway: &str,
    agent_id: &str,
    source: &Source,
    key: &str,
    rendered: &str,
    now: i64,
) -> rusqlite::Result<String> {
    let context = InboxContext::namespaced(
        &format!("reserved:{gateway}"),
        FAMILY,
        gateway,
        Attention::Wake,
        true,
    )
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
