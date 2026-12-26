//! The words of a finished voice call, handed over by the module that led it.
//!
//! The module keeps no copy once this store accepts the text, so from then on
//! the inbox alone sees to it that the agent gets the text, once.

use super::{item::insert_tx, InboxContext, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Map, Value};

pub const FAMILY: &str = "voice_call";
/// The inbox list and the wake record show an item of this family by this name.
pub const LABEL: &str = "Voice call";

/// How long after its lease ended a module may still hand over a call. A module
/// that got no answer repeats the request for a day.
const HAND_OVER_MS: i64 = 24 * 60 * 60 * 1000;

pub struct Call<'a> {
    /// The module on whose verified route the request came.
    pub module: &'a str,
    pub agent_id: &'a str,
    pub call_id: &'a str,
    pub send_id: &'a str,
    pub text: &'a str,
    pub said_at_ms: i64,
    /// The call's card in the agent's chat, as `{writer, id}`.
    pub notice_record: Option<Value>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Delivery {
    Accepted { duplicate: bool },
    Conflict,
    CallUnknown,
    CallOver,
    AgentGone,
}

/// The call's lease is the only permission: with it the person let this module
/// into this chat for this call. How the lease ended doesn't matter.
fn lease_refusal(
    conn: &Connection,
    call: &Call<'_>,
    now: i64,
) -> rusqlite::Result<Option<Delivery>> {
    let ended_at: Option<Option<i64>> = conn
        .query_row(
            "SELECT ended_at FROM head_reader_lease
             WHERE agent_id=?1 AND reader_module=?2 AND purpose='voice_front' AND call_id=?3
             ORDER BY ended_at IS NOT NULL, ended_at DESC LIMIT 1",
            params![call.agent_id, call.module, call.call_id],
            |row| row.get(0),
        )
        .optional()?;
    Ok(match ended_at {
        None => Some(Delivery::CallUnknown),
        Some(Some(at)) if now.saturating_sub(at) > HAND_OVER_MS => Some(Delivery::CallOver),
        Some(_) => None,
    })
}

fn context(principal: &str, source: Value) -> InboxContext {
    // The item holds what the person said, so do-not-disturb lets it through, as
    // it does the person's typed messages.
    InboxContext::namespaced(principal, FAMILY, FAMILY, Attention::Wake, true)
        .with_source(source, true)
}

fn refused(message: String) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(message)))
}

impl AlfonsoCoreStore {
    pub fn deliver_voice_call(
        &self,
        call: &Call<'_>,
        now: i64,
    ) -> Result<Delivery, CoreStoreError> {
        let context = context(
            &format!("reserved:{}", call.module),
            json!({"module_id":call.module, "call_id":call.call_id, "said_at_ms":call.said_at_ms}),
        );
        let mut notice = Notice::new(call.send_id, Content::text(call.text), Attention::Wake);
        notice.data = call
            .notice_record
            .clone()
            .map(|record| Map::from_iter([("notice_record".into(), record)]));
        let target = InboxTarget::Head(call.agent_id.into());
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            // A repeated request is answered from its receipt before anything else
            // is checked: the lease may be a day old by then, or the agent retired.
            // Receipts are kept per target, but a send id names one call.
            let accepted_for: Option<String> = tx
                .query_row(
                    "SELECT target_id FROM inbox_receipt
                     WHERE principal=?1 AND delegated_source=?2 AND target_kind='head'
                       AND idempotency_key=?3",
                    params![format!("reserved:{}", call.module), FAMILY, call.send_id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(agent) = accepted_for {
                let same = agent == call.agent_id
                    && insert_tx(&tx, &context, &target, &notice, &[], now)?.is_ok();
                return Ok(if same {
                    Delivery::Accepted { duplicate: true }
                } else {
                    Delivery::Conflict
                });
            }
            if let Some(refusal) = lease_refusal(&tx, call, now)? {
                return Ok(refusal);
            }
            match self.living_recipient(&tx, call.agent_id)? {
                Ok((Some(_), _) | (None, true)) => {}
                // The lease proves that the agent once lived here.
                Ok((None, false)) | Err(_) => return Ok(Delivery::AgentGone),
            }
            insert_tx(&tx, &context, &target, &notice, &[], now)?
                .map_err(|refusal| refused(refusal.message))?;
            tx.commit()?;
            Ok(Delivery::Accepted { duplicate: false })
        })
    }
}

/// Store the words of a call that another computer accepted for an agent that
/// lives here now. The call's card stays behind in that computer's chat store,
/// so the item has no pointer to it.
pub(crate) fn land_handed_over(
    tx: &Connection,
    agent_id: &str,
    delivery_id: &str,
    text: &str,
    created_at_ms: i64,
    now: i64,
) -> rusqlite::Result<()> {
    let reply = insert_tx(
        tx,
        &context("core", json!({})),
        &InboxTarget::Head(agent_id.into()),
        &Notice::new(delivery_id, Content::text(text), Attention::Wake),
        &[],
        now,
    )?
    .map_err(|refusal| refused(refusal.message))?;
    tx.execute(
        "UPDATE inbox_item SET created_at_ms=?2 WHERE item_id=?1",
        params![reply.item_id, created_at_ms],
    )?;
    Ok(())
}

/// The stored notice of a call as another computer gets it when the agent moves
/// there: without the pointer to the card, which stays in this computer's chat
/// store.
pub(crate) fn notice_for_a_move(notice_json: &str) -> serde_json::Result<String> {
    let mut notice: Notice = serde_json::from_str(notice_json)?;
    notice.data = None;
    serde_json::to_string(&notice)
}
