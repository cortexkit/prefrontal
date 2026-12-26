//! Bounces for peer messages that another computer handed over to this one.
//!
//! The sending computer settles its delivery as soon as this one accepts the
//! message, so only this one can still tell the sender that the recipient never
//! got it. The bounce is the one a message sent on this computer gets, and it
//! reaches a sender on another computer as any other message to it does.

use super::*;
use crate::inbox::{InboxItem, InboxTarget};

/// The messages of peer item `?1` that another computer handed over and whose
/// recipient hasn't got them, in the shape of `PEER_ITEM_DELIVERIES_SQL`. A
/// message sent on this computer always has a delivery row here; one that was
/// handed over never does.
const RECEIVED_SQL: &str = "SELECT p.recipient_agent_id,p.id,'',CAST(p.body AS BLOB),p.urgency,NULL,'accepted_queued',
        'queued',NULL,p.sender_agent_id,p.created_at,NULL,0,NULL,NULL,agent.name
        FROM inbox_peer_message m
        JOIN peer_messages p ON p.id=m.message_id AND p.recipient_agent_id=m.recipient_agent_id
        JOIN agent ON agent.agent_id=p.recipient_agent_id
        WHERE m.item_id=?1 AND p.delivered_at IS NULL AND p.read_at IS NULL AND p.discarded_at IS NULL
          AND NOT EXISTS(SELECT 1 FROM agent_delivery d
              WHERE d.agent_id=p.recipient_agent_id AND d.delivery_id=p.id)";

/// This computer gave up on peer item `item`: tell the sender of each message
/// in it that was handed over from another computer. The bounce discards the
/// message, so it's sent once.
pub(super) fn bounce(tx: &Connection, item: &str, cause: &str, now: i64) -> rusqlite::Result<()> {
    let messages = tx
        .prepare(RECEIVED_SQL)?
        .query_map([item], |row| {
            Ok((row_to_delivery(row)?, row.get::<_, String>(15)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (message, recipient) in messages {
        // Without an agent id there is no address: the name is only what the
        // sender called itself on its own computer.
        let sender = message.sender_agent_id.clone();
        let bounce = prepare_delivery_bounce(&message, &recipient, cause, sender)?;
        if write_delivery_bounce(tx, &message, bounce.as_ref(), cause, now)?.is_none() {
            tracing::warn!(
                pmid = %message.delivery_id,
                recipient_agent_id = %message.agent_id,
                cause,
                "a peer message from another computer wasn't delivered, and its sender can't be told: it has no agent id or is no longer live"
            );
        }
    }
    Ok(())
}

/// [`bounce`] for an item that the recipient's inbox retired for `reason`, if
/// that means the recipient won't get it.
pub(crate) fn bounce_retired_received_item(
    tx: &Connection,
    item: &InboxItem,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let cause = match (reason, &item.target) {
        ("expired", _) => "delivery_ttl_expired",
        ("target_terminal", InboxTarget::Head(_)) => "agent_disposed",
        ("undeliverable" | "target_terminal", _) => INBOX_UNDELIVERABLE,
        _ => return Ok(()),
    };
    bounce(tx, &item.item_id, cause, now)
}
