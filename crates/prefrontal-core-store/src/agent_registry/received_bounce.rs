//! Bounces for peer messages that another computer handed over to this one.
//!
//! The sending computer settles its delivery as soon as this one accepts the
//! message, so only this one can still tell the sender that the recipient never
//! got it. The bounce is the one a message sent on this computer gets, and it
//! reaches a sender on another computer as any other message to it does.

use super::*;
use crate::inbox::{InboxItem, InboxTarget};

/// The messages of peer item `?1` that another computer handed over and whose
/// recipient hasn't got them, in the shape of `PEER_ITEM_DELIVERIES_SQL`. The
/// text or the recipient's name is NULL where this computer doesn't know it.
///
/// A message that was handed over has no delivery row here, unless its sender
/// lives here or did: the hand-over then settled that row as delivered and
/// stamped the message. Neither says that the recipient got it, so they don't
/// count for the item that the hand-over made, which has the hand-over's id in
/// its key. An item of a message sent on this computer has another key: its
/// settled delivery was a real one, and `accepted_queued` is left to
/// `PEER_ITEM_DELIVERIES_SQL`.
///
/// A recipient that moves here brings its waiting items but not the messages
/// they are about. The item itself holds each message's id and text, and its
/// principal is the sender's id if all its messages have the same sender.
const RECEIVED_SQL: &str = "SELECT m.recipient_agent_id,m.message_id,'',
        CAST(COALESCE(p.body,(SELECT json_extract(slot.value,'$.body')
            FROM json_each(i.notice_json,'$.content.template.slots.messages') slot
            WHERE json_extract(slot.value,'$.pmid')=m.message_id LIMIT 1)) AS BLOB),
        COALESCE(p.urgency,'medium'),NULL,'accepted_queued','queued',NULL,
        CASE WHEN p.id IS NULL THEN NULLIF(i.principal,'external-peer') ELSE p.sender_agent_id END,
        COALESCE(p.created_at,i.created_at_ms),NULL,0,NULL,NULL,
        (SELECT name FROM agent WHERE agent_id=m.recipient_agent_id)
        FROM inbox_item i
        JOIN inbox_peer_message m ON m.item_id=i.item_id
        LEFT JOIN peer_messages p ON p.id=m.message_id AND p.recipient_agent_id=m.recipient_agent_id
        LEFT JOIN agent_delivery d ON d.agent_id=m.recipient_agent_id AND d.delivery_id=m.message_id
        WHERE i.item_id=?1 AND p.read_at IS NULL AND p.discarded_at IS NULL
          AND NOT (i.target_kind='head' AND i.read_at_ms IS NOT NULL)
          AND CASE WHEN i.idempotency_key GLOB 'peer_message:handoff_*'
              THEN d.delivery_id IS NULL OR (d.state='accepted_delivered' AND d.bounced_at_ms IS NULL)
              ELSE d.delivery_id IS NULL AND p.delivered_at IS NULL END
          AND NOT EXISTS(SELECT 1 FROM inbox_peer_message o JOIN inbox_item other ON other.item_id=o.item_id
              WHERE o.recipient_agent_id=m.recipient_agent_id AND o.message_id=m.message_id
                AND o.item_id<>i.item_id
                AND other.state IN ('pending','in_flight','unconfirmed','landed','handed_off'))";

/// This computer gave up on peer item `item`: tell the sender of each message
/// in it that was handed over from another computer. The bounce discards the
/// message, so it's sent once.
pub(super) fn bounce(tx: &Connection, item: &str, cause: &str, now: i64) -> rusqlite::Result<()> {
    let names_messages: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_peer_message WHERE item_id=?1)",
        [item],
        |row| row.get(0),
    )?;
    let messages = tx
        .prepare(RECEIVED_SQL)?
        .query_map([item], |row| {
            let text: Option<Vec<u8>> = row.get(3)?;
            let recipient: Option<String> = row.get(15)?;
            match (text, recipient) {
                (Some(_), Some(recipient)) => Ok(Some((row_to_delivery(row)?, recipient))),
                _ => Ok(None),
            }
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !names_messages || messages.iter().any(Option::is_none) {
        tracing::warn!(
            item_id = %item,
            cause,
            "a peer inbox item wasn't delivered, and the sender can't be told: this computer doesn't know its messages"
        );
    }
    for (message, recipient) in messages.into_iter().flatten() {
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
        // `write_delivery_bounce` spares a message that has a delivery time.
        // Here that time is only the hand-over's.
        tx.execute(
            "UPDATE peer_messages SET discarded_at=COALESCE(discarded_at,?3)
              WHERE id=?1 AND recipient_agent_id=?2",
            params![message.delivery_id, message.agent_id, now],
        )?;
    }
    Ok(())
}

pub(crate) fn correct_expired_handoff(
    tx: &Connection,
    item: &str,
    name: &str,
    computer: &str,
    expired_at: i64,
    now: i64,
) -> rusqlite::Result<()> {
    let messages = tx
        .prepare_cached(
            "SELECT m.recipient_agent_id,m.message_id
         FROM inbox_peer_message m WHERE m.item_id=?1",
        )?
        .query_map([item], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (recipient, message) in messages {
        let bounce = delivery_bounce_id(&recipient, &message);
        // The bounce went to the sender, whose id this computer may not have kept. One look
        // per agent is cheap; no index starts with the message id.
        let failure = tx
            .query_row(
                "SELECT b.agent_id, b.state='accepted_delivered' FROM agent a
             CROSS JOIN agent_delivery b ON b.agent_id=a.agent_id AND b.delivery_id=?1",
                [&bounce],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
            )
            .optional()?;
        tx.execute("UPDATE agent_delivery SET bounced_at_ms=NULL,failure_reason=NULL
            WHERE agent_id=?1 AND delivery_id=?2 AND failure_reason='handoff_expired' AND bounced_at_ms=?3",
            params![recipient, message, expired_at])?;
        tx.execute(
            "UPDATE peer_messages SET discarded_at=NULL
            WHERE recipient_agent_id=?1 AND id=?2 AND discarded_at=?3",
            params![recipient, message, expired_at],
        )?;
        let Some((sender, delivered)) = failure else {
            continue;
        };
        let possibly_seen: bool = delivered || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_peer_message m JOIN inbox_item i USING(item_id)
               WHERE m.recipient_agent_id=?1 AND m.message_id=?2
                 AND (i.read_at_ms IS NOT NULL OR i.state IN ('in_flight','unconfirmed','landed','handed_off','delivered_remote')))
             OR EXISTS(SELECT 1 FROM peer_messages WHERE recipient_agent_id=?1 AND id=?2
                 AND (read_at IS NOT NULL OR delivered_at IS NOT NULL))",
            params![sender, bounce], |row| row.get(0),
        )?;
        if possibly_seen {
            let notice = crate::inbox::CoreNotice {
                family: "handoff_correction",
                idempotency_key: format!("handoff-correction:{bounce}"),
                text: format!("Your message to {name} did arrive after all: {computer} accepted it in time, and this computer only heard of it now. Don't send it again."),
                read_more: String::new(),
                source: serde_json::json!({"delivery_id": message}),
                template: None,
                slots: Default::default(),
                replace_key: None,
                attention: cortexkit_role_agent_inbox::post::Attention::Wake,
            };
            crate::inbox::insert_core_notice_conn(tx, &InboxTarget::Head(sender), &notice, now)?;
        } else {
            tx.execute(
                "UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?3
                WHERE state='pending' AND item_id IN (SELECT item_id FROM inbox_peer_message
                    WHERE recipient_agent_id=?1 AND message_id=?2)",
                params![sender, bounce, now],
            )?;
            tx.execute(
                "UPDATE peer_messages SET discarded_at=?3 WHERE recipient_agent_id=?1 AND id=?2",
                params![sender, bounce, now],
            )?;
            tx.execute(
                "DELETE FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                params![sender, bounce],
            )?;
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
