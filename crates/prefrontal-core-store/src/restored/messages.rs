use rusqlite::Transaction;

use super::{PutToRest, Restored};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct UndeliveredMessage {
    pub id: String,
    pub sender: Option<String>,
    pub recipient: Option<String>,
    pub from_name: String,
    pub to_name: String,
    pub at_ms: i64,
}

const REPLACED: &str = crate::peer_messages::ended_by_restore!(reason);

pub(super) fn settle(
    tx: &Transaction<'_>,
    _restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    report.undelivered_messages = tx.prepare(concat!(
        "UPDATE peer_messages AS p SET last_error=?1,claim_id=NULL,claimed_at=NULL
         WHERE discarded_at IS NULL AND read_at IS NULL AND (delivered_at IS NULL OR EXISTS(
             SELECT 1 FROM effect_intent e WHERE e.effect_id='peer-deliver-'||p.id
               AND e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run')))
           AND NOT ", crate::peer_messages::ended_by_restore!("p"), "
           AND NOT EXISTS(SELECT 1 FROM agent_delivery d WHERE d.agent_id=p.recipient_agent_id
               AND d.delivery_id=p.id AND d.state='accepted_delivered')
           AND NOT EXISTS(SELECT 1 FROM inbox_peer_message m JOIN inbox_item i USING(item_id)
               WHERE m.recipient_agent_id=p.recipient_agent_id AND m.message_id=p.id
                 AND i.state IN ('landed','delivered_remote'))
           AND NOT EXISTS(SELECT 1 FROM wake_fire f WHERE f.agent_id=p.recipient_agent_id
               AND f.source_kind='peer_message' AND f.input_key=p.id
               AND (f.delivered_at IS NOT NULL OR f.acked_at IS NOT NULL)
               AND NOT EXISTS(SELECT 1 FROM effect_intent e WHERE e.effect_id=f.effect_id
                   AND e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run')))
         RETURNING id,
             coalesce(sender_agent_id,(SELECT a.agent_id FROM agent a
                WHERE a.name=peer_messages.from_name AND json_extract(a.residence_address_json,'$.session')=peer_messages.from_session_id LIMIT 1)),
             coalesce(recipient_agent_id,(SELECT a.agent_id FROM agent a
                WHERE a.name=peer_messages.to_name AND json_extract(a.residence_address_json,'$.session')=peer_messages.to_session_id LIMIT 1)),
             from_name,to_name,created_at"
    ))?.query_map([REPLACED], |row| Ok(UndeliveredMessage {
        id: row.get(0)?, sender: row.get(1)?, recipient: row.get(2)?,
        from_name: row.get(3)?, to_name: row.get(4)?, at_ms: row.get(5)?,
    }))?.collect::<rusqlite::Result<_>>()?;
    // A read, or another receipt, may already account for a message that is
    // still queued. Keep its receipt without treating it as unread in the report.
    tx.execute(concat!(
        "UPDATE peer_messages AS p SET last_error=?1,claim_id=NULL,claimed_at=NULL
         WHERE p.id IN (SELECT delivery_id FROM agent_delivery WHERE state='accepted_queued' AND bounced_at_ms IS NULL)
           AND NOT ", crate::peer_messages::ended_by_restore!("p"), "
           AND EXISTS(SELECT 1 FROM agent_delivery d WHERE d.agent_id=p.recipient_agent_id
               AND d.delivery_id=p.id AND d.state='accepted_queued' AND bounced_at_ms IS NULL)"
    ), [REPLACED])?;
    // A prepared delivery has no receipt. A queued receipt with no peer row
    // cannot be read, so it too can be removed rather than announced again.
    let removed = tx.execute(
        "DELETE FROM agent_delivery AS d WHERE state IN ('prepared','accepted_queued')
           AND bounced_at_ms IS NULL AND (state='prepared' OR NOT EXISTS(
               SELECT 1 FROM peer_messages p WHERE p.id=d.delivery_id AND p.recipient_agent_id=d.agent_id))",
        [],
    )?;
    Ok((report.undelivered_messages.len() + removed) as u64)
}
