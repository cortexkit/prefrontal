use super::{record_delivery_conn, try_admit_peer_unit, PEER_EXISTING_SQL};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection};

/// A queued delivery the announcement reader could still admit. A settled
/// mirror (even if its item has been pruned) is not another delivery.
macro_rules! unfiled_peer {
    () => {
        concat!(
            "delivery.state='accepted_queued' AND delivery.bounced_at_ms IS NULL
             AND NOT EXISTS(SELECT 1 FROM inbox_peer_message m
                WHERE m.recipient_agent_id=delivery.agent_id AND m.message_id=delivery.delivery_id)
             AND NOT EXISTS(SELECT 1 FROM peer_messages p
                WHERE p.recipient_agent_id=delivery.agent_id AND p.id=delivery.delivery_id
                  AND (p.delivered_at IS NOT NULL OR p.read_at IS NOT NULL OR p.discarded_at IS NOT NULL))
             AND NOT ",
            crate::peer_messages::ended_by_restore!("delivery", receipt),
            " AND NOT EXISTS(SELECT 1 FROM bus_quarantine q CROSS JOIN bus_outbox b USING(msg_id)
                WHERE q.family='peer' AND b.family='peer' AND b.object_kind='agent_delivery'
                  AND b.object_key=delivery.agent_id AND b.object_key2=delivery.delivery_id)"
        )
    };
}

// Scan only the partial recovery index: the number of settled deliveries does
// not determine how much work this pass does, even without planner statistics.
pub(crate) const UNFILED_SQL: &str = concat!(
    "SELECT agent_id, delivery_id, COALESCE(queued_at_ms, ?1), expires_at_ms
       FROM agent_delivery AS delivery INDEXED BY idx_agent_delivery_recovery
      WHERE state IN ('prepared','accepted_queued') AND ",
    unfiled_peer!(),
    " ORDER BY agent_id, COALESCE(committed_order, 9223372036854775807), delivery_id"
);

#[derive(Debug, PartialEq, Eq)]
pub enum PeerRepair {
    Admitted,
    Refused,
    Skipped,
}

impl AlfonsoCoreStore {
    pub fn unfiled_peer_deliveries(
        &self,
        now: i64,
    ) -> Result<Vec<(String, String, i64)>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(UNFILED_SQL)?;
            let rows = query.query_map([now], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get(2)?,
                    row.get::<_, Option<i64>>(3)?,
                ))
            })?;
            let mut candidates = Vec::new();
            for row in rows {
                let (agent, delivery, queued_at, expires_at) = row?;
                if expires_at.is_some_and(|deadline| deadline <= now)
                    && self.agent_delivery_due_for_expiry_conn(conn, &agent, &delivery, now)?
                {
                    continue;
                }
                candidates.push((agent, delivery, queued_at));
            }
            Ok(candidates)
        })
    }

    pub(crate) fn repair_moved_peer_deliveries(
        &self,
        conn: &Connection,
        agent: &str,
        now: i64,
    ) -> rusqlite::Result<()> {
        let mut query = conn.prepare_cached(concat!(
            "SELECT delivery_id FROM agent_delivery AS delivery WHERE agent_id=?1 AND ",
            unfiled_peer!(),
            " ORDER BY committed_order"
        ))?;
        let ids = query
            .query_map([agent], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for id in ids {
            self.repair_peer_delivery_conn(conn, agent, &id, now)?;
        }
        Ok(())
    }

    pub fn repair_peer_delivery(
        &self,
        agent: &str,
        delivery: &str,
        now: i64,
    ) -> Result<PeerRepair, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let repaired = self.repair_peer_delivery_conn(&tx, agent, delivery, now)?;
            tx.commit()?;
            Ok(repaired)
        })
    }

    pub(crate) fn repair_peer_delivery_conn(
        &self,
        conn: &Connection,
        agent: &str,
        delivery: &str,
        now: i64,
    ) -> rusqlite::Result<PeerRepair> {
        // The reader or another writer might have already admitted, settled or
        // set aside this delivery since the discovery read.
        let eligible: bool = conn
            .prepare_cached(concat!(
                "SELECT EXISTS(SELECT 1 FROM agent_delivery AS delivery
                WHERE delivery.agent_id=?1 AND delivery.delivery_id=?2 AND ",
                unfiled_peer!(),
                ")"
            ))?
            .query_row(params![agent, delivery], |row| row.get(0))?;
        if !eligible || self.agent_delivery_due_for_expiry_conn(conn, agent, delivery, now)? {
            return Ok(PeerRepair::Skipped);
        }
        let item = try_admit_peer_unit(conn, agent, delivery, || {
            record_delivery_conn(conn, agent, delivery, now)
        })?;
        if item.is_none() {
            return Ok(PeerRepair::Refused);
        }
        // A replay of an old receipt can return an item id after retention has
        // pruned the item itself. That is not a new inbox admission.
        let present = conn.query_row(PEER_EXISTING_SQL, params![agent, delivery], |_| Ok(()));
        match present {
            Ok(()) => Ok(PeerRepair::Admitted),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(PeerRepair::Skipped),
            Err(error) => Err(error),
        }
    }
}
