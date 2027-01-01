use rusqlite::{params, Connection};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) const RETENTION_NAMESPACE: &str = "fed_handoff_retention";
const DAY_MS: i64 = 86_400_000;

pub(crate) fn remember_received(conn: &Connection, id: &str, now: i64) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO fed_handoff_received(delivery_id,last_used_at_ms) VALUES(?1,?2)
         ON CONFLICT(delivery_id) DO UPDATE SET last_used_at_ms=max(coalesce(last_used_at_ms,?2),?2)",
    )?.execute(params![id, now])?;
    Ok(())
}

const MIGRATED_AT: &str = "(SELECT applied_at_unix * 1000 FROM cortexkit_schema_version
    WHERE namespace=?3 AND version=1)";

impl AlfonsoCoreStore {
    pub fn prune_settled_fed_handoffs(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare_cached(&format!(
                "DELETE FROM fed_handoff WHERE rowid IN (
                   SELECT h.rowid FROM fed_handoff h WHERE h.state<>'sent'
                     AND coalesce(h.settled_at_ms,{MIGRATED_AT})<=?1
                     AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.item_id=h.item_id
                         AND i.state IN ('pending','in_flight','unconfirmed','handed_off'))
                   LIMIT ?2)",
            ))?
            .execute(params![
                now.saturating_sub(30 * DAY_MS),
                crate::sql_int::bind(limit)?,
                RETENTION_NAMESPACE
            ])
        })
    }

    pub fn prune_received_fed_handoffs(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            // A waiting inbox item or unpublished custody answer still uses the
            // ID even if the sender hasn't repeated the frame in a long time.
            conn.prepare_cached(&format!(
                "DELETE FROM fed_handoff_received WHERE rowid IN (
                   SELECT r.rowid FROM fed_handoff_received r
                   WHERE coalesce(r.last_used_at_ms,{MIGRATED_AT})<=?1
                     AND NOT EXISTS(SELECT 1 FROM bus_outbox o WHERE o.family='fed_handoff'
                           AND o.object_kind='custody' AND o.object_key=r.delivery_id
                           AND o.published_at IS NULL AND o.quarantined_at IS NULL)
                     AND r.delivery_id NOT IN (
                       SELECT CASE WHEN i.family='peer_message' THEN substr(i.idempotency_key,14)
                              ELSE i.idempotency_key END FROM inbox_item i
                       WHERE i.target_kind='head' AND i.state IN ('pending','in_flight','unconfirmed')
                         AND i.family IN ('handoff','peer_message','chat_message','voice_call')
                       UNION ALL
                       SELECT CASE WHEN i.family='peer_message' THEN substr(i.idempotency_key,14)
                              ELSE i.idempotency_key END FROM fed_handoff h JOIN inbox_item i USING(item_id)
                       WHERE h.state='sent' AND i.state='handed_off'
                         AND i.family IN ('handoff','peer_message','chat_message','voice_call')
                     ) LIMIT ?2)",
            ))?.execute(params![now.saturating_sub(90 * DAY_MS), crate::sql_int::bind(limit)?, RETENTION_NAMESPACE])
        })
    }
}
