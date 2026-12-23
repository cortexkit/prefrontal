//! Scheduler holds for heads whose host activity cannot yet be established.

use rusqlite::params;

use super::{target_parts, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

// CROSS JOIN keeps the partial epoch index on claim blocks first, rather than
// walking the target's item index, which also retains its delivery history.
pub(super) const UNKNOWN_ACTIVITY_ITEMS: &str = "SELECT b.item_id FROM inbox_claim_block b
    CROSS JOIN inbox_item i ON i.item_id=b.item_id
    WHERE b.kind='activity_unknown' AND b.residence_epoch<=?3 AND i.target_kind=?1 AND i.target_id=?2";

impl AlfonsoCoreStore {
    /// Record the reason a due head item could not reach the claim gate. A
    /// host refusal or another existing block keeps its own stronger evidence.
    pub fn inbox_note_head_activity_unknown(
        &self,
        target: &InboxTarget,
        epoch: i64,
        items: &[String],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let (kind, id) = target_parts(target);
        let missing = self.with_read(|c| {
            let mut query = c.prepare(
                "SELECT EXISTS(SELECT 1 FROM inbox_item i
                WHERE i.item_id=?1 AND i.target_kind='head' AND i.target_id=?2 AND i.state='pending'
                  AND NOT EXISTS(SELECT 1 FROM inbox_claim_block b WHERE b.item_id=i.item_id))",
            )?;
            items
                .iter()
                .filter_map(|item| {
                    match query.query_row(params![item, id], |r| r.get::<_, bool>(0)) {
                        Ok(true) => Some(Ok(item)),
                        Ok(false) => None,
                        Err(error) => Some(Err(error)),
                    }
                })
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        if kind != "head" || missing.is_empty() {
            return Ok(());
        }
        for item in missing {
            self.with_inbox_writer("note_activity_unknown", |c| {
                let tx = c.unchecked_transaction()?;
                if super::claim::residence(&tx, target)?.is_some_and(|(current, _, _)| current == epoch) {
                    tx.execute("INSERT OR IGNORE INTO inbox_claim_block(item_id,kind,residence_epoch,created_at_ms)
                        SELECT item_id,'activity_unknown',?3,?4 FROM inbox_item
                        WHERE item_id=?1 AND target_kind='head' AND target_id=?2 AND state='pending'",
                        params![item, id, epoch, now])?;
                }
                tx.commit()?;
                Ok(())
            })?;
        }
        Ok(())
    }

    /// Any known host activity ends an unknown-activity hold. Busy observations
    /// still cannot deliver; the scheduler records a busy note instead.
    pub fn inbox_clear_head_activity_unknown(
        &self,
        target: &InboxTarget,
        epoch: i64,
    ) -> Result<(), CoreStoreError> {
        let (kind, id) = target_parts(target);
        let items = self.with_read(|c| {
            c.prepare(UNKNOWN_ACTIVITY_ITEMS)?
                .query_map(params![kind, id, epoch], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        for item in items {
            // Seek the discovered block by its primary key, not the target's
            // retained item history. Recheck both ownership and epoch atomically.
            self.with_inbox_writer("clear_activity_unknown", |c| {
                c.execute("DELETE FROM inbox_claim_block WHERE item_id=?1
                    AND kind='activity_unknown' AND residence_epoch<=?4
                    AND EXISTS(SELECT 1 FROM inbox_item WHERE item_id=?1 AND target_kind=?2 AND target_id=?3)",
                    params![item, kind, id, epoch]).map(|_| ())
            })?;
        }
        Ok(())
    }

    /// Record that a head's residence has no delivery adapter, so its pending
    /// items stay held with a named reason instead of looking stranded. Like
    /// the unknown-activity hold this is read-first: an unchanged hold writes
    /// nothing. Another block kind keeps its own evidence. A hold from an
    /// older residence epoch moves to the current one; the claim gate drops
    /// it at the first claim, since a claim only reaches the gate with an
    /// adapter.
    pub fn inbox_note_head_no_adapter(
        &self,
        target: &InboxTarget,
        epoch: i64,
        items: &[String],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let (kind, id) = target_parts(target);
        if kind != "head" {
            return Ok(());
        }
        let stale = self.with_read(|c| {
            let mut query = c.prepare(
                "SELECT EXISTS(SELECT 1 FROM inbox_item i
                WHERE i.item_id=?1 AND i.target_kind='head' AND i.target_id=?2 AND i.state='pending'
                  AND NOT EXISTS(SELECT 1 FROM inbox_claim_block b WHERE b.item_id=i.item_id
                    AND (b.kind!='no_adapter' OR b.residence_epoch IS ?3)))",
            )?;
            items
                .iter()
                .filter_map(|item| {
                    match query.query_row(params![item, id, epoch], |r| r.get::<_, bool>(0)) {
                        Ok(true) => Some(Ok(item)),
                        Ok(false) => None,
                        Err(error) => Some(Err(error)),
                    }
                })
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        for item in stale {
            self.with_inbox_writer("note_no_adapter", |c| {
                let tx = c.unchecked_transaction()?;
                if super::claim::residence(&tx, target)?
                    .is_some_and(|(current, _, _)| current == epoch)
                {
                    tx.execute(
                        "INSERT INTO inbox_claim_block(item_id,kind,residence_epoch,created_at_ms)
                        SELECT item_id,'no_adapter',?3,?4 FROM inbox_item
                        WHERE item_id=?1 AND target_kind='head' AND target_id=?2 AND state='pending'
                        ON CONFLICT(item_id) DO UPDATE SET residence_epoch=excluded.residence_epoch
                        WHERE inbox_claim_block.kind='no_adapter'",
                        params![item, id, epoch, now],
                    )?;
                }
                tx.commit()?;
                Ok(())
            })?;
        }
        Ok(())
    }
}
