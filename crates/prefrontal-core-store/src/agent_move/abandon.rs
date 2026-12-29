use std::sync::atomic::Ordering;

use rusqlite::{params, Connection, TransactionBehavior};

use crate::{AlfonsoCoreStore, CoreStoreError};

use super::MoveScopeStamp;

const ABANDON_AFTER_MS: i64 = 60 * 60 * 1_000;

fn candidates(c: &Connection, now: i64) -> rusqlite::Result<Vec<(String, String, String)>> {
    c.prepare_cached(
        "SELECT f.cut_id,f.agent_id,e.status FROM agent_move_freeze f
         JOIN agent_move_cut c USING(cut_id) JOIN entorhinal_residence e ON e.agent_id=f.agent_id
         WHERE c.last_request_at_ms<=?1-?2 AND e.observed_at_ms>c.last_request_at_ms+?2
           AND e.observed_at_ms<=?1
           AND ((e.status='held_here' AND e.epoch=f.entorhinal_epoch AND e.moving=0) OR
                (e.status='held_elsewhere' AND NOT EXISTS
                    (SELECT 1 FROM agent_move_abandon_notice n WHERE n.cut_id=f.cut_id)))
         UNION ALL
         SELECT f.cut_id,f.agent_id,e.status FROM catalog_use_freezing f
         JOIN entorhinal_residence e USING(agent_id)
         WHERE f.last_request_at_ms<=?1-?2 AND e.observed_at_ms>f.last_request_at_ms+?2
           AND e.observed_at_ms<=?1 AND e.status='held_here' AND e.epoch=f.entorhinal_epoch AND e.moving=0",
    )?
    .query_map(params![now, ABANDON_AFTER_MS], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
    })?
    .collect()
}

pub(super) fn can_lift(
    store: &AlfonsoCoreStore,
    c: &Connection,
    cut: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    Ok(store.entorhinal_residence_current.load(Ordering::Acquire)
        && candidates(c, now)?
            .iter()
            .any(|(candidate, _, status)| candidate == cut && status == "held_here"))
}

impl AlfonsoCoreStore {
    pub fn abandoned_move_scope_restores(
        &self,
        now: i64,
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        if !self.entorhinal_residence_current.load(Ordering::Acquire) {
            return Ok(Vec::new());
        }
        self.with_read(|c| {
            let mut restores = Vec::new();
            let mut has_scope = c.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM agent_move_source_scope WHERE cut_id=?1 AND scope_ref IS NOT NULL)",
            )?;
            for (cut, agent, status) in candidates(c, now)? {
                if status == "held_here" && has_scope.query_row([&cut], |r| r.get::<_, bool>(0))? {
                    restores.push((cut, agent));
                }
            }
            Ok(restores)
        })
    }

    pub fn sweep_abandoned_agent_moves(
        &self,
        now: i64,
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.sweep_abandoned_agent_moves_after_sync(now, &[])
    }

    pub fn sweep_abandoned_agent_moves_after_sync(
        &self,
        now: i64,
        confirmed: &[(String, MoveScopeStamp)],
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        let reachable = || self.entorhinal_residence_current.load(Ordering::Acquire);
        if !reachable() || self.with_read(|c| candidates(c, now))?.is_empty() {
            return Ok(Vec::new());
        }
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let mut lifted = Vec::new();
            if !reachable() {
                return Ok(lifted);
            }
            for (cut, agent, status) in candidates(&tx, now)? {
                if status == "held_here" {
                    let stamp = confirmed
                        .iter()
                        .find(|(synced, _)| synced == &cut)
                        .map(|(_, stamp)| stamp);
                    if !super::source_scope::can_thaw(&tx, &cut, stamp)? {
                        continue;
                    }
                    tx.execute(
                        "UPDATE agent_move_cut SET step='aborted' WHERE cut_id=?1",
                        [&cut],
                    )?;
                    super::clear_source_staging(&tx, &agent, &cut, now)?;
                    self.reconcile_catalog_move(&tx, &agent, now)?;
                    lifted.push((cut, agent));
                } else {
                    crate::user_notice::system::stalled_move(&tx, &cut, &agent, now)?;
                    tx.execute("INSERT INTO agent_move_abandon_notice VALUES(?1)", [&cut])?;
                }
            }
            tx.commit()?;
            Ok(lifted)
        })
    }
}
