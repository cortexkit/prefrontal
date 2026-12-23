use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::{abandon, active_cut};
use crate::{session_scope, AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveScopeStamp {
    pub owner_module_id: String,
    pub scope_ref: String,
    pub scope_epoch: u64,
}

pub enum MoveScopeRestore {
    NotNeeded,
    Pending,
    Staged(MoveScopeStamp),
}

pub(super) fn retire(c: &Connection, cut: &str, owner: &str, now: i64) -> rusqlite::Result<()> {
    if c.execute(
        "INSERT OR IGNORE INTO agent_move_source_scope(cut_id,owner_module_id,scope_ref,retired_epoch)
         SELECT f.cut_id,?2,s.scope_ref,s.scope_epoch FROM agent_move_freeze f
         LEFT JOIN session_scope s ON s.agent_id=f.agent_id AND s.kind='head'
         WHERE f.cut_id=?1",
        params![cut, owner],
    )? != 0
    {
        let scope_ref: Option<String> = c.query_row(
            "SELECT scope_ref FROM agent_move_source_scope WHERE cut_id=?1",
            [cut],
            |r| r.get(0),
        )?;
        if let Some(scope_ref) = scope_ref {
            session_scope::mark_removed(c, &scope_ref, now)?;
            // Staging records every offered epoch in session_scope.epoch_floor,
            // so deleting the pending offer cannot let a restore reuse its epoch.
            c.execute("DELETE FROM head_scope_registration WHERE scope_ref=?1", [&scope_ref])?;
        }
    }
    Ok(())
}

fn unrecorded_exports(c: &Connection) -> rusqlite::Result<Vec<String>> {
    c.prepare_cached(
        "SELECT f.cut_id FROM agent_move_freeze f JOIN agent_move_cut m USING(cut_id)
         LEFT JOIN agent_move_source_scope s USING(cut_id)
         WHERE m.step='exported' AND s.cut_id IS NULL",
    )?
    .query_map([], |r| r.get(0))?
    .collect()
}

pub(super) fn can_release(c: &Connection, cut: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT (scope_ref IS NULL OR removal_confirmed=1) AND restoring=0
         FROM agent_move_source_scope WHERE cut_id=?1",
        [cut],
        |r| r.get(0),
    )
    .optional()
    .map(|ready| ready.unwrap_or(false))
}

pub(super) fn can_thaw(
    c: &Connection,
    cut: &str,
    confirmed: Option<&MoveScopeStamp>,
) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT CASE WHEN m.step<>'exported' THEN 1
                     WHEN s.cut_id IS NULL THEN 0
                     WHEN s.scope_ref IS NULL THEN 1
                     ELSE s.restoring=1 AND s.owner_module_id=?2 AND s.scope_ref=?3
                        AND h.scope_epoch=?4 AND h.scope_epoch>s.retired_epoch AND h.removed_at IS NULL END
         FROM agent_move_cut m JOIN agent_move_freeze f USING(cut_id)
         LEFT JOIN agent_move_source_scope s USING(cut_id)
         LEFT JOIN session_scope h ON h.scope_ref=s.scope_ref
         WHERE m.cut_id=?1",
        params![cut, confirmed.map(|s| s.owner_module_id.as_str()),
            confirmed.map(|s| s.scope_ref.as_str()),
            confirmed.map(|s| crate::sql_int::bind(s.scope_epoch)).transpose()?],
        |r| Ok(r.get::<_, Option<bool>>(0)?.unwrap_or(false)),
    ).optional().map(|ready| ready.unwrap_or(true))
}

impl AlfonsoCoreStore {
    /// Upgraded stores can already have an exported cut with a live source scope.
    pub fn retire_exported_move_scopes(&self, owner: &str, now: i64) -> Result<(), CoreStoreError> {
        if self.with_read(unrecorded_exports)?.is_empty() {
            return Ok(());
        }
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            for cut in unrecorded_exports(&tx)? {
                retire(&tx, &cut, owner, now)?;
            }
            tx.commit()
        })
    }

    pub fn unconfirmed_move_scope_removal(
        &self,
        cut: &str,
    ) -> Result<Option<MoveScopeStamp>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT owner_module_id,scope_ref,retired_epoch FROM agent_move_source_scope
             WHERE cut_id=?1 AND scope_ref IS NOT NULL AND removal_confirmed=0",
                [cut],
                |r| {
                    Ok(MoveScopeStamp {
                        owner_module_id: r.get(0)?,
                        scope_ref: r.get(1)?,
                        scope_epoch: crate::sql_int::get(r, 2)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn confirm_move_scope_removal(
        &self,
        cut: &str,
        stamp: &MoveScopeStamp,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE agent_move_source_scope SET removal_confirmed=1 WHERE cut_id=?1
                 AND owner_module_id=?2 AND scope_ref=?3 AND retired_epoch=?4 AND removal_confirmed=0",
                params![cut, stamp.owner_module_id, stamp.scope_ref, crate::sql_int::bind(stamp.scope_epoch)?],
            )?;
            Ok(())
        })
    }

    /// Make the replacement publishable, but leave the freeze until the daemon applies it.
    pub fn stage_move_scope_restore(
        &self,
        agent: &str,
        cut: &str,
        now: i64,
        abandoned: bool,
    ) -> Result<MoveScopeRestore, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if active_cut(&tx, agent)?.as_deref() != Some(cut)
                || (abandoned && !abandon::can_lift(self, &tx, cut, now)?)
            {
                return Ok(MoveScopeRestore::NotNeeded);
            }
            let required = tx.query_row(
                "SELECT m.step='exported' AND (s.cut_id IS NULL OR s.scope_ref IS NOT NULL)
                 FROM agent_move_cut m LEFT JOIN agent_move_source_scope s USING(cut_id)
                 WHERE m.cut_id=?1",
                [cut],
                |r| r.get::<_, bool>(0),
            )?;
            if !required {
                return Ok(MoveScopeRestore::NotNeeded);
            }
            if tx.execute(
                "UPDATE agent_move_source_scope SET restoring=1
                 WHERE cut_id=?1 AND scope_ref IS NOT NULL AND removal_confirmed=1 AND restoring=0",
                [cut],
            )? != 0
            {
                session_scope::refresh_agent_scope_tx(&tx, agent, now)?;
            }
            let staged = tx.query_row(
                "SELECT s.owner_module_id,s.scope_ref,h.scope_epoch FROM agent_move_source_scope s
                 JOIN session_scope h USING(scope_ref) WHERE s.cut_id=?1 AND s.restoring=1
                 AND h.removed_at IS NULL AND h.scope_epoch>s.retired_epoch",
                [cut],
                |r| Ok(MoveScopeStamp { owner_module_id: r.get(0)?, scope_ref: r.get(1)?, scope_epoch: crate::sql_int::get(r, 2)? }),
            ).optional()?;
            match staged {
                Some(stamp) => {
                    tx.commit()?;
                    Ok(MoveScopeRestore::Staged(stamp))
                }
                None => Ok(MoveScopeRestore::Pending),
            }
        })
    }
}
