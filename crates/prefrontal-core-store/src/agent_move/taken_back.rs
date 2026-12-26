//! A Fonso that the person took back to this computer. That happens when the
//! computer it had moved to is lost, so no package brings its data here.

use rusqlite::{params, OptionalExtension, Transaction};

use crate::runner_head_typed::discard_candidates_conn;
use crate::{AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    /// End the departure of `agent` from this computer, so that it can start
    /// here with a new chat. `epoch` is the generation of the claim that took
    /// the Fonso back. Nothing changes when it isn't above the one at which the
    /// Fonso left, or while a package is being taken in.
    pub(crate) fn end_departure_on_take(
        &self,
        tx: &Transaction<'_>,
        agent: &str,
        epoch: i64,
        now: i64,
    ) -> rusqlite::Result<()> {
        let taken_back: bool = tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM agent_move_tombstone t JOIN agent_move_cut c ON c.cut_id=t.cut_id
                    WHERE t.agent_id=?1 AND json_extract(c.header_json,'$.entorhinal_epoch')<?2)
                 AND NOT EXISTS(SELECT 1 FROM agent_move_incoming WHERE agent_id=?1 AND phase<>'done')",
            )?
            .query_row(params![agent, epoch], |row| row.get(0))?;
        if !taken_back {
            return Ok(());
        }
        // An archive, or a change during the move, leaves the binding of the old
        // chat here. Its runner refuses that chat since the Fonso left.
        let candidates = discard_candidates_conn(tx, agent)?;
        tx.execute("DELETE FROM runner_head_binding WHERE agent_id=?1", [agent])?;
        candidates.collect_unreferenced(tx)?;
        // The items that stayed were also carried away, and may have been
        // delivered there. Only the departure kept them from being sent here.
        tx.execute(
            "UPDATE inbox_item SET state='retired', retired_reason='obsolete', terminal_at_ms=?2
             WHERE target_kind='head' AND target_id=?1 AND state='pending'
               AND EXISTS(SELECT 1 FROM agent_move_kept k
                   WHERE k.table_name='inbox_item' AND k.row_key=json_array(inbox_item.item_id))",
            params![agent, now],
        )?;
        tx.execute(
            "DELETE FROM agent_move_tombstone WHERE agent_id=?1",
            [agent],
        )?;
        self.reconcile_catalog_move(tx, agent, now)
    }

    /// The cut with which the agent last left this computer.
    pub fn agent_move_last_departure(&self, agent: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT r.cut_id FROM agent_move_release r JOIN agent_move_cut c ON c.cut_id=r.cut_id
                 WHERE c.agent_id=?1 ORDER BY r.rowid DESC LIMIT 1",
                [agent],
                |row| row.get(0),
            )
            .optional()
        })
    }
}
