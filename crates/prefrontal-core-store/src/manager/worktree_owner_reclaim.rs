//! Stamping every owner of a removed worktree checkout as reclaimed.

use prefrontal_core::manager::store::{ManagerStoreError, WorktreeCasOutcome};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use rusqlite::{params, OptionalExtension};
use serde_json::Value;

use super::{err, worktree_cas_outcome};
use crate::AlfonsoCoreStore;

impl AlfonsoCoreStore {
    /// Stamp the selected owner and all older owners atomically after the directory is removed.
    /// Every snapshot must still match: a resumed or otherwise changed owner leaves all rows alone.
    pub fn mark_worktree_owners_reclaimed(
        &self,
        owners: &[ManagerTaskRecord],
        now: i64,
    ) -> Result<WorktreeCasOutcome, ManagerStoreError> {
        let newest = owners
            .first()
            .ok_or_else(|| err("worktree_owner_snapshot_empty"))?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction_with_behavior(connection, rusqlite::TransactionBehavior::Immediate)?;
            let current = tx.query_row("SELECT worktree_version FROM manager_task WHERE background_task_id=?1",
                [&newest.background_task_id], |row| row.get::<_, i64>(0)).optional()?.unwrap_or(0);
            for owner in owners {
                let matching = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1
                     AND worktree_version=?2 AND row_version=?3 AND worktree_reclaimed_at IS NULL)",
                    params![owner.background_task_id, owner.worktree_version, owner.row_version],
                    |row| row.get::<_, bool>(0),
                )?;
                if !matching { return Ok(WorktreeCasOutcome::Lost { current }); }
            }
            // Refuse an owner recorded since the final pre-removal snapshot, even when its task
            // creation timestamp is older than the selected task's timestamp.
            // Keep this check atomic with the stamps, but seek the existing path index instead
            // of scanning every task's launch payload once per owner while holding the writer.
            // The guarded expression and predicates must match the partial index exactly.
            for owner in owners {
                let recorded: Value = serde_json::from_str(owner.worktree_json.as_deref().unwrap_or("{}"))
                    .unwrap_or(Value::Null);
                let ids = tx.prepare(
                    "SELECT background_task_id FROM manager_task INDEXED BY manager_task_worktree_owned_paths_idx
                     WHERE worktree_json IS NOT NULL AND worktree_json != ''
                       AND worktree_reclaimed_at IS NULL
                       AND CASE WHEN json_valid(worktree_json)
                                THEN json_type(worktree_json, '$.path') ELSE NULL END = 'text'
                       AND CASE WHEN json_valid(worktree_json)
                                 AND json_type(worktree_json, '$.path') = 'text'
                                THEN json_extract(worktree_json, '$.path') END = ?1",
                )?.query_map([recorded["path"].as_str()], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                if ids.iter().any(|id| !owners.iter().any(|owner| &owner.background_task_id == id)) {
                    return Ok(WorktreeCasOutcome::Lost { current });
                }
            }
            for owner in owners {
                tx.execute(
                    "UPDATE manager_task SET worktree_reclaimed_at=?2,
                     worktree_version=worktree_version+1,time_updated=?2 WHERE background_task_id=?1",
                    params![owner.background_task_id, now],
                )?;
                // A cancelled owner's session ends with its reclaimed checkout.
                crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, &owner.background_task_id, now)?;
            }
            let outcome = worktree_cas_outcome(&tx, &newest.background_task_id, 1)?;
            tx.commit_input()?;
            Ok(outcome)
        }).map_err(err)
    }
}
