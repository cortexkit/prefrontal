use super::err;
use crate::AlfonsoCoreStore;
use prefrontal_core::manager::{ManagerStoreError, ManagerTaskRecord};
use rusqlite::OptionalExtension;

impl AlfonsoCoreStore {
    /// Page terminal task IDs and recorded paths without loading launch payloads. Adopted pool
    /// checkouts keep their pool directory names, so enumerating directories by task ID misses them.
    pub fn terminal_worktree_cache_page(
        &self,
        after: &str,
        limit: usize,
    ) -> Result<Vec<(String, Option<String>)>, ManagerStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(
                "SELECT background_task_id, CASE WHEN json_valid(worktree_json) THEN CASE WHEN json_type(worktree_json, '$.path') = 'text' THEN json_extract(worktree_json, '$.path') END END
                 FROM manager_task
                 WHERE background_task_id > ?1
                    AND task_state IN ('completed','error','cancelled','interrupt')
                    AND worktree_json IS NOT NULL AND worktree_json != ''
                  ORDER BY background_task_id LIMIT ?2",
            )?;
            let rows = statement
                .query_map(rusqlite::params![after, limit as i64], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Cleanup metadata only. Uses the same activity clock as a full task read,
    /// without restoring run, routing or prompt bodies. Includes the stored
    /// progress and worktree documents used for manual-recovery and ownership checks.
    pub fn worktree_cache_task(
        &self,
        task_id: &str,
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT t.task_state,t.status_snapshot,t.terminal_reason,t.last_error,
                        t.row_version,t.worktree_version,t.worktree_json,t.progress_json,
                        t.resume_allowed,t.started_at,t.completed_at,t.finalized_at,t.time_created,
                        MAX(t.time_updated,COALESCE(h.time_updated,t.time_updated))
                 FROM manager_task t LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
                 WHERE t.background_task_id=?1",
            )?
            .query_row([task_id], |row| {
                Ok(ManagerTaskRecord {
                    background_task_id: task_id.into(),
                    task_state: row.get(0)?,
                    status_snapshot: row.get(1)?,
                    terminal_reason: row.get(2)?,
                    last_error: row.get(3)?,
                    row_version: row.get(4)?,
                    worktree_version: row.get(5)?,
                    worktree_json: row.get(6)?,
                    progress_json: row.get(7)?,
                    resume_allowed: row.get(8)?,
                    started_at: row.get(9)?,
                    completed_at: row.get(10)?,
                    finalized_at: row.get(11)?,
                    time_created: row.get(12)?,
                    time_updated: row.get(13)?,
                    ..Default::default()
                })
            })
            .optional()
        })
        .map_err(err)
    }

    /// Project only the generation fence after a cache claim. Keep the state
    /// tokens for the same terminal-state check used before claiming.
    pub fn worktree_cache_claimed_task(
        &self,
        task: &ManagerTaskRecord,
        claimed_version: i64,
    ) -> Result<Option<ManagerTaskRecord>, ManagerStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT task_state,status_snapshot FROM manager_task WHERE background_task_id=?1
                   AND worktree_version=?2 AND started_at IS ?3 AND row_version=?4
                   AND finalized_at IS ?5",
            )?
            .query_row(
                rusqlite::params![
                    task.background_task_id,
                    claimed_version,
                    task.started_at,
                    task.row_version,
                    task.finalized_at
                ],
                |row| {
                    Ok(ManagerTaskRecord {
                        task_state: row.get(0)?,
                        status_snapshot: row.get(1)?,
                        ..Default::default()
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }
}
