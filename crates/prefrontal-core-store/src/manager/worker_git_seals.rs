use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::params;

/// Separate positions because task IDs and pool slot IDs have different orderings.
#[derive(Default)]
pub struct WorkerGitCheckoutCursor {
    task: String,
    pool: i64,
}

impl AlfonsoCoreStore {
    /// Read at most `limit` rows from each ledger, including reclaimed tasks and slots in
    /// any state. Only the path is needed to look up a legacy seal by its filename hash.
    pub fn worker_git_checkout_paths(
        &self,
        cursor: &mut WorkerGitCheckoutCursor,
        limit: u16,
    ) -> Result<Vec<String>, CoreStoreError> {
        let (tasks, slots) = self.with_read(|conn| {
            let mut tasks = conn.prepare_cached(
                "SELECT background_task_id,
                        CASE WHEN json_valid(worktree_json) THEN
                            CASE WHEN json_type(worktree_json, '$.path') = 'text'
                                 THEN json_extract(worktree_json, '$.path') END
                        END
                 FROM manager_task WHERE background_task_id > ?1
                 ORDER BY background_task_id LIMIT +?2",
            )?;
            let tasks = tasks
                .query_map(params![cursor.task, limit], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut slots = conn.prepare_cached(
                "SELECT pool_id, path FROM worktree_pool WHERE pool_id > ?1
                 ORDER BY pool_id LIMIT +?2",
            )?;
            let slots = slots
                .query_map(params![cursor.pool, limit], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((tasks, slots))
        })?;
        cursor.task = tasks
            .last()
            .filter(|_| tasks.len() == usize::from(limit))
            .map_or_else(String::new, |(id, _)| id.clone());
        cursor.pool = slots
            .last()
            .filter(|_| slots.len() == usize::from(limit))
            .map_or(0, |(id, _)| *id);
        Ok(tasks
            .into_iter()
            .filter_map(|(_, path)| path)
            .chain(slots.into_iter().map(|(_, path)| path))
            .collect())
    }
}
