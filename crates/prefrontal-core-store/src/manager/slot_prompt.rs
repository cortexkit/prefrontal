use prefrontal_core::manager::task_record::ManagerTaskRecord;
use rusqlite::Connection;

use super::row_to_task_projection;
use crate::startup_indexes::SLOT_PROMPTS;
use crate::AlfonsoCoreStore;

#[cfg(test)]
mod tests;

const CANDIDATES: &str = " FROM manager_task INDEXED BY manager_task_slot_prompt_idx
    WHERE json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object'";
const BOOT_FIELDS: &str = "SELECT background_task_id, progress_json, model_json, queued_at,
                            agent, worktree_json, parent_directory, concurrency_group,
                            session_id, task_state, status_snapshot, terminal_reason, finalized_at,
                            started_at";

impl AlfonsoCoreStore {
    /// Boot queues the saved prompt, not the run that previously held the checkout.
    pub fn list_boot_slot_prompts(
        &self,
    ) -> Result<Vec<ManagerTaskRecord>, super::ManagerStoreError> {
        self.with_read(|conn| {
            let indexed = format!("{BOOT_FIELDS}{CANDIDATES}");
            let sql = SLOT_PROMPTS.sql(conn, &indexed)?;
            let mut statement = conn.prepare(&sql)?;
            let rows = statement
                .query_map([], |row| {
                    Ok(ManagerTaskRecord {
                        background_task_id: row.get(0)?,
                        progress_json: row.get(1)?,
                        model_json: row.get(2)?,
                        queued_at: row.get(3)?,
                        agent: row.get(4)?,
                        worktree_json: row.get(5)?,
                        parent_directory: row.get(6)?,
                        concurrency_group: row.get(7)?,
                        session_id: row.get(8)?,
                        task_state: row.get(9)?,
                        status_snapshot: row.get(10)?,
                        terminal_reason: row.get(11)?,
                        finalized_at: row.get(12)?,
                        started_at: row.get(13)?,
                        ..Default::default()
                    })
                })?
                .collect();
            rows
        })
        .map_err(super::err)
    }
}

pub(super) fn list(conn: &Connection) -> rusqlite::Result<Vec<ManagerTaskRecord>> {
    let indexed = format!("SELECT *{CANDIDATES}");
    let sql = SLOT_PROMPTS.sql(conn, &indexed)?;
    let mut statement = conn.prepare(&sql)?;
    let tasks = statement
        .query_map([], row_to_task_projection)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    #[cfg(test)]
    tests::pause_before_hydration();
    crate::task_run_heartbeat::hydrate_many(conn, tasks)
}
