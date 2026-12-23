use prefrontal_core::manager::task_record::ManagerTaskRecord;
use rusqlite::Connection;

use super::row_to_task_projection;
use crate::startup_indexes::SLOT_PROMPTS;

#[cfg(test)]
mod tests;

const LIST_SQL: &str = "SELECT * FROM manager_task INDEXED BY manager_task_slot_prompt_idx
    WHERE json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object'";

pub(super) fn list(conn: &Connection) -> rusqlite::Result<Vec<ManagerTaskRecord>> {
    let sql = SLOT_PROMPTS.sql(conn, LIST_SQL)?;
    let mut statement = conn.prepare(&sql)?;
    let tasks = statement
        .query_map([], row_to_task_projection)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    #[cfg(test)]
    tests::pause_before_hydration();
    crate::task_run_heartbeat::hydrate_many(conn, tasks)
}
