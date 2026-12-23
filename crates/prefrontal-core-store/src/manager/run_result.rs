use super::err;
use crate::AlfonsoCoreStore;
use prefrontal_core::manager::{store::ManagerStoreError, task_record::TaskResultRecord};
use rusqlite::{OptionalExtension, Row};

impl AlfonsoCoreStore {
    /// Read the latest declaration of the current run in one query, so a follow-up
    /// run starting between two reads can't mix its declaration with this run's.
    pub fn get_current_run_result(
        &self,
        background_task_id: &str,
    ) -> Result<Option<TaskResultRecord>, ManagerStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT result.* FROM manager_task_result result
                     JOIN manager_task task USING (background_task_id)
                     WHERE result.background_task_id=?1
                       AND result.snapshotted_at >= COALESCE(task.started_at,task.time_created)
                     ORDER BY result.declaration_ordinal DESC LIMIT 1",
                    [background_task_id],
                    row_to_result,
                )
                .optional()
        })
        .map_err(err)
    }
}

pub(super) fn row_to_result(row: &Row<'_>) -> rusqlite::Result<TaskResultRecord> {
    Ok(TaskResultRecord {
        background_task_id: row.get("background_task_id")?,
        result_text: row.get("result_text")?,
        result_summary: row.get("result_summary")?,
        output_file_path: row.get("output_file_path")?,
        snapshot_error: row.get("snapshot_error")?,
        snapshotted_at: row.get("snapshotted_at")?,
        source_session_id: row.get("source_session_id")?,
    })
}
