use super::{err, row_to_task_projection};
use crate::AlfonsoCoreStore;
use prefrontal_core::manager::{store::ManagerStoreError, task_record::ManagerTaskRecord};
use rusqlite::{params, Connection};

impl AlfonsoCoreStore {
    /// Return eligible rows strictly after `(time_updated, background_task_id)`, in that order.
    /// The cursor timestamp includes the run heartbeat, like the returned task's `time_updated`.
    pub fn list_stale_completion_sweep_candidates_after(
        &self,
        updated_before_or_at: i64,
        limit: usize,
        after: Option<(i64, &str)>,
    ) -> Result<Vec<ManagerTaskRecord>, ManagerStoreError> {
        let limit = i64::try_from(limit)
            .map_err(|_| ManagerStoreError("completion sweep limit exceeds SQLite range".into()))?;
        self.with_read(|c| list(c, updated_before_or_at, limit, after))
            .map_err(err)
    }
}

fn list(
    conn: &Connection,
    updated_before_or_at: i64,
    limit: i64,
    after: Option<(i64, &str)>,
) -> rusqlite::Result<Vec<ManagerTaskRecord>> {
    let (after_time, after_id) = after.unzip();
    let mut stmt = conn.prepare_cached(
        "SELECT t.* FROM manager_task t
         LEFT JOIN manager_task_run_heartbeat h ON h.background_task_id=t.background_task_id
         WHERE recovery_state != 'terminal'
           AND task_state IN ('running','starting')
           AND t.time_updated <= ?1 AND COALESCE(h.time_updated,t.time_updated) <= ?1
           AND session_id IS NOT NULL AND session_id != ''
           AND (?3 IS NULL OR (MAX(t.time_updated,COALESCE(h.time_updated,t.time_updated)),
                               t.background_task_id) > (?3, ?4))
         ORDER BY MAX(t.time_updated,COALESCE(h.time_updated,t.time_updated)), t.background_task_id
         LIMIT +?2",
    )?;
    let rows = stmt
        .query_map(
            params![updated_before_or_at, limit, after_time, after_id],
            row_to_task_projection,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    crate::task_run_heartbeat::hydrate_many(conn, rows)
}
