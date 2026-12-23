use crate::AlfonsoCoreStore;
use rusqlite::params;

// Exclude the accepted delivery even when the reviewer explicitly chose an
// earlier generation. Cancelled items have no delivery pointer; their latest
// execution keeps the existing discard and replay behavior.
const CLOSED_OLDER: &str = "
    FROM work_item_executions x JOIN work_items i ON i.id=x.work_item_id
    WHERE x.background_task_id=t.background_task_id AND x.adoption_state IS NULL
      AND i.status IN ('done','cancelled') AND i.delivery_execution_id IS NOT x.background_task_id
      AND EXISTS (SELECT 1 FROM work_item_executions newer
                  WHERE newer.work_item_id=x.work_item_id AND newer.adoption_state IS NULL
                    AND (newer.created_at,newer.id)>(x.created_at,x.id))";

pub(crate) fn closed_older_reclaim_sql() -> String {
    // Each arm scans its eligibility index. Deduplicate before looking up
    // executions because a live task can also own an unreclaimed checkout.
    format!(
        "WITH eligible(background_task_id) AS (
           SELECT background_task_id FROM manager_task INDEXED BY ownership_live_tasks
            WHERE finalized_at IS NULL
              AND COALESCE(task_state,status_snapshot) NOT IN ('completed','error','cancelled','interrupt')
           UNION
           SELECT background_task_id FROM manager_task INDEXED BY manager_task_unfinalized_worktree_idx
            WHERE finalized_at IS NULL AND worktree_json IS NOT NULL AND worktree_json!=''
              AND worktree_reclaimed_at IS NULL
         )
         SELECT t.background_task_id FROM eligible t WHERE EXISTS (SELECT 1 {CLOSED_OLDER})"
    )
}

impl AlfonsoCoreStore {
    pub fn execution_has_open_work_item(&self, task: &str) -> Result<bool, String> {
        self.with_read(|conn| conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM work_item_executions x JOIN work_items i ON i.id=x.work_item_id
             WHERE x.background_task_id=?1 AND x.adoption_state IS NULL AND i.status NOT IN ('done','cancelled'))",
            [task], |row| row.get(0),
        )).map_err(|error| error.to_string())
    }

    /// An open item can still need its checkout even after the delivery packet was captured.
    /// A result from the current run also counts, even when there is no delivery snapshot.
    pub fn execution_has_unsettled_delivery(&self, task: &str) -> Result<bool, String> {
        self.with_read(|conn| conn.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM work_item_executions x JOIN work_items i ON i.id=x.work_item_id
                 JOIN manager_task t ON t.background_task_id=x.background_task_id
                 WHERE x.background_task_id=?1 AND x.adoption_state IS NULL AND i.status NOT IN ('done','cancelled')
                   AND NOT EXISTS (SELECT 1 FROM manager_task_evaluation e WHERE e.background_task_id=?1
                                   AND e.outcome IN ('discarded','rejected','cancelled'))
                   AND (EXISTS (SELECT 1 FROM manager_task_result r WHERE r.background_task_id=?1
                                AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created))
                        OR EXISTS (SELECT 1 FROM delivery_snapshot s WHERE s.work_item_id=i.id
                                   AND s.execution_generation=COALESCE((SELECT MAX(d.ordinal)
                                       FROM work_dispatch_intent d WHERE d.item_id=i.id AND d.bg_task_id=?1),1)))
             )",
            [task], |row| row.get(0),
        )).map_err(|error| error.to_string())
    }

    pub fn execution_has_closed_work_item(&self, task: &str) -> Result<bool, String> {
        self.with_read(|conn| conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM work_item_executions x JOIN work_items i ON i.id=x.work_item_id
             WHERE x.background_task_id=?1 AND x.adoption_state IS NULL AND i.status IN ('done','cancelled'))",
            [task], |row| row.get(0),
        )).map_err(|error| error.to_string())
    }

    /// Latest close stamp of the work items one execution delivered, for the live-process
    /// notice grace. `COALESCE` covers closes that never stamped `completed_at`; `updated_at`
    /// is always set, so a linked closed item always yields a stamp.
    pub fn execution_closed_at(&self, task: &str) -> Result<Option<i64>, String> {
        self.with_read(|conn| conn.query_row(
            "SELECT MAX(COALESCE(completed_at, updated_at)) FROM work_item_executions x JOIN work_items i ON i.id=x.work_item_id
             WHERE x.background_task_id=?1 AND x.adoption_state IS NULL AND i.status IN ('done','cancelled')",
            [task], |row| row.get(0),
        )).map_err(|error| error.to_string())
    }

    pub fn is_closed_older_execution(&self, task: &str) -> Result<bool, String> {
        self.with_read(|conn| conn.query_row(
            &format!("SELECT EXISTS (SELECT 1 {CLOSED_OLDER}) FROM manager_task t WHERE t.background_task_id=?1"),
            [task], |row| row.get(0),
        )).map_err(|error| error.to_string())
    }

    pub fn older_executions_of_closed_item(&self, closing: &str) -> Result<Vec<String>, String> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT x.background_task_id
                 FROM work_item_executions closing JOIN work_items i ON i.id=closing.work_item_id
                 JOIN work_item_executions x ON x.work_item_id=i.id
                 WHERE closing.background_task_id=?1 AND closing.adoption_state IS NULL
                   AND i.status IN ('done','cancelled') AND x.adoption_state IS NULL
                   AND (x.created_at,x.id)<(closing.created_at,closing.id)",
            )?;
            let rows = stmt.query_map([closing], |row| row.get(0))?.collect();
            rows
        })
        .map_err(|error| error.to_string())
    }

    pub fn closed_older_reclaim_candidates(&self) -> Result<Vec<String>, String> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(&closed_older_reclaim_sql())?;
            let rows = stmt.query_map([], |row| row.get(0))?.collect();
            rows
        })
        .map_err(|error| error.to_string())
    }

    pub fn latch_closed_older_execution(
        &self,
        task: &str,
        version: i64,
        now: i64,
    ) -> Result<bool, String> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            // This is checkout cleanup, not a second decision about the item or
            // delivery. Keep its existing evaluation and campaign disposition.
            let changed = tx.execute(&format!(
                "UPDATE manager_task AS t SET finalized_at=?3,time_updated=?3,
                     progress_json=CASE WHEN json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object' THEN json_remove(progress_json, '$.slot_prompt', '$.startupSteers') ELSE progress_json END
                 WHERE background_task_id=?1 AND row_version=?2 AND finalized_at IS NULL
                   AND COALESCE(task_state,status_snapshot) IN ('completed','error','cancelled','interrupt')
                   AND EXISTS (SELECT 1 {CLOSED_OLDER})"
            ), params![task, version, now])?;
            if changed > 0 {
                crate::session_scope::refresh_closed_task_scope_tx(&tx, task, now)?;
                crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, task, now)?;
            }
            tx.commit()?;
            Ok(changed > 0)
        }).map_err(|error| error.to_string())
    }

    pub fn closed_execution_stop_confirmed(&self, task: &str) -> Result<bool, String> {
        self.with_read(|conn| conn.query_row(
            "SELECT NOT EXISTS (SELECT 1 FROM effect_intent WHERE task_id=?1 AND
                 ((effect_type='kill_worker_scope' AND status IN ('sent_pending','outcome_unknown','terminal'))
                  OR (effect_type='abort_session' AND status NOT IN ('completed','superseded')
                      AND NOT (status='terminal' AND error_code IS 'target_session_missing'))))",
            [task], |row| row.get(0),
        )).map_err(|error| error.to_string())
    }
}

#[cfg(test)]
#[path = "closed_execution_reclaim_tests.rs"]
mod tests;
