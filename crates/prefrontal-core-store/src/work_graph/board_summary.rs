//! The board's one-line count of running work and deliveries awaiting settlement.

use rusqlite::Connection;

use super::{directory_key, UNSETTLED_EXECUTION_PREDICATE};

pub(crate) fn board_work_summary_conn(
    conn: &Connection,
    directory: &str,
) -> rusqlite::Result<prefrontal_core::rooms::BoardWorkSummary> {
    // Terminal, unfinalized executions with a snapshotted result await settlement.
    // Completed-history age and worker progress text do not change either count.
    let mut statement = conn.prepare_cached(&board_work_summary_sql())?;
    statement.query_row([directory_key(directory)], |row| {
        Ok(prefrontal_core::rooms::BoardWorkSummary {
            running: crate::sql_int::get(row, 0)?,
            awaiting_settle: crate::sql_int::get(row, 1)?,
        })
    })
}

pub(crate) fn board_work_summary_sql() -> String {
    // Visit the directory's consults first so campaign candidates can seek by
    // campaign ID instead of scanning open work across all projects.
    // The unary plus on `+wi.status` keeps SQLite from using the status index
    // there. Without table statistics it prefers that index to the item's id and
    // reads every open item of every project once per unsettled execution.
    format!("WITH awaiting(id) AS MATERIALIZED (
        SELECT wi.id FROM work_items wi WHERE wi.id IN (
            SELECT work_item_id FROM work_item_executions INDEXED BY board_version_unsettled_directory_idx
            WHERE origin_directory=?1 AND terminal_state IS NULL AND adoption_state IS NULL
            UNION ALL
            SELECT wi.id FROM consult c CROSS JOIN work_items wi ON wi.campaign_id=c.consult_id
            WHERE c.caller_directory=?1 AND wi.status NOT IN ('done','cancelled')
        ) AND EXISTS (
          SELECT 1 FROM work_item_executions x JOIN manager_task t USING(background_task_id)
          WHERE x.work_item_id=wi.id AND {UNSETTLED_EXECUTION_PREDICATE} AND t.finalized_at IS NULL
          AND EXISTS (SELECT 1 FROM manager_task_result r
                      WHERE r.background_task_id=t.background_task_id
                        AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created))
          AND CASE WHEN wi.campaign_id IS NULL THEN x.origin_directory=?1
              ELSE EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?1) END)
    )
    SELECT (SELECT count(*) FROM work_items wi WHERE wi.status='in_progress'
      AND wi.type IN ('task','decision') AND wi.id NOT IN (SELECT id FROM awaiting)
      AND ((wi.parent_id IS NULL AND wi.campaign_id IS NULL AND (
          EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id
                  AND x.adoption_state IS NULL AND x.origin_directory=?1)
          OR (wi.origin_directory=?1 AND NOT EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id))))
        OR (wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT LIKE '%v'
          AND EXISTS (SELECT 1 FROM work_items epic WHERE epic.id=wi.parent_id AND epic.type='epic' AND epic.status NOT IN ('done','cancelled'))
          AND EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?1)))
      AND NOT coalesce((SELECT x.terminal_state IS NOT NULL OR COALESCE(t.task_state,t.status_snapshot) IN
              ('completed','error','cancelled','interrupt')
          FROM work_item_executions x INDEXED BY board_version_latest_execution_idx JOIN manager_task t USING(background_task_id)
          WHERE x.work_item_id=wi.id ORDER BY x.created_at DESC,x.id DESC LIMIT 1),0))
      + (SELECT count(DISTINCT x.work_item_id)
          FROM work_item_executions x INDEXED BY board_version_unsettled_directory_idx
          CROSS JOIN work_items wi ON wi.id=x.work_item_id
          CROSS JOIN manager_task t ON t.background_task_id=x.background_task_id
          WHERE x.origin_directory=?1 AND x.terminal_state IS NULL AND x.adoption_state IS NULL
            -- A standalone item stays open while its worker runs.
            AND +wi.status='open' AND wi.type IN ('task','decision')
            AND wi.parent_id IS NULL AND wi.campaign_id IS NULL
            AND wi.id NOT IN (SELECT id FROM awaiting) AND t.finalized_at IS NULL
            AND COALESCE(t.task_state,t.status_snapshot) NOT IN
                ('completed','error','cancelled','interrupt')),
      (SELECT count(*) FROM awaiting)")
}
