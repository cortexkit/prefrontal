-- A worker its owner paused is waiting on purpose, so an open pause counts as
-- terminal here and its stall clears quietly. The clock restarts at the latest
-- resume, so a worker resumed after a long pause is not reported at once.
-- Force the covering source index: the unique ID index would still fetch the
-- wide task record to reach its late first_started_at column. The index holds
-- only unfinalized tasks, so this reads those; task_source_finalized.sql
-- answers for a finalized one.
SELECT o.agent_id,
  MAX(COALESCE(t.first_started_at,t.time_created),
    COALESCE((SELECT MAX(p.resumed_at) FROM manager_task_pause p
      WHERE p.background_task_id=t.background_task_id), 0)),
  t.finalized_at IS NOT NULL OR t.recovery_state='terminal'
    OR COALESCE(t.task_state,t.status_snapshot) IN ('completed','error','cancelled','timeout','interrupt')
    OR EXISTS(SELECT 1 FROM work_item_executions x
      WHERE x.background_task_id=t.background_task_id AND x.terminal_state IS NOT NULL)
    OR EXISTS(SELECT 1 FROM manager_task_pause p
      WHERE p.background_task_id=t.background_task_id AND p.resumed_at IS NULL),
  t.session_id,
  (SELECT x.work_item_id FROM work_item_executions x
    WHERE x.background_task_id=t.background_task_id ORDER BY x.created_at DESC LIMIT 1)
FROM manager_task t INDEXED BY manager_task_owned_stall_source_idx
LEFT JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id
WHERE t.background_task_id=?1 AND t.finalized_at IS NULL
